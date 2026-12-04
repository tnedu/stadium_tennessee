-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="view",
    schema="wh"
  )
}}

with overlaps as (
    select *
    from {{ ref('bld_ef3__course_section_class_period_overlap') }}
),

course_sections as (
    select *
    from {{ ref('dim_course_section') }}
),

class_periods as (
    select *
    from {{ ref('dim_class_period') }}
),

bell_schedules as (
    select *
    from {{ ref('dim_bell_schedule') }}
),

overlap_participants as (
    /*
     * Grain:
     * One course section x date x participating meeting-time
     * relationship x conflicting meeting-time relationship.
     *
     * The build model stores each conflict once.
     * Expand both directions so either class period and
     * bell schedule can be used to find the conflict.
     *
     * The overlapping time range and duration are identical
     * from either participant's perspective.
     */
    select
        k_course_section,
        calendar_date,

        k_class_period_a as k_class_period,
        k_bell_schedule_a as k_bell_schedule,
        k_meeting_time_a as k_meeting_time,

        start_time_a as start_time,
        end_time_a as end_time,

        k_class_period_b as k_overlapping_class_period,
        k_bell_schedule_b as k_overlapping_bell_schedule,
        k_meeting_time_b as k_overlapping_meeting_time,

        start_time_b as overlapping_start_time,
        end_time_b as overlapping_end_time,

        overlap_start_time,
        overlap_end_time,
        overlap_minutes

    from overlaps

    union all

    select
        k_course_section,
        calendar_date,

        k_class_period_b as k_class_period,
        k_bell_schedule_b as k_bell_schedule,
        k_meeting_time_b as k_meeting_time,

        start_time_b as start_time,
        end_time_b as end_time,

        k_class_period_a as k_overlapping_class_period,
        k_bell_schedule_a as k_overlapping_bell_schedule,
        k_meeting_time_a as k_overlapping_meeting_time,

        start_time_a as overlapping_start_time,
        end_time_a as overlapping_end_time,

        overlap_start_time,
        overlap_end_time,
        overlap_minutes

    from overlaps
),

overlap_date_rollup as (
    /*
     * Grain:
     * One course section x participating meeting-time relationship
     * x conflicting meeting-time relationship
     * x specific overlapping time range.
     *
     * Consolidate dates for human inspection.
     *
     * Each row describes one specific pairwise overlap.
     * Individual conflict dates remain in the canonical build.
     */
    select
        k_course_section,

        k_class_period,
        k_bell_schedule,
        k_meeting_time,
        start_time,
        end_time,

        k_overlapping_class_period,
        k_overlapping_bell_schedule,
        k_overlapping_meeting_time,
        overlapping_start_time,
        overlapping_end_time,

        overlap_start_time,
        overlap_end_time,
        overlap_minutes,

        count(*) as overlap_date_count,

        overlap_minutes * count(*) as total_overlap_minutes,

        {{ edu_edfi_source.json_array_agg(
            'calendar_date',
            order_by='calendar_date'
        ) }} as overlap_dates

    from overlap_participants

    group by
        k_course_section,

        k_class_period,
        k_bell_schedule,
        k_meeting_time,
        start_time,
        end_time,

        k_overlapping_class_period,
        k_overlapping_bell_schedule,
        k_overlapping_meeting_time,
        overlapping_start_time,
        overlapping_end_time,

        overlap_start_time,
        overlap_end_time,
        overlap_minutes
),

formatted as (
    /*
     * Grain:
     * One course section x participating meeting-time relationship
     * x conflicting meeting-time relationship
     * x specific overlapping time range.
     *
     * Each conflict appears from both participants' perspectives.
     *
     * Human-readable attributes are joined after date aggregation.
     */
    select
        -- school and course section keys
        sections.k_school,
        overlaps.k_course_section,
        overlaps.k_class_period,
        overlaps.k_bell_schedule,
        overlaps.k_meeting_time,
        overlaps.k_overlapping_class_period,
        overlaps.k_overlapping_bell_schedule,
        overlaps.k_overlapping_meeting_time,

        sections.tenant_code,
        sections.school_year,

        -- course section
        sections.section_id,
        sections.section_name,
        sections.local_course_code,
        sections.course_code,
        sections.course_title,
        sections.session_name,

        -- participating scheduling relationship
        class_periods.class_period_name,
        bell_schedules.bell_schedule_name,
        concat(
            substr(overlaps.start_time, 1, 5),
            '-',
            substr(overlaps.end_time, 1, 5)
        ) as meeting_time,

        -- conflicting scheduling relationship
        overlapping_class_periods.class_period_name
            as overlapping_class_period_name,
        overlapping_bell_schedules.bell_schedule_name
            as overlapping_bell_schedule_name,
        concat(
            substr(overlaps.overlapping_start_time, 1, 5),
            '-',
            substr(overlaps.overlapping_end_time, 1, 5)
        ) as overlapping_meeting_time,

        -- exact overlapping time range
        concat(
            substr(overlaps.overlap_start_time, 1, 5),
            '-',
            substr(overlaps.overlap_end_time, 1, 5)
        ) as overlap_time,
        overlaps.overlap_minutes,

        -- diagnostic summary
        overlaps.overlap_date_count,
        overlaps.total_overlap_minutes,

        -- keep diagnostic dates last
        overlaps.overlap_dates

    from overlap_date_rollup overlaps

    join course_sections sections
        on sections.k_course_section =
            overlaps.k_course_section

    join class_periods
        on class_periods.k_class_period =
            overlaps.k_class_period

    join bell_schedules
        on bell_schedules.k_bell_schedule =
            overlaps.k_bell_schedule

    join class_periods overlapping_class_periods
        on overlapping_class_periods.k_class_period =
            overlaps.k_overlapping_class_period

    join bell_schedules overlapping_bell_schedules
        on overlapping_bell_schedules.k_bell_schedule =
            overlaps.k_overlapping_bell_schedule
)

select *
from formatted
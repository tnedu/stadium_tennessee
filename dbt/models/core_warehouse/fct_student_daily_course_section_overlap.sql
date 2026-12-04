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
    from {{ ref('bld_ef3__student_daily_course_section_overlap') }}
),

course_sections as (
    select *
    from {{ ref('dim_course_section') }}
),

overlap_participants as (
    /*
     * Grain:
     * One student x school x date x participating course section
     * x conflicting course section x meeting-time pair.
     *
     * The build stores each conflict once.
     * Expand both directions so either section can be used
     * to find the conflict.
     */
    select
        k_student,
        k_school,
        calendar_date,

        k_course_section_a as k_course_section,
        start_time_a as start_time,
        end_time_a as end_time,

        k_course_section_b as k_overlapping_course_section,
        start_time_b as overlapping_start_time,
        end_time_b as overlapping_end_time,

        overlap_start_time,
        overlap_end_time,
        overlap_minutes

    from overlaps

    union all

    select
        k_student,
        k_school,
        calendar_date,

        k_course_section_b as k_course_section,
        start_time_b as start_time,
        end_time_b as end_time,

        k_course_section_a as k_overlapping_course_section,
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
     * One student x school x participating section
     * x conflicting section x specific meeting-time pair.
     *
     * Consolidate dates for human inspection.
     * Individual conflict dates remain in the build.
     */
    select
        k_student,
        k_school,

        k_course_section,
        start_time,
        end_time,

        k_overlapping_course_section,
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
        k_student,
        k_school,

        k_course_section,
        start_time,
        end_time,

        k_overlapping_course_section,
        overlapping_start_time,
        overlapping_end_time,

        overlap_start_time,
        overlap_end_time,
        overlap_minutes
),

formatted as (
    /*
     * Grain:
     * One student x school x participating course section
     * x conflicting course section x specific meeting-time pair.
     *
     * Each conflict appears from both sections' perspectives.
     *
     * Human-readable attributes are joined after date aggregation.
     */
    select
        -- student and school
        overlaps.k_student,
        overlaps.k_school,
        overlaps.k_course_section,
        overlaps.k_overlapping_course_section,

        sections.tenant_code,
        sections.school_year,

        -- participating course section
        sections.section_id,
        sections.section_name,
        sections.local_course_code,
        sections.course_code,
        sections.session_name,

        -- conflicting course section
        overlapping_sections.section_id as overlapping_section_id,
        overlapping_sections.section_name as overlapping_section_name,
        overlapping_sections.local_course_code as overlapping_local_course_code,
        overlapping_sections.course_code as overlapping_course_code,
        overlapping_sections.session_name as overlapping_session_name,

        -- human-readable meeting-time ranges
        concat(
            substr(overlaps.start_time, 1, 5),
            '-',
            substr(overlaps.end_time, 1, 5)
        ) as meeting_time,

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

        -- diagnostic dates last
        overlaps.overlap_dates

    from overlap_date_rollup overlaps

    join course_sections sections
        on sections.k_course_section =
            overlaps.k_course_section

    join course_sections overlapping_sections
        on overlapping_sections.k_course_section =
            overlaps.k_overlapping_course_section
)

select *
from formatted
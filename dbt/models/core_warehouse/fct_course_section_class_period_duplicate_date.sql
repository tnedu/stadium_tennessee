-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="view",
    schema="wh"
  )
}}

with duplicate_dates as (
    select *
    from {{ ref('bld_ef3__course_section_class_period_duplicate_date') }}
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

duplicate_date_participants as (
    /*
     * Grain:
     * One course section x class period x date
     * x participating bell schedule x conflicting bell schedule.
     *
     * The build model stores each conflict once.
     * Expand both directions so either bell schedule can
     * be used to find the conflict.
     */
    select
        k_course_section,
        k_class_period,
        calendar_date,

        k_bell_schedule_a as k_bell_schedule,
        k_bell_schedule_b as k_duplicate_bell_schedule

    from duplicate_dates

    union all

    select
        k_course_section,
        k_class_period,
        calendar_date,

        k_bell_schedule_b as k_bell_schedule,
        k_bell_schedule_a as k_duplicate_bell_schedule

    from duplicate_dates
),

duplicate_date_rollup as (
    /*
     * Grain:
     * One course section x class period
     * x participating bell schedule x conflicting bell schedule.
     *
     * Consolidate duplicate dates for human inspection.
     * The underlying build retains individual date-level evidence.
     */
    select
        k_course_section,
        k_class_period,
        k_bell_schedule,
        k_duplicate_bell_schedule,

        count(*) as duplicate_date_count,

        {{ edu_edfi_source.json_array_agg(
            'calendar_date',
            order_by='calendar_date'
        ) }} as duplicate_dates

    from duplicate_date_participants

    group by
        k_course_section,
        k_class_period,
        k_bell_schedule,
        k_duplicate_bell_schedule
),

formatted as (
    /*
     * Grain:
     * One course section x class period
     * x participating bell schedule x conflicting bell schedule.
     *
     * Presents duplicate scheduling conflicts from both
     * bell schedules' perspectives.
     *
     * Human-readable attributes are joined only after
     * the duplicate dates have been consolidated.
     */
    select
        -- relationship keys
        duplicates.k_course_section,
        duplicates.k_class_period,
        duplicates.k_bell_schedule,
        duplicates.k_duplicate_bell_schedule,

        -- school and tenant
        sections.k_school,
        sections.tenant_code,
        sections.school_year,

        -- course section
        sections.section_id,
        sections.section_name,
        sections.local_course_code,
        sections.course_code,
        sections.course_title,
        sections.session_name,

        -- class period
        class_periods.class_period_name,
        class_periods.first_start_time,
        class_periods.period_duration,

        -- participating bell schedule
        bell_schedules.bell_schedule_name,

        -- conflicting bell schedule
        duplicate_bell_schedules.bell_schedule_name
            as duplicate_bell_schedule_name,

        -- diagnostic summary
        duplicates.duplicate_date_count,
        duplicates.duplicate_dates

    from duplicate_date_rollup duplicates

    join course_sections sections
        on sections.k_course_section =
            duplicates.k_course_section

    join class_periods
        on class_periods.k_class_period =
            duplicates.k_class_period

    join bell_schedules
        on bell_schedules.k_bell_schedule =
            duplicates.k_bell_schedule

    join bell_schedules duplicate_bell_schedules
        on duplicate_bell_schedules.k_bell_schedule =
            duplicates.k_duplicate_bell_schedule
)

select *
from formatted
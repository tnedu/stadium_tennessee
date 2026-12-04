{{
  config(
    materialized="view",
    schema="wh"
  )
}}

with course_sections as (
    select * from {{ ref('dim_course_section') }}
),

class_periods as (
    select * from {{ ref('dim_class_period') }}
),

bell_schedules as (
    select * from {{ ref('dim_bell_schedule') }}
),

course_section_class_periods as (
    select * from {{ ref('brg_course_section_class_period') }}
),

bell_schedule_class_periods as (
    select * from {{ ref('brg_bell_schedule_class_period') }}
),

class_period_overlap_participants as (
    /*
     * Grain:
     * One course section x class period x bell schedule
     * participating in at least one overlap.
     *
     * Expand both sides of each conflict so either affected
     * scheduling relationship can be identified.
     */
    select
        k_course_section,
        k_class_period_a as k_class_period,
        k_bell_schedule_a as k_bell_schedule
    from {{ ref('bld_ef3__course_section_class_period_overlap') }}

    union

    select
        k_course_section,
        k_class_period_b as k_class_period,
        k_bell_schedule_b as k_bell_schedule
    from {{ ref('bld_ef3__course_section_class_period_overlap') }}
),

formatted as (
    /*
     * Grain:
     * One course section x class period x bell schedule.
     *
     * Presents configured scheduling relationships using
     * warehouse dimensions and bridges.
     *
     * Relationship-level scheduled minutes preserve duplicate
     * scheduling paths. The without-overlap calculation removes
     * overlaps only within an individual class period.
     *
     * Additional configured columns are exposed through the
     * schedule_object_select_fields macros.
     */
    select
        -- relationship keys
        course_sections.k_course_section,
        class_periods.k_class_period,
        bell_schedules.k_bell_schedule,

        -- school and course keys
        course_sections.k_school,
        course_sections.k_course,

        -- course section attributes
        course_sections.tenant_code,
        course_sections.school_year,
        course_sections.section_id,
        course_sections.section_name,
        course_sections.local_course_code,
        course_sections.course_code,
        course_sections.session_name,
        course_sections.is_schedule_exempt,
        course_sections.has_students,

        -- configured course section columns
        {{ schedule_object_select_fields(
            object_name='course_section',
            source_alias='course_sections'
        ) }}

        -- class period attributes
        class_periods.class_period_name,
        class_periods.first_start_time,
        class_periods.period_duration,
        class_periods.period_duration_without_overlap,
        class_periods.meeting_times,

        -- configured class period columns
        {{ schedule_object_select_fields(
            object_name='class_period',
            source_alias='class_periods'
        ) }}

        -- bell schedule attributes
        bell_schedules.bell_schedule_name,
        bell_schedules.alternate_day_name,
        bell_schedules.first_date,
        bell_schedules.last_date,
        bell_schedules.date_count,
        bell_schedules.inferred_weekdays,

        -- configured bell schedule columns
        {{ schedule_object_select_fields(
            object_name='bell_schedule',
            source_alias='bell_schedules'
        ) }}

        -- relationship-level scheduling metrics
        (
            class_periods.period_duration
            * bell_schedules.date_count
        ) as scheduled_minutes,

        (
            class_periods.period_duration_without_overlap
            * bell_schedules.date_count
        ) as scheduled_minutes_without_overlap,

        -- class period diagnostics
        class_periods.has_overlapping_meeting_times,

        -- bell schedule calendar diagnostics
        bell_schedules.non_school_dates,
        bell_schedules.missing_calendar_dates,

        -- relationship diagnostics
        bell_schedule_class_periods.has_class_period_duplicate_dates,

        (
            overlaps.k_course_section is not null
        ) as has_class_period_overlap

    from course_sections

    join course_section_class_periods
        on course_section_class_periods.k_course_section =
            course_sections.k_course_section

    join class_periods
        on class_periods.k_class_period =
            course_section_class_periods.k_class_period

    join bell_schedule_class_periods
        on bell_schedule_class_periods.k_class_period =
            class_periods.k_class_period

    join bell_schedules
        on bell_schedules.k_bell_schedule =
            bell_schedule_class_periods.k_bell_schedule

    left join class_period_overlap_participants overlaps
        on overlaps.k_course_section =
            course_sections.k_course_section
        and overlaps.k_class_period =
            class_periods.k_class_period
        and overlaps.k_bell_schedule =
            bell_schedules.k_bell_schedule
)

select *
from formatted
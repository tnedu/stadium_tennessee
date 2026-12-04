{{
  config(
    materialized="table",
    schema="build"
  )
}}

with course_section_schedules as (
    select *
    from {{ ref('bld_ef3__course_section_schedule') }}
),
bell_schedule_dates as (
    select *
    from {{ ref('dtl_bell_schedule_date') }}
),
class_period_meeting_times as (
    select *
    from {{ ref('dtl_class_period_meeting_time') }}
),
joined as (
    /*
     * Grain:
     * One course section x calendar date x class period
     * x bell schedule x meeting-time interval.
     *
     * Each row represents a configured meeting-time interval
     * occurring on a date assigned to its bell schedule.
     *
     * Duplicate scheduling paths are intentionally preserved.
     * Non-school and missing-calendar dates are retained.
     */
    select
        schedules.k_school,
        schedules.k_course_section,
        schedules.k_class_period,
        schedules.k_bell_schedule,
        dates.calendar_date,
        dates.is_school_day,
        dates.is_missing_calendar_date,
        meeting_times.k_class_period_meeting_time,
        meeting_times.meeting_time_index,
        meeting_times.meeting_time_sequence,
        meeting_times.start_time,
        meeting_times.end_time,
        meeting_times.military_start_time,
        meeting_times.military_end_time,
        meeting_times.meeting_time_duration,
        meeting_times.has_raw_end_time_before_start_time,
        schedules.tenant_code,
        schedules.school_year
    from course_section_schedules schedules
    join bell_schedule_dates dates
        on dates.k_bell_schedule = schedules.k_bell_schedule
    join class_period_meeting_times meeting_times
        on meeting_times.k_class_period = schedules.k_class_period
)
select * from joined
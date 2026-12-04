{{
  config(
    materialized="table",
    schema="wh",
    post_hook=[
        "alter table {{ this }} alter column k_school set not null",
        "alter table {{ this }} alter column k_course_section set not null",
        "alter table {{ this }} alter column calendar_date set not null"
    ]
  )
}}

with course_sections as (
    select *
    from {{ ref('dim_course_section') }}
),

daily_schedules as (
    select *
    from {{ ref('bld_ef3__course_section_daily_schedule') }}
),

schedule_intervals as (
    select
        k_course_section,
        calendar_date,
        k_class_period
    from {{ ref('bld_ef3__course_section_daily_schedule_interval') }}
),

class_periods as (
    select
        k_class_period,
        has_overlapping_meeting_times
    from {{ ref('dim_class_period') }}
),

calendar_dates as (
    /*
     * Grain: One school x calendar date.
     *
     * Multiple calendars may contain the same date.
     * A date is considered a school day when at least
     * one calendar identifies it as such.
     *
     * Preserve the distinction between a non-school date
     * and a date absent from every school calendar.
     */
    select
        k_school,
        calendar_date,

        max(
            case
                when is_school_day then 1
                else 0
            end
        ) = 1 as is_school_day

    from {{ ref('dim_calendar_date') }}
     group by
        k_school,
        calendar_date
),

student_date_ranges as (
    select *
    from {{ ref('bld_ef3__course_section_student_date_ranges') }}
),

class_period_duplicate_dates as (
    select
        k_course_section,
        calendar_date
    from {{ ref('bld_ef3__course_section_class_period_duplicate_date') }}
    group by
        k_course_section,
        calendar_date
),

class_period_overlaps as (
    select
        k_course_section,
        calendar_date
    from {{ ref('bld_ef3__course_section_class_period_overlap') }}
    group by
        k_course_section,
        calendar_date
),

daily_meeting_time_issues as (
    /*
     * Grain: One course section x calendar date.
     *
     * Flag only dates on which an affected class period
     * is actually scheduled.
     *
     * Multiple meeting-time intervals and bell-schedule paths
     * cannot multiply the resulting daily rows.
     */
    select
        intervals.k_course_section,
        intervals.calendar_date,

        max(
            case
                when class_periods.has_overlapping_meeting_times
                then 1 else 0
            end
        ) = 1 as has_overlapping_meeting_times

    from schedule_intervals intervals

    join class_periods
        on class_periods.k_class_period =
            intervals.k_class_period

    group by
        intervals.k_course_section,
        intervals.calendar_date
),

daily_student_coverage as (
    /*
     * Grain: One course section x calendar date.
     *
     * A section has students on a date when at least one
     * student association covers that date.
     *
     * Grouping prevents overlapping student coverage ranges
     * from multiplying daily schedule rows.
     */
    select
        schedules.k_course_section,
        schedules.calendar_date,
        true as has_students

    from daily_schedules schedules

    join course_sections sections
        on sections.k_course_section =
            schedules.k_course_section

    join student_date_ranges students
        on students.k_course_section =
            schedules.k_course_section

        and students.tenant_code =
            sections.tenant_code

        and students.school_year =
            sections.school_year

        and schedules.calendar_date >=
            students.student_coverage_begin_date

        and (
            students.student_coverage_end_date is null
            or schedules.calendar_date <=
                students.student_coverage_end_date
        )

    group by
        schedules.k_course_section,
        schedules.calendar_date
),

formatted as (
    /*
     * Grain: One course section x calendar date.
     *
     * Daily metrics come from the shared build model.
     * Calendar and scheduling diagnostics describe this
     * specific date rather than the section as a whole.
     *
     * Configured course-section columns are included for
     * downstream scheduling and ADM calculations.
     */
    select
        -- section and course keys
        sections.k_school,
        sections.k_course_section,
        sections.k_course,

        sections.tenant_code,
        sections.school_year,

        -- section attributes
        sections.section_id,
        sections.local_course_code,
        sections.course_code,
        sections.session_name,
        sections.is_schedule_exempt,

        -- configured course section columns
        {{ schedule_object_select_fields(
            object_name='course_section',
            source_alias='sections'
        ) }}

        -- scheduled date and calendar status
        schedules.calendar_date,
        calendar_dates.is_school_day,

        (
            calendar_dates.calendar_date is null
        ) as is_missing_calendar_date,

        -- student coverage on this date
        (
            students.k_course_section is not null
        ) as has_students,

        -- daily scheduling metrics
        schedules.first_start_time,
        schedules.scheduled_minutes,
        schedules.scheduled_minutes_without_overlap,

        -- date-specific scheduling diagnostics
        coalesce(
            meeting_time_issues.has_overlapping_meeting_times,
            false
        ) as has_overlapping_meeting_times,

        (
            duplicate_dates.k_course_section is not null
        ) as has_class_period_duplicate_dates,

        (
            overlaps.k_course_section is not null
        ) as has_class_period_overlap

    from daily_schedules schedules

    join course_sections sections
        on sections.k_course_section =
            schedules.k_course_section

    left join calendar_dates
        on calendar_dates.k_school =
            sections.k_school
        and calendar_dates.calendar_date =
            schedules.calendar_date

    left join daily_student_coverage students
        on students.k_course_section =
            schedules.k_course_section
        and students.calendar_date =
            schedules.calendar_date

    left join daily_meeting_time_issues meeting_time_issues
        on meeting_time_issues.k_course_section =
            schedules.k_course_section
        and meeting_time_issues.calendar_date =
            schedules.calendar_date

    left join class_period_duplicate_dates duplicate_dates
        on duplicate_dates.k_course_section =
            schedules.k_course_section
        and duplicate_dates.calendar_date =
            schedules.calendar_date

    left join class_period_overlaps overlaps
        on overlaps.k_course_section =
            schedules.k_course_section
        and overlaps.calendar_date =
            schedules.calendar_date
)

select *
from formatted
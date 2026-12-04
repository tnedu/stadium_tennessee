{{
  config(
    materialized="table",
    schema="build"
  )
}}

with student_section_periods as (
    select
        k_student,
        k_school,
        k_course_section,
        tenant_code,
        school_year,
        begin_date,
        effective_begin_date,
        effective_end_date
    from {{ ref('bld_ef3__student_course_section_period') }}
),

course_section_daily_schedules as (
    select
        k_school,
        k_course_section,
        calendar_date,

        is_school_day,
        is_missing_calendar_date,
        is_schedule_exempt,

        first_start_time,
        scheduled_minutes,
        scheduled_minutes_without_overlap,

        has_overlapping_meeting_times,
        has_class_period_duplicate_dates,
        has_class_period_overlap

    from {{ ref('fct_course_section_daily_schedule') }}
),

formatted as (
    /*
     * Grain:
     * One student x course section x StudentSectionAssociation
     * begin date x configured calendar date.
     *
     * Each association contributes independently.
     *
     * Effective periods are already merged and non-overlapping,
     * so each association/date is represented once.
     *
     * Duplicate StudentSectionAssociations for the same section
     * remain separate.
     */
    select
        periods.k_student,
        periods.k_school,
        periods.k_course_section,
        periods.tenant_code,
        periods.school_year,
        periods.begin_date,

        schedules.calendar_date,

        schedules.is_school_day,
        schedules.is_missing_calendar_date,
        schedules.is_schedule_exempt,

        schedules.first_start_time,
        schedules.scheduled_minutes,
        schedules.scheduled_minutes_without_overlap,

        schedules.has_overlapping_meeting_times,
        schedules.has_class_period_duplicate_dates,
        schedules.has_class_period_overlap

    from student_section_periods periods

    join course_section_daily_schedules schedules
        on schedules.k_course_section =
            periods.k_course_section
        and schedules.k_school =
            periods.k_school

        and schedules.calendar_date >=
            periods.effective_begin_date

        and (
            periods.effective_end_date is null
            or schedules.calendar_date <=
                periods.effective_end_date
        )
)

select *
from formatted
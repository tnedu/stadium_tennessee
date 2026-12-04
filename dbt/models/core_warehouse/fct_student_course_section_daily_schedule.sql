{{
  config(
    materialized="view",
    schema="wh"
  )
}}

with student_section_periods as (
    select
        k_student,
        k_school,
        k_course_section,
        begin_date,
        effective_begin_date,
        effective_end_date
    from {{ ref('bld_ef3__student_course_section_period') }}
),

course_section_daily_schedules as (
    select *
    from {{ ref('fct_course_section_daily_schedule') }}
),

applicable_schedule_dates as (
    /*
     * Grain:
     * One student x course section x StudentSectionAssociation
     * begin date x configured calendar date.
     *
     * Each StudentSectionAssociation contributes independently.
     *
     * Effective periods already incorporate optional school
     * enrollment bounds. DISTINCT prevents multiple effective
     * periods from duplicating the same association/date.
     *
     * Only keys and dates participate in deduplication.
     */
    select distinct
        periods.k_student,
        periods.k_school,
        periods.k_course_section,
        periods.begin_date,
        schedules.calendar_date
    from student_section_periods periods
    join course_section_daily_schedules schedules
        on schedules.k_course_section = periods.k_course_section
        and schedules.k_school = periods.k_school
        and schedules.calendar_date >= periods.effective_begin_date
        and (
            periods.effective_end_date is null
            or schedules.calendar_date <=
                periods.effective_end_date
        )
),

formatted as (
    /*
     * Grain:
     * One student x course section x StudentSectionAssociation
     * begin date x configured calendar date.
     *
     * Wide presentation view for ADM and other consumers.
     *
     * Daily scheduling measures and diagnostics come from
     * fct_course_section_daily_schedule.
     *
     * Descriptive section attributes and configurable columns
     * come from dim_course_section.
     *
     * No schedule patterns or nested schedule arrays.
     */
    select
        -- student-section association
        dates.k_student,
        dates.begin_date,

        -- school and course keys
        schedules.k_school,
        schedules.k_course_section,
        schedules.k_course,

        schedules.tenant_code,
        schedules.school_year,

        -- configured schedule date
        schedules.calendar_date,
        schedules.is_school_day,
        schedules.is_missing_calendar_date,

        schedules.section_id,
        schedules.local_course_code,
        schedules.course_code,
        schedules.session_name,

        -- course section attributes
        schedules.is_schedule_exempt,

        -- configured course section columns
        {{ schedule_object_select_fields(
            object_name='course_section',
            source_alias='schedules'
        ) }}

        -- daily scheduling metrics
        schedules.first_start_time,
        schedules.scheduled_minutes,
        schedules.scheduled_minutes_without_overlap,

        -- date-specific scheduling diagnostics
        schedules.has_overlapping_meeting_times,
        schedules.has_class_period_duplicate_dates,
        schedules.has_class_period_overlap

    from applicable_schedule_dates dates
    join course_section_daily_schedules schedules
        on schedules.k_course_section = dates.k_course_section
        and schedules.k_school = dates.k_school
        and schedules.calendar_date = dates.calendar_date
)

select *
from formatted
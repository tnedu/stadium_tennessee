{{
  config(
    materialized="table",
    schema="build"
  )
}}

with student_section_periods as (
    select *
    from {{ ref('bld_ef3__student_course_section_period') }}
),

course_section_daily_schedules as (
    select
        k_course_section,
        calendar_date,

        scheduled_minutes,
        scheduled_minutes_without_overlap,

        has_overlapping_meeting_times,
        has_class_period_duplicate_dates,
        has_class_period_overlap

    from {{ ref('fct_course_section_daily_schedule') }}
),

effective_period_summary as (
    /*
     * Grain: One StudentSectionAssociation.
     *
     * Count continuous effective periods and preserve their
     * overall boundaries. Gaps are represented by the
     * underlying period records, not filled in here.
     */
    select
        k_student,
        k_course_section,
        begin_date,

        count(*) as effective_period_count,

        min(effective_begin_date) as first_effective_date,
        case
            when count(*) > count(effective_end_date)
            then null
            else max(effective_end_date)
        end as last_effective_date

    from student_section_periods

    group by
        k_student,
        k_course_section,
        begin_date
),

applicable_schedule_dates as (
    /*
     * Grain: One StudentSectionAssociation x scheduled date.
     *
     * A configured course-section date is applicable when it
     * falls within at least one effective student-section period.
     *
     * DISTINCT prevents overlapping effective periods from
     * counting the same scheduled date more than once.
     */
    select distinct
        periods.k_student,
        periods.k_course_section,
        periods.begin_date,

        schedules.calendar_date,

        schedules.scheduled_minutes,
        schedules.scheduled_minutes_without_overlap,

        schedules.has_overlapping_meeting_times,
        schedules.has_class_period_duplicate_dates,
        schedules.has_class_period_overlap

    from student_section_periods periods

    join course_section_daily_schedules schedules
        on schedules.k_course_section =
            periods.k_course_section

        and schedules.calendar_date >=
            periods.effective_begin_date

        and (
            periods.effective_end_date is null
            or schedules.calendar_date <=
                periods.effective_end_date
        )
),

schedule_summary as (
    /*
     * Grain: One StudentSectionAssociation.
     *
     * Scheduling metrics include only configured dates
     * covered by the student's effective periods.
     *
     * Configured minutes preserve duplicate scheduling paths.
     * Unique minutes preserve the course section's daily
     * overlap-adjusted duration.
     */
    select
        k_student,
        k_course_section,
        begin_date,

        min(calendar_date) as first_schedule_date,
        max(calendar_date) as last_schedule_date,
        count(*) as date_count,

        sum(scheduled_minutes) as total_scheduled_minutes,

        sum(scheduled_minutes_without_overlap)
            as total_scheduled_minutes_without_overlap,

        cast(
            cast(sum(scheduled_minutes) as decimal(18, 2))
            / count(*)
            as decimal(10, 2)
        ) as avg_scheduled_minutes_per_day,

        cast(
            cast(
                sum(scheduled_minutes_without_overlap)
                as decimal(18, 2)
            )
            / count(*)
            as decimal(10, 2)
        ) as avg_scheduled_minutes_without_overlap_per_day,

        max(
            case
                when has_overlapping_meeting_times
                then 1 else 0
            end
        ) = 1 as has_overlapping_meeting_times,

        max(
            case
                when has_class_period_duplicate_dates
                then 1 else 0
            end
        ) = 1 as has_class_period_duplicate_dates,

        max(
            case
                when has_class_period_overlap
                then 1 else 0
            end
        ) = 1 as has_class_period_overlap

    from applicable_schedule_dates

    group by
        k_student,
        k_course_section,
        begin_date
),

formatted as (
    select
        periods.k_student,
        periods.k_course_section,
        periods.begin_date,

        periods.effective_period_count,
        periods.first_effective_date,
        periods.last_effective_date,

        schedules.first_schedule_date,
        schedules.last_schedule_date,
        schedules.date_count,

        schedules.total_scheduled_minutes,
        schedules.total_scheduled_minutes_without_overlap,

        schedules.avg_scheduled_minutes_per_day,
        schedules.avg_scheduled_minutes_without_overlap_per_day,

        coalesce(
            schedules.has_overlapping_meeting_times,
            false
        ) as has_overlapping_meeting_times,

        coalesce(
            schedules.has_class_period_duplicate_dates,
            false
        ) as has_class_period_duplicate_dates,

        coalesce(
            schedules.has_class_period_overlap,
            false
        ) as has_class_period_overlap

    from effective_period_summary periods

    left join schedule_summary schedules
        on schedules.k_student = periods.k_student
        and schedules.k_course_section = periods.k_course_section
        and schedules.begin_date = periods.begin_date
)

select *
from formatted
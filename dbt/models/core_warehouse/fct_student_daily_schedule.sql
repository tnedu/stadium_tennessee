{{
  config(
    materialized="table",
    schema="wh",
    post_hook=[
        "alter table {{ this }} alter column k_student set not null",
        "alter table {{ this }} alter column k_school set not null",
        "alter table {{ this }} alter column calendar_date set not null",
        "alter table {{ this }} add primary key (k_student, k_school, calendar_date)"
    ]
  )
}}

with student_section_dates as (
    select *
    from {{ ref('bld_ef3__student_course_section_daily_schedule') }}
),

daily_schedule_metrics as (
    /*
     * Grain: One student x school x scheduled date.
     *
     * Configured minutes preserve every applicable
     * StudentSectionAssociation, including duplicate associations,
     * duplicate scheduling paths, and overlapping meeting times.
     *
     * Non-exempt configured minutes follow the same rules,
     * excluding schedule-exempt sections.
     */
    select
        k_student,
        k_school,
        tenant_code,
        school_year,
        calendar_date,

        max(
            case when is_school_day then 1 else 0 end
        ) = 1 as is_school_day,

        max(
            case when is_missing_calendar_date then 1 else 0 end
        ) = 1 as is_missing_calendar_date,

        count(*) as course_section_count,
        min(first_start_time) as first_start_time,
        sum(scheduled_minutes) as scheduled_minutes,

        sum(
            case
                when not is_schedule_exempt
                then scheduled_minutes
                else 0
            end
        ) as scheduled_minutes_not_schedule_exempt,

        max(
            case
                when has_overlapping_meeting_times then 1
                else 0
            end
        ) = 1 as has_overlapping_meeting_times,

        max(
            case
                when has_class_period_duplicate_dates then 1
                else 0
            end
        ) = 1 as has_class_period_duplicate_dates,

        max(
            case
                when has_class_period_overlap then 1
                else 0
            end
        ) = 1 as has_class_period_overlap,

        max(
            case when not is_schedule_exempt then 1 else 0 end
        ) = 1 as has_non_exempt_sections

    from student_section_dates
    group by
        k_student,
        k_school,
        tenant_code,
        school_year,
        calendar_date
),

student_schedule_intervals as (
    /*
     * Grain:
     * One student x school x date x distinct non-exempt
     * meeting-time interval.
     *
     * Exempt sections never enter the interval-union calculation.
     *
     * Duplicate StudentSectionAssociations and scheduling paths
     * cannot inflate unique occupied duration.
     */
    select distinct
        dates.k_student,
        dates.k_school,
        dates.calendar_date,
        intervals.military_start_time,
        intervals.military_end_time
    from student_section_dates dates
    join {{ ref('bld_ef3__course_section_daily_schedule_interval' ) }} intervals
        on intervals.k_course_section = dates.k_course_section
        and intervals.calendar_date = dates.calendar_date
    where not dates.is_schedule_exempt
        and intervals.military_start_time is not null
        and intervals.military_end_time is not null
        and intervals.military_end_time > intervals.military_start_time
),

interval_running_end as (
    /*
     * Find the furthest ending time among preceding
     * non-exempt intervals for each student/day.
     */
    select
        *,
        max(military_end_time) over (
            partition by
                k_student,
                k_school,
                calendar_date
            order by
                military_start_time,
                military_end_time
            rows between unbounded preceding and 1 preceding
        ) as previous_max_military_end_time
    from student_schedule_intervals
),

interval_groups as (
    /*
     * Identify connected groups of overlapping intervals.
     *
     * Adjacent intervals start separate groups, but their
     * combined occupied duration remains correct.
     */
    select
        *,

        sum(
            case
                when previous_max_military_end_time is null
                    or military_start_time >=
                        previous_max_military_end_time
                then 1
                else 0
            end
        ) over (
            partition by
                k_student,
                k_school,
                calendar_date
            order by
                military_start_time,
                military_end_time
            rows between unbounded preceding and current row
        ) as interval_group

    from interval_running_end
),

merged_intervals as (
    /*
     * Grain:
     * One student x school x date x merged
     * non-exempt occupied interval.
     */
    select
        k_student,
        k_school,
        calendar_date,
        interval_group,
        min(military_start_time) as military_start_time,
        max(military_end_time) as military_end_time
    from interval_groups
    group by
        k_student,
        k_school,
        calendar_date,
        interval_group
),

daily_non_exempt_unique_duration as (
    /*
     * Grain: One student x school x scheduled date.
     *
     * Calculate unique occupied minutes across all applicable
     * non-exempt sections.
     *
     * Each minute contributes once, regardless of duplicate
     * associations, scheduling paths, or overlapping sections.
     */
    select
        k_student,
        k_school,
        calendar_date,
        sum(
            timediff(minute, 
                concat('2020-01-01 ', military_start_time)::timestamp,
                concat('2020-01-01 ', military_end_time)::timestamp
            )
        ) as scheduled_minutes_not_schedule_exempt_without_overlap
    from merged_intervals
    group by
        k_student,
        k_school,
        calendar_date
),

course_section_overlaps as (
    /*
     * Grain: One student x school x date with at least
     * one overlap between different non-exempt sections.
     */
    select
        k_student,
        k_school,
        calendar_date,
        true as has_course_section_overlap
    from {{ ref('bld_ef3__student_daily_course_section_overlap') }}
    group by
        k_student,
        k_school,
        calendar_date
),

duplicate_course_section_associations as (
    /*
     * Grain: One student x school x calendar date.
     *
     * Identify multiple StudentSectionAssociations for
     * the same course section on the same scheduled date.
     *
     * Schedule-exempt sections are included because this
     * diagnostic describes duplicate source associations.
     */
    select
        k_student,
        k_school,
        calendar_date,
        true as has_duplicate_course_section_associations
    from student_section_dates
    group by
        k_student,
        k_school,
        calendar_date
    having count(*) > count(distinct k_course_section)
),

formatted as (
    /*
     * Grain: One student x school x scheduled date.
     *
     * Configured minutes preserve all scheduling occurrences.
     *
     * Non-exempt configured minutes preserve duplicates and
     * overlaps, while non-exempt unique minutes count each
     * occupied minute only once.
     */
    select
        metrics.k_student,
        metrics.k_school,

        metrics.tenant_code,
        metrics.school_year,

        metrics.calendar_date,
        metrics.is_school_day,
        metrics.is_missing_calendar_date,

        metrics.course_section_count,
        metrics.first_start_time,

        -- all configured sections
        metrics.scheduled_minutes,

        -- non-exempt sections
        metrics.scheduled_minutes_not_schedule_exempt,

        case
            when not metrics.has_non_exempt_sections
            then 0
            else unique_duration.scheduled_minutes_not_schedule_exempt_without_overlap
        end as scheduled_minutes_not_schedule_exempt_without_overlap,

         -- student scheduling diagnostics
        (
            duplicates.k_student is not null
        ) as has_duplicate_course_section_associations,

        (
            overlaps.k_student is not null
        ) as has_course_section_overlap,

        -- inherited course-section scheduling diagnostics
        metrics.has_overlapping_meeting_times,
        metrics.has_class_period_duplicate_dates,
        metrics.has_class_period_overlap

    from daily_schedule_metrics metrics

    left join daily_non_exempt_unique_duration unique_duration
        on unique_duration.k_student = metrics.k_student
        and unique_duration.k_school = metrics.k_school
        and unique_duration.calendar_date = metrics.calendar_date

    left join course_section_overlaps overlaps
        on overlaps.k_student = metrics.k_student
        and overlaps.k_school = metrics.k_school
        and overlaps.calendar_date = metrics.calendar_date

    left join duplicate_course_section_associations duplicates
        on duplicates.k_student = metrics.k_student
        and duplicates.k_school = metrics.k_school
        and duplicates.calendar_date = metrics.calendar_date
)

select *
from formatted
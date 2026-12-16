{{
  config(
    materialized="table",
    schema="build"
  )
}}

with course_sections as (
    select
        k_course_section
    from {{ ref('stg_ef3__sections') }}
),

daily_schedules as (
    select *
    from {{ ref('bld_ef3__course_section_daily_schedule') }}
),

schedule_relationships as (
    select *
    from {{ ref('bld_ef3__course_section_schedule') }}
),

class_periods as (
    select
        k_class_period,
        has_overlapping_meeting_times
    from {{ ref('dim_class_period') }}
),

bell_schedule_dates as (
    select
        k_bell_schedule,
        calendar_date,
        is_school_day
    from {{ ref('dtl_bell_schedule_date') }}
),

bell_schedule_class_periods as (
    select
        k_bell_schedule,
        k_class_period,
        has_class_period_duplicate_dates
    from {{ ref('brg_bell_schedule_class_period') }}
),

section_schedule_metrics as (
    /*
     * Grain: One course section.
     *
     * Each daily row represents one distinct configured date.
     * Durations remain date-weighted and preserve the semantics
     * established by the daily schedule build model.
     */
    select
        k_course_section,

        min(calendar_date) as first_date,
        max(calendar_date) as last_date,
        count(*) as date_count,
        concat(
            {% for day, label in [
                (1, 'M'),
                (2, 'T'),
                (3, 'W'),
                (4, 'R'),
                (5, 'F'),
                (6, 'S'),
                (7, 'U')
            ] %}
                case
                    when max(
                        case
                            when {{ day_of_week('calendar_date') }} = {{ day }}
                            then 1 else 0
                        end
                    ) = 1
                    then '{{ label }}'
                    else ''
                end
                {% if not loop.last %}, {% endif %}
            {% endfor %}
        ) as inferred_weekdays,

        sum(scheduled_minutes) as total_scheduled_minutes,

        sum(scheduled_minutes_without_overlap)
            as total_scheduled_minutes_without_overlap,

        case
            when count(*) > 0
            then cast(
                cast(sum(scheduled_minutes) as decimal(18, 2))
                / count(*)
                as decimal(10, 2)
            )
        end as avg_scheduled_minutes_per_day,

        case
            when count(*) > 0
            then cast(
                cast(
                    sum(scheduled_minutes_without_overlap)
                    as decimal(18, 2)
                )
                / count(*)
                as decimal(10, 2)
            )
        end as avg_scheduled_minutes_without_overlap_per_day

    from daily_schedules
    group by k_course_section
),

section_class_period_issues as (
    /*
     * Grain: One course section.
     *
     * A section inherits the meeting-time diagnostic from
     * any of its assigned class periods.
     */
    select
        relationships.k_course_section,

        max(
            case
                when class_periods.has_overlapping_meeting_times
                then 1 else 0
            end
        ) = 1 as has_overlapping_meeting_times

    from schedule_relationships relationships

    join class_periods
        on class_periods.k_class_period =
            relationships.k_class_period

    group by relationships.k_course_section
),

section_duplicate_date_issues as (
    /*
     * Grain: One course section.
     *
     * A section is flagged when any of its class-period/bell-schedule
     * relationships has duplicate configured dates across schedules.
     */
    select
        relationships.k_course_section,

        max(
            case
                when bell_schedule_class_periods
                    .has_class_period_duplicate_dates
                then 1 else 0
            end
        ) = 1 as has_class_period_duplicate_dates

    from schedule_relationships relationships

    join bell_schedule_class_periods
        on bell_schedule_class_periods.k_bell_schedule =
            relationships.k_bell_schedule
        and bell_schedule_class_periods.k_class_period =
            relationships.k_class_period

    group by relationships.k_course_section
),

section_calendar_dates as (
    /*
     * Grain: One course section x configured date.
     *
     * DISTINCT prevents the same calendar problem from appearing
     * multiple times when several class periods or bell schedules
     * reference the same date.
     *
     * Source relationships remain unchanged.
     */
    select distinct
        relationships.k_course_section,
        dates.calendar_date,

        dates.is_school_day

    from schedule_relationships relationships

    join bell_schedule_dates dates
        on dates.k_bell_schedule =
            relationships.k_bell_schedule
),

non_school_dates as (
    select
        k_course_section,

        {{ edu_edfi_source.json_array_agg(
            'calendar_date',
            order_by='calendar_date'
        ) }} as non_school_dates

    from section_calendar_dates

    where calendar_date is not null
        and is_school_day = false

    group by k_course_section
),

missing_calendar_dates as (
    select
        k_course_section,

        {{ edu_edfi_source.json_array_agg(
            'calendar_date',
            order_by='calendar_date'
        ) }} as missing_calendar_dates

    from section_calendar_dates

    where calendar_date is null

    group by k_course_section
),

section_class_period_overlaps as (
    select
        k_course_section,
        true as has_class_period_overlap
    from {{ ref('bld_ef3__course_section_class_period_overlap') }}
    group by k_course_section
),

section_students as (
    /*
     * Grain: One course section with at least one student association.
     *
     * Any student-section association qualifies, regardless of
     * enrollment dates or status.
     *
     * Using staging avoids circular dependencies through
     * dim_course_section and fct_student_section_association.
     */
    select
        k_course_section,
        true as has_students
    from {{ ref('stg_ef3__student_section_associations') }}
    group by k_course_section
),

formatted as (
    select
        sections.k_course_section,

        coalesce(
            section_students.has_students,
            false
        ) as has_students,

        metrics.first_date,
        metrics.last_date,
        metrics.date_count,
        metrics.inferred_weekdays,

        metrics.total_scheduled_minutes,
        metrics.total_scheduled_minutes_without_overlap,

        metrics.avg_scheduled_minutes_per_day,
        metrics.avg_scheduled_minutes_without_overlap_per_day,

        coalesce(
            class_period_issues.has_overlapping_meeting_times,
            false
        ) as has_overlapping_meeting_times,

        non_school_dates.non_school_dates,
        missing_calendar_dates.missing_calendar_dates,

        coalesce(
            duplicate_date_issues.has_class_period_duplicate_dates,
            false
        ) as has_class_period_duplicate_dates,

        coalesce(
            section_class_period_overlaps.has_class_period_overlap,
            false
        ) as has_class_period_overlap

    from course_sections sections

    left join section_schedule_metrics metrics
        on metrics.k_course_section =
            sections.k_course_section

    left join section_class_period_issues class_period_issues
        on class_period_issues.k_course_section =
            sections.k_course_section

    left join section_duplicate_date_issues duplicate_date_issues
        on duplicate_date_issues.k_course_section =
            sections.k_course_section

    left join non_school_dates
        on non_school_dates.k_course_section =
            sections.k_course_section

    left join missing_calendar_dates
        on missing_calendar_dates.k_course_section =
            sections.k_course_section

    left join section_class_period_overlaps
        on section_class_period_overlaps.k_course_section =
            sections.k_course_section

    left join section_students
        on section_students.k_course_section =
            sections.k_course_section
)

select *
from formatted
{{
  config(
    materialized="table",
    schema="build"
  )
}}

with schedule_intervals as (
    select *
    from {{ ref('bld_ef3__course_section_daily_schedule_interval') }}
),

daily_schedule_metrics as (
    /*
     * Grain: One course section x calendar date.
     *
     * Sum every configured meeting-time interval, including duplicate
     * bell-schedule paths and overlapping intervals.
     *
     * Invalid or missing durations remain null and do not contribute
     * to the sum.
     */
    select
        k_school,
        k_course_section,
        calendar_date,

        min(military_start_time) as first_start_time,

        sum(meeting_time_duration) as scheduled_minutes

    from schedule_intervals

    group by
        k_school,
        k_course_section,
        calendar_date
),

daily_unique_intervals as (
    /*
     * Grain: One course section x calendar date x distinct interval.
     *
     * Bell-schedule identity is intentionally excluded.
     * Identical intervals only need to participate once when
     * calculating unique occupied time.
     */
    select distinct
        k_course_section,
        calendar_date,
        military_start_time,
        military_end_time

    from schedule_intervals

    where military_start_time is not null
        and military_end_time is not null
        and military_end_time > military_start_time
),

daily_meeting_time_running_end as (
    /*
     * Find the furthest end time among preceding intervals.
     */
    select
        *,

        max(military_end_time) over (
            partition by
                k_course_section,
                calendar_date

            order by
                military_start_time,
                military_end_time

            rows between unbounded preceding and 1 preceding
        ) as previous_max_military_end_time

    from daily_unique_intervals
),

daily_meeting_time_groups as (
    /*
     * Start a new group whenever an interval does not overlap
     * any preceding interval.
     *
     * Adjacent intervals are separate groups but still contribute
     * correctly to total occupied duration.
     */
    select
        *,

        sum(
            case
                when previous_max_military_end_time is null
                    or military_start_time >= previous_max_military_end_time
                then 1
                else 0
            end
        ) over (
            partition by
                k_course_section,
                calendar_date

            order by
                military_start_time,
                military_end_time

            rows between unbounded preceding and current row
        ) as meeting_time_group

    from daily_meeting_time_running_end
),

daily_merged_meeting_times as (
    /*
     * Grain: One course section x date x merged interval group.
     */
    select
        k_course_section,
        calendar_date,
        meeting_time_group,

        min(military_start_time) as military_start_time,
        max(military_end_time) as military_end_time

    from daily_meeting_time_groups

    group by
        k_course_section,
        calendar_date,
        meeting_time_group
),

daily_unique_duration as (
    /*
     * Grain: One course section x calendar date.
     *
     * Calculate the union of all valid meeting-time intervals.
     * Duplicate bell-schedule paths and overlapping class periods
     * cannot inflate this duration.
     */
    select
        k_course_section,
        calendar_date,

        sum(
            timediff(
                minute,
                concat('2020-01-01 ', military_start_time)::timestamp,
                concat('2020-01-01 ', military_end_time)::timestamp
            )
        ) as scheduled_minutes_without_overlap

    from daily_merged_meeting_times

    group by
        k_course_section,
        calendar_date
),

formatted as (
    /*
     * Grain: One course section x calendar date.
     *
     * Left joining unique duration preserves configured schedule
     * dates even when no valid meeting-time intervals exist.
     */
    select
        metrics.k_school,
        metrics.k_course_section,
        metrics.calendar_date,

        metrics.first_start_time,
        metrics.scheduled_minutes,

        unique_duration.scheduled_minutes_without_overlap

    from daily_schedule_metrics metrics

    left join daily_unique_duration unique_duration
        on unique_duration.k_course_section =
            metrics.k_course_section

        and unique_duration.calendar_date =
            metrics.calendar_date
)

select *
from formatted
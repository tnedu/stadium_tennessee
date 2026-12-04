-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="table",
    schema="build"
  )
}}

with schedule_intervals as (
    select
        k_school,
        k_course_section,
        calendar_date,

        k_class_period,
        k_bell_schedule,
        k_class_period_meeting_time,

        military_start_time,
        military_end_time

    from {{ ref('bld_ef3__course_section_daily_schedule_interval') }}

    where military_start_time is not null
        and military_end_time is not null
        and military_end_time > military_start_time
),

overlap_pairs as (
    /*
     * Grain:
     * One course section x date x pair of overlapping
     * class-period/bell-schedule meeting times.
     *
     * Compare different class periods only.
     *
     * The class-period key comparison evaluates each pair
     * in one canonical direction.
     *
     * Preserve both meeting-time intervals and their
     * exact intersection for diagnostic inspection.
     */
    select
        a.k_school,
        a.k_course_section,
        a.calendar_date,

        -- first scheduling relationship
        a.k_class_period as k_class_period_a,
        a.k_bell_schedule as k_bell_schedule_a,
        a.k_class_period_meeting_time as k_meeting_time_a,

        a.military_start_time as start_time_a,
        a.military_end_time as end_time_a,

        -- conflicting scheduling relationship
        b.k_class_period as k_class_period_b,
        b.k_bell_schedule as k_bell_schedule_b,
        b.k_class_period_meeting_time as k_meeting_time_b,

        b.military_start_time as start_time_b,
        b.military_end_time as end_time_b,

        -- exact overlapping interval
        greatest(
            a.military_start_time,
            b.military_start_time
        ) as overlap_start_time,

        least(
            a.military_end_time,
            b.military_end_time
        ) as overlap_end_time

    from schedule_intervals a

    join schedule_intervals b
        on b.k_course_section = a.k_course_section
        and b.calendar_date = a.calendar_date

        /*
         * Evaluate each class-period pair once.
         */
        and a.k_class_period < b.k_class_period

        /*
         * Strict inequalities exclude adjacent intervals.
         */
        and a.military_start_time < b.military_end_time
        and b.military_start_time < a.military_end_time
),

formatted as (
    /*
     * Grain:
     * One course section x date x pair of overlapping
     * class-period/bell-schedule meeting times.
     *
     * Deduplicate identical conflict evidence without
     * merging distinct meeting-time combinations.
     *
     * overlap_minutes describes this specific pairwise
     * intersection, not the section's total excess minutes.
     */
    select distinct
        k_school,
        k_course_section,
        calendar_date,

        k_class_period_a,
        k_bell_schedule_a,
        k_meeting_time_a,
        start_time_a,
        end_time_a,

        k_class_period_b,
        k_bell_schedule_b,
        k_meeting_time_b,
        start_time_b,
        end_time_b,

        overlap_start_time,
        overlap_end_time,

        timediff(
            minute,
            concat(
                '2020-01-01 ',
                overlap_start_time
            )::timestamp,
            concat(
                '2020-01-01 ',
                overlap_end_time
            )::timestamp
        ) as overlap_minutes

    from overlap_pairs
)

select *
from formatted
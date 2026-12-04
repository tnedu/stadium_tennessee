-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="table",
    schema="build"
  )
}}

with meeting_times as (
    select *
    from {{ ref('dtl_class_period_meeting_time') }}
),

overlap_pairs as (
    /*
     * Grain:
     * One class period x pair of overlapping meeting times.
     *
     * Compare each pair once using the meeting-time keys.
     * Strict inequalities allow adjacent intervals.
     */
    select
        a.k_class_period,

        a.k_class_period_meeting_time
            as k_meeting_time_a,
        a.start_time as start_time_a,
        a.end_time as end_time_a,

        b.k_class_period_meeting_time
            as k_meeting_time_b,
        b.start_time as start_time_b,
        b.end_time as end_time_b

    from meeting_times a

    join meeting_times b
        on b.k_class_period = a.k_class_period

        and a.k_class_period_meeting_time <
            b.k_class_period_meeting_time

        and a.military_start_time < b.military_end_time
        and b.military_start_time < a.military_end_time
)

select * from overlap_pairs
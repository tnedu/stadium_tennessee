-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="view",
    schema="wh"
  )
}}

with meeting_time_overlaps as (
    select *
    from {{ ref('bld_ef3__class_period_meeting_time_overlap') }}
),

class_periods as (
    select *
    from {{ ref('dim_class_period') }}
),

formatted as (
    /*
     * Grain:
     * One class period x pair of overlapping meeting times.
     *
     * Presents overlapping meeting times within the same
     * class period using human-readable attributes.
     *
     * Each conflicting pair appears once. The canonical
     * overlap detection is performed upstream.
     */
    select
        -- class period key and school
        class_periods.k_class_period,
        class_periods.k_school,

        class_periods.tenant_code,
        class_periods.school_year,

        -- class period attributes
        class_periods.class_period_name,
        class_periods.first_start_time,
        class_periods.period_duration,
        class_periods.period_duration_without_overlap,
        class_periods.meeting_time_count,

        -- first meeting time
        overlaps.k_meeting_time_a,
        overlaps.start_time_a,
        overlaps.end_time_a,

        -- overlapping meeting time
        overlaps.k_meeting_time_b,
        overlaps.start_time_b,
        overlaps.end_time_b

    from meeting_time_overlaps overlaps

    join class_periods
        on class_periods.k_class_period =
            overlaps.k_class_period
)

select *
from formatted
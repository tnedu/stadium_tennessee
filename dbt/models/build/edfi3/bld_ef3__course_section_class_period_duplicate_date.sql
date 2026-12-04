-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="view",
    schema="build"
  )
}}

with section_schedules as (
    select
        k_course_section,
        k_class_period,
        k_bell_schedule
    from {{ ref('bld_ef3__course_section_schedule') }}
),

duplicate_dates as (
    select *
    from {{ ref('bld_ef3__class_period_bell_schedule_duplicate_date') }}
),

formatted as (
    /*
     * Grain:
     * One course section x class period x configured date
     * x pair of conflicting bell schedules.
     *
     * Both bell schedules must be associated with the same
     * course section and class period.
     *
     * Each conflicting pair is represented once, using the
     * canonical ordering established by the upstream build.
     *
     * Human-readable attributes are added by the downstream
     * presentation fact.
     */
    select
        schedule_a.k_course_section,
        duplicates.k_class_period,
        duplicates.calendar_date,

        duplicates.k_bell_schedule_a,
        duplicates.k_bell_schedule_b

    from duplicate_dates duplicates

    join section_schedules schedule_a
        on schedule_a.k_class_period =
            duplicates.k_class_period
        and schedule_a.k_bell_schedule =
            duplicates.k_bell_schedule_a

    join section_schedules schedule_b
        on schedule_b.k_course_section =
            schedule_a.k_course_section
        and schedule_b.k_class_period =
            duplicates.k_class_period
        and schedule_b.k_bell_schedule =
            duplicates.k_bell_schedule_b
)

select *
from formatted
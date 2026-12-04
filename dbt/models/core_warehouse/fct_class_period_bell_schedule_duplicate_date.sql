-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="view",
    schema="wh"
  )
}}

with duplicate_dates as (
    select *
    from {{ ref('bld_ef3__class_period_bell_schedule_duplicate_date') }}
),

class_periods as (
    select *
    from {{ ref('dim_class_period') }}
),

bell_schedules as (
    select *
    from {{ ref('dim_bell_schedule') }}
),

duplicate_date_participants as (
    /*
     * Grain:
     * One class period x date x participating bell schedule
     * x conflicting bell schedule.
     *
     * The build model stores each conflict once.
     * Represent both directions so either bell schedule
     * can be used to find the conflict.
     */
    select
        k_class_period,
        calendar_date,
        k_bell_schedule_a as k_bell_schedule,
        k_bell_schedule_b as k_duplicate_bell_schedule
    from duplicate_dates

    union all

    select
        k_class_period,
        calendar_date,
        k_bell_schedule_b as k_bell_schedule,
        k_bell_schedule_a as k_duplicate_bell_schedule
    from duplicate_dates
),

duplicate_date_rollup as (
    /*
     * Grain:
     * One class period x participating bell schedule
     * x conflicting bell schedule.
     *
     * Collect all configured dates on which the same
     * class period appears in both bell schedules.
     *
     * The underlying build model already guarantees
     * unique canonical conflict/date combinations.
     */
    select
        k_class_period,
        k_bell_schedule,
        k_duplicate_bell_schedule,

        count(*) as duplicate_date_count,

        {{ edu_edfi_source.json_array_agg(
            'calendar_date',
            order_by='calendar_date'
        ) }} as duplicate_dates

    from duplicate_date_participants

    group by
        k_class_period,
        k_bell_schedule,
        k_duplicate_bell_schedule
),

formatted as (
    /*
     * Grain:
     * One class period x date x participating bell schedule
     * x conflicting bell schedule.
     *
     * Presents each duplicate-date conflict from both
     * bell schedules' perspectives.
     *
     * All configured dates participate, including non-school
     * dates and dates missing from the school calendar.
     */
    select
        -- relationship keys
        duplicates.k_class_period,
        duplicates.k_bell_schedule,
        duplicates.k_duplicate_bell_schedule,

        -- school and tenant
        class_periods.k_school,
        class_periods.tenant_code,
        class_periods.school_year,

        -- class period
        class_periods.class_period_name,
        class_periods.first_start_time,
        class_periods.period_duration,

        -- participating bell schedule
        bell_schedules.bell_schedule_name,

        -- conflicting bell schedule
        duplicate_bell_schedules.bell_schedule_name as duplicate_bell_schedule_name,

        duplicates.duplicate_date_count,

        -- diagnostic evidence
        duplicates.duplicate_dates

    from duplicate_date_rollup duplicates

    join class_periods
        on class_periods.k_class_period =
            duplicates.k_class_period

    join bell_schedules
        on bell_schedules.k_bell_schedule =
            duplicates.k_bell_schedule

    join bell_schedules duplicate_bell_schedules
        on duplicate_bell_schedules.k_bell_schedule =
            duplicates.k_duplicate_bell_schedule
)

select *
from formatted
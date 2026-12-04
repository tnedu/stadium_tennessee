-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="table",
    schema="build"
  )
}}

with bell_schedule_class_periods as (
    select
        k_bell_schedule,
        k_class_period
    from {{ ref('stg_ef3__bell_schedules__class_periods') }}
),

bell_schedule_dates as (
    select
        k_bell_schedule,
        calendar_date
    from {{ ref('dtl_bell_schedule_date') }}
),

schedule_dates as (
    /*
     * Grain: One bell schedule x class period x configured date.
     *
     * Include all configured dates, including non-school dates
     * and dates missing from the school calendar.
     *
     * DISTINCT prevents duplicate source relationships or dates
     * from multiplying diagnostic comparisons. Source defects
     * remain preserved in their originating models.
     */
    select distinct
        relationships.k_class_period,
        relationships.k_bell_schedule,
        dates.calendar_date

    from bell_schedule_class_periods relationships

    join bell_schedule_dates dates
        on dates.k_bell_schedule =
            relationships.k_bell_schedule
),

duplicate_date_pairs as (
    /*
     * Grain:
     * One class period x configured date
     * x pair of conflicting bell schedules.
     *
     * The key comparison evaluates each pair once.
     */
    select
        a.k_class_period,
        a.calendar_date,

        a.k_bell_schedule as k_bell_schedule_a,
        b.k_bell_schedule as k_bell_schedule_b

    from schedule_dates a

    join schedule_dates b
        on b.k_class_period = a.k_class_period
        and b.calendar_date = a.calendar_date
        and a.k_bell_schedule < b.k_bell_schedule
)

select *
from duplicate_date_pairs
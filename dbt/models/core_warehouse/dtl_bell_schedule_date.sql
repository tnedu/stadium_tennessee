-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="table",
    schema="wh",
    post_hook=[
        "alter table {{ this }} alter column k_bell_schedule set not null",
        "alter table {{ this }} alter column calendar_date set not null",
        "alter table {{ this }} add constraint fk_{{ this.name }}_bell_schedule foreign key (k_bell_schedule) references {{ ref('dim_bell_schedule') }}"
    ]
  )
}}

with bell_schedule_dates as (
    select *
    from {{ ref('stg_ef3__bell_schedules__dates') }}
),

bell_schedules as (
    select
        k_bell_schedule,
        k_school
    from {{ ref('dim_bell_schedule') }}
),

calendar_dates as (
    /*
     * Grain: One school x calendar date.
     *
     * Multiple calendars may contain the same date.
     * A date is considered a school day when at least
     * one calendar identifies it as such.
     *
     * Preserve the distinction between a non-school date
     * and a date absent from every school calendar.
     */
    select
        k_school,
        calendar_date,

        max(
            case
                when is_school_day then 1
                else 0
            end
        ) = 1 as is_school_day

    from {{ ref('dim_calendar_date') }}
     group by
        k_school,
        calendar_date
),

formatted as (
    select
        bell_schedule_dates.k_bell_schedule,
        bell_schedule_dates.calendar_date,

        calendar_dates.is_school_day,

        (calendar_dates.calendar_date is null) as is_missing_calendar_date

    from bell_schedule_dates

    join bell_schedules
        on bell_schedules.k_bell_schedule =
           bell_schedule_dates.k_bell_schedule

    left join calendar_dates
        on calendar_dates.k_school = bell_schedules.k_school
        and calendar_dates.calendar_date =
            bell_schedule_dates.calendar_date
)

select *
from formatted
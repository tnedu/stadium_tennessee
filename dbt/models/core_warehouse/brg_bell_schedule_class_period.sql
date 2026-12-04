-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="table",
    schema="wh",
    post_hook=[
        "alter table {{ this }} alter column k_bell_schedule set not null",
        "alter table {{ this }} alter column k_class_period set not null",
        "alter table {{ this }} add primary key (k_bell_schedule, k_class_period)",
        "alter table {{ this }} add constraint fk_{{ this.name }}_bell_schedule foreign key (k_bell_schedule) references {{ ref('dim_bell_schedule') }}",
        "alter table {{ this }} add constraint fk_{{ this.name }}_class_period foreign key (k_class_period) references {{ ref('dim_class_period') }}"
    ]
  )
}}

with bell_schedule_class_periods as (
    select *
    from {{ ref('stg_ef3__bell_schedules__class_periods') }}
),

duplicate_dates as (
    /*
     * Each conflict is stored once in the detail model,
     * with two participating bell schedules.
     */
    select
        k_class_period,
        k_bell_schedule_a,
        k_bell_schedule_b
    from {{ ref('bld_ef3__class_period_bell_schedule_duplicate_date') }}
),

duplicate_date_participants as (
    /*
     * Grain: One affected bell schedule x class period.
     *
     * Both sides of a conflict must receive the diagnostic.
     */
    select
        k_class_period,
        k_bell_schedule_a as k_bell_schedule
    from duplicate_dates

    union

    select
        k_class_period,
        k_bell_schedule_b as k_bell_schedule
    from duplicate_dates
),

formatted as (
    select
        relationships.k_bell_schedule,
        relationships.k_class_period,
        relationships.tenant_code,
        relationships.api_year as school_year,

        (
            duplicates.k_bell_schedule is not null
        ) as has_class_period_duplicate_dates

    from bell_schedule_class_periods relationships

    left join duplicate_date_participants duplicates
        on duplicates.k_class_period =
            relationships.k_class_period
        and duplicates.k_bell_schedule =
            relationships.k_bell_schedule
)

select *
from formatted
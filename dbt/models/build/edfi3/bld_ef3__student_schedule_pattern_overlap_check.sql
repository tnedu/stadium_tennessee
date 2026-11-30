{{
  config(
    materialized="table",
    schema="build"
  )
}}

with overlaps as (

    select *
    from {{ ref('bld_ef3__student_schedule_pattern_overlap') }}

),

overlap_dates as (

    select
        k_student_school_association,

        {{ array_explode_value('calendar_date') }}::date
            as calendar_date

    from overlaps

        {{ array_explode(
            'calendar_dates',
            'calendar_date'
        ) }}

)

select count(*) as overlapping_student_days

from (
    select distinct
        k_student_school_association,
        calendar_date
    from overlap_dates
)
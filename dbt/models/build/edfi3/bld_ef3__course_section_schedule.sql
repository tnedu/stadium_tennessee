{{
  config(
    materialized="table",
    schema="build"
  )
}}

with sections as (
    select
        k_course_section,
        k_course_offering,
        tenant_code
    from {{ ref('stg_ef3__sections') }}
),
course_offerings as (
    select
        k_course_offering,
        k_school,
        school_year
    from {{ ref('stg_ef3__course_offerings') }}
),
section_class_periods as (
    select
        k_course_section,
        k_class_period
    from {{ ref('stg_ef3__sections__class_periods') }}
),
bell_schedule_class_periods as (
    select
        k_bell_schedule,
        k_class_period
    from {{ ref('stg_ef3__bell_schedules__class_periods') }}
),
class_periods as (
    select
        k_class_period,
        k_school
    from {{ ref('dim_class_period') }}
),
bell_schedules as (
    select
        k_bell_schedule,
        k_school
    from {{ ref('dim_bell_schedule') }}
),
joined as (
    /*
     * Grain:
     * One course section x class period x bell schedule.
     *
     * A section inherits every bell schedule containing one
     * of its assigned class periods.
     *
     * School keys ensure that scheduling relationships cannot
     * accidentally cross school boundaries.
     *
     * No dates or meeting-time intervals are expanded here.
     */
    select
        sections.k_course_section,
        section_class_periods.k_class_period,
        bell_schedule_class_periods.k_bell_schedule,
        course_offerings.k_school,
        sections.tenant_code,
        course_offerings.school_year
    from sections
    join course_offerings
        on course_offerings.k_course_offering = sections.k_course_offering
    join section_class_periods
        on section_class_periods.k_course_section = sections.k_course_section
    join class_periods
        on class_periods.k_class_period = section_class_periods.k_class_period
        and class_periods.k_school = course_offerings.k_school
    join bell_schedule_class_periods
        on bell_schedule_class_periods.k_class_period = section_class_periods.k_class_period
    join bell_schedules
        on bell_schedules.k_bell_schedule = bell_schedule_class_periods.k_bell_schedule
        and bell_schedules.k_school = course_offerings.k_school
)

select *
from joined
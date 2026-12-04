{{
  config(
    materialized="table",
    schema="wh",
    enabled=var(
        'edu:schedule:bound_student_schedule_dates_by_school_enrollment',
        false
    ),
    post_hook=[
        "alter table {{ this }} alter column k_student_section_schedule_period set not null",
        "alter table {{ this }} add primary key (k_student_section_schedule_period)"
    ]
  )
}}

with enrollment_intersections as (
    select *
    from {{ ref('bld_ef3__student_section_enrollment_intersection') }}
),

formatted as (
    /*
     * Grain:
     * One StudentSectionAssociation x intersecting
     * StudentSchoolAssociation enrollment episode.
     *
     * Preserves the original association dates and their
     * intersection without merging enrollment episodes.
     *
     * This detail explains how enrollment bounds affect
     * student-section scheduling eligibility.
     *
     * Scheduling metrics are calculated separately using
     * merged effective periods, ensuring each applicable
     * student-section date contributes only once.
     */
    select
        k_student_section_schedule_period,

        k_student,
        k_school,
        k_course_section,

        tenant_code,
        school_year,

        section_begin_date,
        section_end_date,

        enrollment_begin_date,
        enrollment_end_date,

        effective_begin_date,
        effective_end_date

    from enrollment_intersections
)

select *
from formatted
{{
  config(
    materialized="table",
    schema="build"
  )
}}

with student_school_associations as (
    select
        k_student,
        k_school,

        tenant_code,
        school_year,

        entry_date as enrollment_begin_date,

        {% if var(
            'edu:enroll:exit_withdraw_date_inclusive',
            true
        ) %}

            exit_withdraw_date

        {% else %}

            dateadd(
                day,
                -1,
                exit_withdraw_date
            )

        {% endif %}::date as enrollment_end_date

    from {{ ref('stg_ef3__student_school_associations') }}
),

student_section_associations as (
    select
        sections.k_student,
        schools.k_school,
        sections.k_course_section,

        sections.tenant_code,
        sections.school_year,

        sections.begin_date as section_begin_date,
        sections.end_date as section_end_date

    from {{ ref('stg_ef3__student_section_associations') }} sections

    join {{ ref('dim_school') }} schools
        on schools.tenant_code = sections.tenant_code
        and schools.school_id = sections.school_id
),

enrollment_intersections as (
    /*
     * Grain:
     * One StudentSectionAssociation x intersecting
     * StudentSchoolAssociation enrollment episode.
     *
     * Each enrollment episode is preserved independently.
     * Overlapping or adjacent intersections are NOT merged.
     */
    select
        sections.k_student,
        sections.k_school,
        sections.k_course_section,

        sections.tenant_code,
        sections.school_year,

        sections.section_begin_date,
        sections.section_end_date,

        enrollments.enrollment_begin_date,
        enrollments.enrollment_end_date,

        greatest(
            sections.section_begin_date,
            enrollments.enrollment_begin_date
        ) as effective_begin_date,

        case
            when sections.section_end_date is null
                and enrollments.enrollment_end_date is null
            then null

            when sections.section_end_date is null
            then enrollments.enrollment_end_date

            when enrollments.enrollment_end_date is null
            then sections.section_end_date

            else least(
                sections.section_end_date,
                enrollments.enrollment_end_date
            )

        end::date as effective_end_date

    from student_section_associations sections

    join student_school_associations enrollments
        on enrollments.k_student = sections.k_student
        and enrollments.k_school = sections.k_school
        and enrollments.tenant_code = sections.tenant_code
        and enrollments.school_year = sections.school_year

        /*
         * Require the enrollment and section association
         * intervals to intersect.
         */
        and enrollments.enrollment_begin_date <= coalesce(
            sections.section_end_date,
            date('9999-12-31')
        )

        and coalesce(
            enrollments.enrollment_end_date,
            date('9999-12-31')
        ) >= sections.section_begin_date
),

formatted as (
    select
        {{ dbt_utils.generate_surrogate_key([
            'k_student',
            'k_school',
            'k_course_section',
            'section_begin_date',
            'enrollment_begin_date'
        ]) }} as k_student_section_schedule_period,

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

    /*
     * Exclude empty intersections, including Tennessee no-shows
     * when exit/withdrawal dates are exclusive.
     */
    where effective_begin_date is not null
        and (
            effective_end_date is null
            or effective_begin_date <= effective_end_date
        )
)

select *
from formatted
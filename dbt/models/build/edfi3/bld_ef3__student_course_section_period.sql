{{
  config(
    materialized="table",
    schema="build"
  )
}}

{% set bound_by_enrollment = var(
    'edu:schedule:bound_student_schedule_dates_by_school_enrollment',
    false
) %}

with

{% if bound_by_enrollment %}

student_course_section_periods as (
    /*
     * Grain:
     * One StudentSectionAssociation x enrollment intersection.
     *
     * Intersections are calculated upstream and will be
     * merged into continuous effective scheduling periods.
     */
    select
        k_student,
        k_school,
        k_course_section,

        tenant_code,
        school_year,

        section_begin_date as begin_date,
        effective_begin_date,
        effective_end_date

    from {{ ref('bld_ef3__student_section_enrollment_intersection') }}
),

{% else %}

student_section_associations as (
    select
        sections.k_student,
        schools.k_school,
        sections.k_course_section,

        sections.tenant_code,
        sections.school_year,

        sections.begin_date,
        sections.end_date

    from {{ ref('stg_ef3__student_section_associations') }} sections

    join {{ ref('dim_school') }} schools
        on schools.tenant_code = sections.tenant_code
        and schools.school_id = sections.school_id
),

student_course_section_periods as (
    /*
     * Without enrollment bounding, each StudentSectionAssociation
     * contributes its original date range.
     */
    select
        k_student,
        k_school,
        k_course_section,

        tenant_code,
        school_year,

        begin_date,
        begin_date as effective_begin_date,
        end_date as effective_end_date

    from student_section_associations
),

{% endif %}

student_section_associations as (
    /*
     * Grain: One StudentSectionAssociation.
     *
     * Section associations exist independently of school enrollment.
     */
    select
        sections.k_student,
        schools.k_school,
        sections.k_course_section,

        sections.tenant_code,
        sections.school_year,

        sections.begin_date,
        sections.end_date

    from {{ ref('stg_ef3__student_section_associations') }} sections

    join {{ ref('dim_school') }} schools
        on schools.tenant_code = sections.tenant_code
        and schools.school_id = sections.school_id
),

valid_periods as (
    /*
     * Remove empty intersections, including Tennessee no-shows
     * when exit dates are configured as exclusive.
     *
     * Open-ended periods use a stable upper bound for merging.
     */
    select
        k_student,
        k_school,
        k_course_section,
        tenant_code,
        school_year,
        begin_date,
        effective_begin_date,

        coalesce(
            effective_end_date,
            date('9999-12-31')
        ) as effective_end_date_bound

    from student_course_section_periods

    where effective_begin_date is not null
        and (
            effective_end_date is null
            or effective_begin_date <= effective_end_date
        )
),

interval_running_end as (
    /*
     * Find the furthest ending date among all preceding periods
     * belonging to the same StudentSectionAssociation.
     *
     * The running maximum correctly handles nested intervals.
     */
    select
        *,

        max(effective_end_date_bound) over (
            partition by
                k_student,
                k_course_section,
                begin_date

            order by
                effective_begin_date,
                effective_end_date_bound

            rows between unbounded preceding and 1 preceding
        ) as previous_max_effective_end_date

    from valid_periods
),

interval_groups as (
    /*
     * Merge overlapping and adjacent effective periods.
     *
     * A new group begins only when at least one uncovered
     * calendar date separates the periods.
     *
     * The upper-bound check avoids adding a day to 9999-12-31.
     */
    select
        *,

        sum(
            case
                when previous_max_effective_end_date is null
                    or (
                        previous_max_effective_end_date
                            < date('9999-12-31')

                        and effective_begin_date > dateadd(
                            day,
                            1,
                            previous_max_effective_end_date
                        )
                    )
                then 1
                else 0
            end
        ) over (
            partition by
                k_student,
                k_course_section,
                begin_date

            order by
                effective_begin_date,
                effective_end_date_bound

            rows between unbounded preceding and current row
        ) as interval_group

    from interval_running_end
),

merged_periods as (
    /*
     * Grain:
     * One StudentSectionAssociation x continuous effective period.
     *
     * Overlapping or adjacent enrollment-derived periods are merged.
     * Actual gaps remain separate.
     */
    select
        k_student,
        k_school,
        k_course_section,

        tenant_code,
        school_year,

        begin_date,

        min(effective_begin_date) as effective_begin_date,
        max(effective_end_date_bound) as effective_end_date_bound

    from interval_groups

    group by
        k_student,
        k_school,
        k_course_section,
        tenant_code,
        school_year,
        begin_date,
        interval_group
),

formatted as (
    select
        {{ dbt_utils.generate_surrogate_key([
            'k_student',
            'k_school',
            'k_course_section',
            'begin_date',
            'effective_begin_date',
            'effective_end_date_bound'
        ]) }} as k_student_course_section_period,

        k_student,
        k_school,
        k_course_section,

        tenant_code,
        school_year,

        begin_date,
        effective_begin_date,

        case
            when effective_end_date_bound = date('9999-12-31')
            then null
            else effective_end_date_bound
        end as effective_end_date

    from merged_periods
)

select *
from formatted
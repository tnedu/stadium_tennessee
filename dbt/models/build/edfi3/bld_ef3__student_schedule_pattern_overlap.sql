{{
  config(
    materialized="table",
    schema="build"
  )
}}

with student_schedule_patterns as (

    /*
     * Grain:
     * One student-school enrollment x distinct non-exempt
     * daily schedule pattern.
     */
    select
        k_student_schedule_pattern,

        k_student,
        k_school,
        k_student_school_association,

        tenant_code,
        school_year,

        schedule_signature,

        calendar_dates,
        first_date,
        last_date,
        date_count,

        schedule_intervals

    from {{ ref('bld_ef3__student_schedule_pattern') }}

),

schedule_intervals as (

    /*
     * Grain:
     * One student schedule pattern x one meeting-time interval.
     */
    select
        patterns.k_student_schedule_pattern,

        patterns.k_student,
        patterns.k_school,
        patterns.k_student_school_association,

        patterns.tenant_code,
        patterns.school_year,

        patterns.schedule_signature,

        patterns.calendar_dates,
        patterns.first_date,
        patterns.last_date,
        patterns.date_count,

        {{ array_explode_value('schedule_interval') }}
            .k_student_course_section_schedule
            as k_student_course_section_schedule,

        {{ array_explode_value('schedule_interval') }}
            .k_course_section
            as k_course_section,

        {{ array_explode_value('schedule_interval') }}
            .begin_date
            as begin_date,

        {{ array_explode_value('schedule_interval') }}
            .k_class_period
            as k_class_period,

        {{ array_explode_value('schedule_interval') }}
            .k_class_period_meeting_time
            as k_class_period_meeting_time,

        {{ array_explode_value('schedule_interval') }}
            .start_time
            as start_time,

        {{ array_explode_value('schedule_interval') }}
            .end_time
            as end_time

    from student_schedule_patterns patterns

        {{ array_explode(
            'patterns.schedule_intervals',
            'schedule_interval'
        ) }}

),

overlap_pairs as (

    /*
     * Grain:
     * One conflicting StudentSectionAssociation pair per
     * distinct student schedule pattern.
     *
     * Compare assignment identity rather than k_course_section.
     * Two separate StudentSectionAssociations pointing to the same
     * course section can therefore still be identified as conflicting.
     *
     * DISTINCT collapses multiple class-period/meeting-time collisions
     * between the same assignment pair into one diagnostic pair.
     */
    select distinct
        a.k_student_schedule_pattern,

        a.k_student,
        a.k_school,
        a.k_student_school_association,

        a.tenant_code,
        a.school_year,

        a.schedule_signature,

        a.calendar_dates,
        a.first_date,
        a.last_date,
        a.date_count,

        a.k_student_course_section_schedule,
        a.k_course_section,
        a.begin_date,

        b.k_student_course_section_schedule
            as k_overlapping_student_course_section_schedule,

        b.k_course_section
            as k_overlapping_course_section,

        b.begin_date
            as overlapping_begin_date

    from schedule_intervals a

    join schedule_intervals b
        on b.k_student_schedule_pattern =
            a.k_student_schedule_pattern

        /*
         * Compare each StudentSectionAssociation pair once.
         */
        and b.k_student_course_section_schedule >
            a.k_student_course_section_schedule

        /*
         * Strict inequalities intentionally allow adjacent periods:
         *
         *   A 08:00-09:00
         *   B 09:00-10:00
         *
         * Those are not considered overlapping.
         */
        and a.start_time < b.end_time
        and b.start_time < a.end_time

),

formatted as (

    select
        {{ dbt_utils.generate_surrogate_key([
            'k_student_schedule_pattern',
            'k_student_course_section_schedule',
            'k_overlapping_student_course_section_schedule'
        ]) }} as k_student_schedule_pattern_overlap,

        k_student_schedule_pattern,

        k_student,
        k_school,
        k_student_school_association,

        tenant_code,
        school_year,

        schedule_signature,

        k_student_course_section_schedule,
        k_course_section,
        begin_date,

        k_overlapping_student_course_section_schedule,
        k_overlapping_course_section,
        overlapping_begin_date,

        calendar_dates,
        first_date,
        last_date,
        date_count

    from overlap_pairs

)

select *
from formatted
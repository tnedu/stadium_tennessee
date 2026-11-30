{{
  config(
    materialized="table",
    schema="build"
  )
}}

with student_course_section_schedules as (

    /*
     * Grain:
     * One student-school enrollment x StudentSectionAssociation.
     *
     * daily_schedule[] is already limited to the intersection of:
     *
     *   StudentSchoolAssociation dates
     *   StudentSectionAssociation dates
     *   configured course-section schedule dates
     */
    select
        k_student_course_section_schedule,
        k_student_school_association,

        k_student,
        k_school,
        k_course_section,

        tenant_code,
        school_year,

        begin_date,

        daily_schedule

    from {{ ref('fct_student_course_section_schedule') }}

    /*
     * Schedule-exempt sections contribute duration elsewhere, but they
     * do not participate in student schedule-overlap detection.
     */
    where not coalesce(is_schedule_exempt, false)
        and size(daily_schedule) > 0

),

student_course_section_days as (

    /*
     * Grain:
     * One student-school enrollment x StudentSectionAssociation
     * x configured schedule date.
     */
    select
        schedules.k_student_course_section_schedule,
        schedules.k_student_school_association,

        schedules.k_student,
        schedules.k_school,
        schedules.k_course_section,

        schedules.tenant_code,
        schedules.school_year,

        schedules.begin_date,

        {{ array_explode_value('schedule_day') }}.calendar_date::date
            as calendar_date,

        {{ array_explode_value('schedule_day') }}.class_periods
            as class_periods

    from student_course_section_schedules schedules

        {{ array_explode(
            'schedules.daily_schedule',
            'schedule_day'
        ) }}

),

student_course_section_class_periods as (

    /*
     * Grain:
     * One student-school enrollment x StudentSectionAssociation
     * x date x class period.
     */
    select
        schedules.k_student_course_section_schedule,
        schedules.k_student_school_association,

        schedules.k_student,
        schedules.k_school,
        schedules.k_course_section,

        schedules.tenant_code,
        schedules.school_year,

        schedules.begin_date,
        schedules.calendar_date,

        {{ array_explode_value('class_period') }}.k_class_period
            as k_class_period,

        {{ array_explode_value('class_period') }}.meeting_times
            as meeting_times

    from student_course_section_days schedules

        {{ array_explode(
            'schedules.class_periods',
            'class_period'
        ) }}

),

student_daily_schedule_interval_rows as (

    /*
     * Grain:
     * One student-school enrollment x StudentSectionAssociation
     * x date x class-period meeting time.
     *
     * Keep this intentionally narrow. These rows exist only to construct
     * a deterministic definition of the student's non-exempt schedule.
     */
    select
        schedules.k_student_school_association,

        schedules.k_student,
        schedules.k_school,

        schedules.tenant_code,
        schedules.school_year,

        schedules.calendar_date,

        schedules.k_student_course_section_schedule,
        schedules.k_course_section,
        schedules.begin_date,

        schedules.k_class_period,

        {{ array_explode_value('meeting_time') }}
            .k_class_period_meeting_time
            as k_class_period_meeting_time,

        {{ array_explode_value('meeting_time') }}.start_time
            as start_time,

        {{ array_explode_value('meeting_time') }}.end_time
            as end_time

    from student_course_section_class_periods schedules

        {{ array_explode(
            'schedules.meeting_times',
            'meeting_time'
        ) }}

),

student_daily_schedule_candidates as (

    /*
     * Keep only student enrollment/dates with at least two distinct
     * non-exempt StudentSectionAssociations.
     *
     * Count assignment identity rather than k_course_section. Two
     * separate assignments to the same section remain distinct and can
     * therefore be detected as conflicting.
     */
    select
        tenant_code,
        school_year,

        k_school,
        k_student_school_association,
        k_student,

        calendar_date

    from student_daily_schedule_interval_rows

    group by
        tenant_code,
        school_year,
        k_school,
        k_student_school_association,
        k_student,
        calendar_date

    having count(
        distinct k_student_course_section_schedule
    ) >= 2

),

student_daily_schedule_interval_values as (

    /*
     * Construct the minimal interval identity required for overlap
     * detection.
     *
     * StudentSectionAssociation identity is included so repeated
     * assignments to the same course section do not collapse together.
     */
    select
        intervals.tenant_code,
        intervals.school_year,

        intervals.k_school,
        intervals.k_student_school_association,
        intervals.k_student,

        intervals.calendar_date,

        intervals.k_student_course_section_schedule,
        intervals.k_course_section,
        intervals.begin_date,

        intervals.k_class_period,
        intervals.k_class_period_meeting_time,

        intervals.start_time,
        intervals.end_time,

        named_struct(
            'k_student_course_section_schedule',
                intervals.k_student_course_section_schedule,

            'k_course_section',
                intervals.k_course_section,

            'begin_date',
                intervals.begin_date,

            'k_class_period',
                intervals.k_class_period,

            'k_class_period_meeting_time',
                intervals.k_class_period_meeting_time,

            'start_time',
                intervals.start_time,

            'end_time',
                intervals.end_time
        ) as schedule_interval

    from student_daily_schedule_interval_rows intervals

    join student_daily_schedule_candidates candidates
        on candidates.k_student_school_association =
            intervals.k_student_school_association

        and candidates.calendar_date =
            intervals.calendar_date

),

student_daily_schedule_values as (

    /*
     * Grain:
     * One student-school enrollment x calendar date.
     *
     * The sorted interval array is the complete definition of the
     * non-exempt schedule that applies to the student on this date.
     */
    select
        tenant_code,
        school_year,

        k_school,
        k_student_school_association,
        k_student,

        calendar_date,

        {{ edu_edfi_source.json_array_agg(
            'schedule_interval',
            order_by='
                start_time,
                end_time,
                k_student_course_section_schedule,
                k_course_section,
                k_class_period,
                k_class_period_meeting_time
            '
        ) }} as schedule_intervals

    from student_daily_schedule_interval_values

    group by
        tenant_code,
        school_year,
        k_school,
        k_student_school_association,
        k_student,
        calendar_date

),

student_daily_schedule_signatures as (

    /*
     * The interval array is deterministically ordered, so identical
     * schedules produce identical serialized values and signatures.
     */
    select
        *,

        sha2(
            to_json(schedule_intervals),
            256
        ) as schedule_signature

    from student_daily_schedule_values

),

student_schedule_patterns as (

    /*
     * Grain:
     * One student-school enrollment x distinct non-exempt daily
     * schedule pattern.
     *
     * A student may use the same pattern on many calendar dates.
     * Overlap detection therefore only needs to evaluate this pattern
     * once.
     */
    select
        tenant_code,
        school_year,

        k_school,
        k_student_school_association,
        k_student,

        schedule_signature,

        any_value(schedule_intervals)
            as schedule_intervals,

        {{ edu_edfi_source.json_array_agg(
            'calendar_date',
            order_by='calendar_date'
        ) }} as calendar_dates,

        min(calendar_date) as first_date,
        max(calendar_date) as last_date,

        count(*) as date_count

    from student_daily_schedule_signatures

    group by
        tenant_code,
        school_year,
        k_school,
        k_student_school_association,
        k_student,
        schedule_signature

),

formatted as (

    select
        {{ dbt_utils.generate_surrogate_key([
            'k_student_school_association',
            'schedule_signature'
        ]) }} as k_student_schedule_pattern,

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

    from student_schedule_patterns

)

select *
from formatted
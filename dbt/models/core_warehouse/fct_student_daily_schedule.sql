{{
  config(
    materialized="table",
    schema="wh",
    enabled=false
  )
}}

with student_course_section_periods as (

    select
        k_student_course_section_period,
        k_student_school_association,

        k_student,
        k_school,
        k_course_section,

        tenant_code,
        school_year,

        begin_date,
        effective_begin_date,
        effective_end_date

    from {{ ref('bld_ef3__student_course_section_period') }}

),

course_section_daily_schedules as (

    select
        schedule.tenant_code,
        schedule.school_year,

        schedule.k_school,
        schedule.k_course_section,
        schedule.k_course,

        schedule.calendar_date,

        schedule.section_id,
        schedule.local_course_code,
        schedule.course_code,
        schedule.session_name,
        schedule.is_schedule_exempt,

        {{ schedule_object_select_fields(
            'course_section',
            'schedule'
        ) }}

        schedule.is_school_day,
        schedule.is_missing_calendar_date,

        schedule.first_start_time,
        schedule.class_periods,

        schedule.scheduled_minutes,
        schedule.scheduled_minutes_without_overlap,

        schedule.has_section_schedule_issue

    from {{ ref('fct_course_section_daily_schedule') }} schedule

    where schedule.has_students

),

student_daily_course_sections as (

    /*
     * Grain:
     * One student-school enrollment x StudentSectionAssociation
     * x calendar date x course section.
     *
     * Multiple StudentSectionAssociations for the same section remain
     * separate. Their identity is carried by
     * k_student_course_section_period.
     */
    select
        periods.k_student_course_section_period,
        periods.k_student_school_association,

        periods.k_student,
        periods.k_school,

        periods.tenant_code,
        periods.school_year,

        periods.begin_date,

        schedule.calendar_date,

        schedule.k_course_section,
        schedule.k_course,

        schedule.section_id,
        schedule.local_course_code,
        schedule.course_code,
        schedule.session_name,
        schedule.is_schedule_exempt,

        {{ schedule_object_select_fields(
            'course_section',
            'schedule'
        ) }}

        schedule.is_school_day,
        schedule.is_missing_calendar_date,

        schedule.first_start_time,
        schedule.class_periods,

        schedule.scheduled_minutes,
        schedule.scheduled_minutes_without_overlap,

        schedule.has_section_schedule_issue

    from student_course_section_periods periods

    join course_section_daily_schedules schedule
        on schedule.k_course_section =
            periods.k_course_section

        and schedule.calendar_date >=
            periods.effective_begin_date

        and (
            periods.effective_end_date is null
            or schedule.calendar_date <=
                periods.effective_end_date
        )

),

student_daily_course_section_values as (

    /*
     * Build one complete reporting object per applicable
     * StudentSectionAssociation/date.
     */
    select
        tenant_code,
        school_year,

        k_school,
        k_student_school_association,
        k_student,

        calendar_date,

        is_school_day,
        is_missing_calendar_date,

        first_start_time,
        course_code,
        section_id,

        scheduled_minutes,
        scheduled_minutes_without_overlap,

        has_section_schedule_issue,

        {% set section_fields = [
            [
                'k_student_course_section_period',
                'k_student_course_section_period'
            ],
            ['begin_date', 'begin_date'],
            ['k_course_section', 'k_course_section'],
            ['k_course', 'k_course'],
            ['section_id', 'section_id'],
            ['local_course_code', 'local_course_code'],
            ['course_code', 'course_code'],
            ['session_name', 'session_name'],
            ['is_schedule_exempt', 'is_schedule_exempt']
        ] %}

        {% set section_fields =
            section_fields
            + schedule_object_json_fields(
                'course_section',
                'student_daily_course_sections'
            )
        %}

        {% do section_fields.append(
            ['first_start_time', 'first_start_time']
        ) %}

        {% do section_fields.append(
            ['scheduled_minutes', 'scheduled_minutes']
        ) %}

        {% do section_fields.append(
            [
                'scheduled_minutes_without_overlap',
                'scheduled_minutes_without_overlap'
            ]
        ) %}

        {% do section_fields.append(
            ['class_periods', 'class_periods']
        ) %}

        {% do section_fields.append(
            [
                'has_section_schedule_issue',
                'has_section_schedule_issue'
            ]
        ) %}

        {{ edu_edfi_source.json_object_construct(
            section_fields
        ) }} as course_section

    from student_daily_course_sections

),

student_daily_schedule_rollup as (

    /*
     * Grain:
     * One student-school enrollment x calendar date.
     */
    select
        k_student,
        k_school,
        k_student_school_association,

        tenant_code,
        school_year,

        calendar_date,

        max(is_school_day) as is_school_day,

        max(
            case
                when is_missing_calendar_date then 1
                else 0
            end
        ) = 1 as is_missing_calendar_date,

        {{ edu_edfi_source.json_array_agg(
            'course_section',
            order_by='first_start_time, course_code, section_id'
        ) }} as course_sections,

        count(*) as course_section_count,

        sum(
            scheduled_minutes
        ) as total_scheduled_minutes,

        /*
         * Overlap has been removed within each individual section,
         * but not between different sections assigned to the student.
         */
        sum(
            scheduled_minutes_without_overlap
        ) as total_scheduled_minutes_without_section_overlap,

        max(
            case
                when has_section_schedule_issue then 1
                else 0
            end
        ) = 1 as has_section_schedule_issue

    from student_daily_course_section_values

    group by
        tenant_code,
        school_year,
        k_school,
        k_student_school_association,
        k_student,
        calendar_date

),

student_course_section_overlaps as (

    /*
     * Grain:
     * One conflicting StudentSectionAssociation pair per
     * student-school enrollment and calendar date.
     *
     * Pair canonicalization and schedule-exempt filtering have already
     * occurred in the overlap BLD pipeline.
     */
    select
        tenant_code,
        school_year,

        k_school,
        k_student_school_association,
        k_student,

        calendar_date,

        k_student_course_section_period,
        k_course_section,
        course_code,
        section_id,

        k_overlapping_student_course_section_period,
        k_overlapping_course_section,
        overlapping_course_code,
        overlapping_section_id

    from {{ ref('bld_ef3__student_course_section_overlap') }}

),

student_course_section_overlap_values as (

    select
        tenant_code,
        school_year,

        k_school,
        k_student_school_association,
        k_student,

        calendar_date,

        k_student_course_section_period,
        k_overlapping_student_course_section_period,

        {{ edu_edfi_source.json_object_construct([
            [
                'k_student_course_section_period',
                'k_student_course_section_period'
            ],
            ['k_course_section', 'k_course_section'],
            ['course_code', 'course_code'],
            ['section_id', 'section_id'],
            [
                'overlaps_with',
                edu_edfi_source.json_object_construct([
                    [
                        'k_student_course_section_period',
                        'k_overlapping_student_course_section_period'
                    ],
                    [
                        'k_course_section',
                        'k_overlapping_course_section'
                    ],
                    [
                        'course_code',
                        'overlapping_course_code'
                    ],
                    [
                        'section_id',
                        'overlapping_section_id'
                    ]
                ])
            ]
        ]) }} as overlapping_course_section

    from student_course_section_overlaps

),

student_course_section_overlap_rollup as (

    /*
     * Grain:
     * One student-school enrollment x calendar date.
     */
    select
        tenant_code,
        school_year,

        k_school,
        k_student_school_association,
        k_student,

        calendar_date,

        {{ edu_edfi_source.json_array_agg(
            'overlapping_course_section',
            order_by='
                k_student_course_section_period,
                k_overlapping_student_course_section_period
            '
        ) }} as overlapping_course_sections

    from student_course_section_overlap_values

    group by
        tenant_code,
        school_year,
        k_school,
        k_student_school_association,
        k_student,
        calendar_date

),

formatted as (

    select
        schedules.k_student,
        schedules.k_school,
        schedules.k_student_school_association,

        schedules.tenant_code,
        schedules.school_year,

        schedules.calendar_date,

        schedules.is_school_day,
        schedules.is_missing_calendar_date,

        schedules.course_sections,
        schedules.course_section_count,

        schedules.total_scheduled_minutes,
        schedules.total_scheduled_minutes_without_section_overlap,

        schedules.has_section_schedule_issue,

        overlaps.k_student_school_association is not null
            as has_course_section_overlap,

        overlaps.overlapping_course_sections

    from student_daily_schedule_rollup schedules

    left join student_course_section_overlap_rollup overlaps
        on overlaps.k_student_school_association =
            schedules.k_student_school_association

        and overlaps.k_student =
            schedules.k_student

        and overlaps.calendar_date =
            schedules.calendar_date

)

select *
from formatted
-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="table",
    schema="build"
  )
}}

with student_section_dates as (
    /*
     * Grain: One student x school x course section x date.
     *
     * The upstream build already applies optional enrollment
     * bounds and preserves StudentSectionAssociation identity.
     *
     * For this diagnostic, duplicate associations for the same
     * section are collapsed because we compare different sections.
     */
    select distinct
        k_student,
        k_school,
        k_course_section,
        calendar_date

    from {{ ref('bld_ef3__student_course_section_daily_schedule') }}

    where not is_schedule_exempt
),

candidate_student_dates as (
    /*
     * Only student-days with multiple distinct non-exempt
     * course sections can contain cross-section overlaps.
     */
    select
        k_student,
        k_school,
        calendar_date

    from student_section_dates

    group by
        k_student,
        k_school,
        calendar_date

    having count(*) > 1
),

course_section_intervals as (
    select
        k_course_section,
        calendar_date,
        military_start_time,
        military_end_time

    from {{ ref('bld_ef3__course_section_daily_schedule_interval') }}

    where military_start_time is not null
        and military_end_time is not null
        and military_end_time > military_start_time
),

student_intervals as (
    /*
     * Grain:
     * One student x school x date x course section
     * x distinct meeting-time interval.
     *
     * Only candidate student-days participate.
     */
    select distinct
        dates.k_student,
        dates.k_school,
        dates.calendar_date,
        dates.k_course_section,

        intervals.military_start_time,
        intervals.military_end_time

    from student_section_dates dates

    join candidate_student_dates candidates
        on candidates.k_student = dates.k_student
        and candidates.k_school = dates.k_school
        and candidates.calendar_date = dates.calendar_date

    join course_section_intervals intervals
        on intervals.k_course_section = dates.k_course_section
        and intervals.calendar_date = dates.calendar_date
),

overlap_intervals as (
    /*
     * Grain:
     * One student x school x date x pair of overlapping
     * course-section meeting-time intervals.
     *
     * Compare different course sections only.
     * Canonical key ordering prevents A/B duplication.
     *
     * Strict inequalities exclude adjacent intervals.
     */
    select
        a.k_student,
        a.k_school,
        a.calendar_date,

        a.k_course_section as k_course_section_a,
        a.military_start_time as start_time_a,
        a.military_end_time as end_time_a,

        b.k_course_section as k_course_section_b,
        b.military_start_time as start_time_b,
        b.military_end_time as end_time_b,

        greatest(
            a.military_start_time,
            b.military_start_time
        ) as overlap_start_time,

        least(
            a.military_end_time,
            b.military_end_time
        ) as overlap_end_time

    from student_intervals a

    join student_intervals b
        on b.k_student = a.k_student
        and b.k_school = a.k_school
        and b.calendar_date = a.calendar_date

        and a.k_course_section < b.k_course_section

        and a.military_start_time < b.military_end_time
        and b.military_start_time < a.military_end_time
),

formatted as (
    /*
     * Grain:
     * One student x school x date x pair of course sections
     * x specific overlapping meeting-time interval pair.
     *
     * Preserve the original meeting times and their intersection.
     * Identical conflict evidence is reported once.
     *
     * Pairwise overlap minutes are diagnostic and should not
     * be summed to calculate unique occupied student-day time.
     */
    select distinct
        k_student,
        k_school,
        calendar_date,

        k_course_section_a,
        start_time_a,
        end_time_a,

        k_course_section_b,
        start_time_b,
        end_time_b,

        overlap_start_time,
        overlap_end_time,

        timediff(
            minute,
            concat('2020-01-01 ', overlap_start_time)::timestamp,
            concat('2020-01-01 ', overlap_end_time)::timestamp
        ) as overlap_minutes

    from overlap_intervals
)

select *
from formatted
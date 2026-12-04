-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="view",
    schema="wh"
  )
}}

with course_sections as (
    select
        k_course_section,
        k_school,
        tenant_code,
        school_year,
        section_id,
        local_course_code,
        course_code,
        session_name
    from {{ ref('dim_course_section') }}
),

section_class_periods as (
    select
        k_course_section,
        k_class_period
    from {{ ref('brg_course_section_class_period') }}
),

meeting_time_overlaps as (
    select *
    from {{ ref('fct_class_period_meeting_time_overlap') }}
),

formatted as (
    /*
     * Grain:
     * One course section x class period x pair of
     * overlapping meeting times.
     *
     * Each conflict is reported once per section.
     * The underlying meeting-time overlap is calculated
     * independently of course-section relationships.
     */
    select
        sections.k_school,
        sections.k_course_section,

        sections.tenant_code,
        sections.school_year,
        sections.section_id,
        sections.local_course_code,
        sections.course_code,
        sections.session_name,

        overlaps.k_class_period,
        overlaps.class_period_name,

        overlaps.k_meeting_time_a,
        overlaps.start_time_a,
        overlaps.end_time_a,

        overlaps.k_meeting_time_b,
        overlaps.start_time_b,
        overlaps.end_time_b

    from section_class_periods relationships

    join course_sections sections
        on sections.k_course_section =
            relationships.k_course_section

    join meeting_time_overlaps overlaps
        on overlaps.k_class_period =
            relationships.k_class_period
)

select *
from formatted
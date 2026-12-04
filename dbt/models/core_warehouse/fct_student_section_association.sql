-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    materialized="table",
    schema="wh",
    post_hook=[
        "alter table {{ this }} alter column k_student set not null",
        "alter table {{ this }} alter column k_course_section set not null",
        "alter table {{ this }} alter column begin_date set not null",
        "alter table {{ this }} add primary key (k_student, k_course_section, begin_date)",
        "alter table {{ this }} add constraint fk_{{ this.name }}_student foreign key (k_student) references {{ ref('dim_student') }}",
        "alter table {{ this }} add constraint fk_{{ this.name }}_course_section foreign key (k_course_section) references {{ ref('dim_course_section') }}",
    ]
  )
}}

{{ edu_wh.cds_depends_on('edu:student_section_association:custom_data_sources') }}
{% set custom_data_sources = var('edu:student_section_association:custom_data_sources', []) %}

with stg_stu_section as (
    select * from {{ ref('stg_ef3__student_section_associations') }}
),
dim_student as (
    select * from {{ ref('dim_student') }}
),
dim_course_section as (
    select * from {{ ref('dim_course_section') }}
),
schedule_summary as (
    select * from {{ ref('bld_ef3__student_section_schedule_summary') }}
),
formatted as (
    select 
        dim_student.k_student,
        dim_student.k_student_xyear,
        dim_course_section.k_school,
        dim_course_section.k_course_section,
        stg_stu_section.tenant_code,
        stg_stu_section.school_year,
        stg_stu_section.begin_date,
        stg_stu_section.end_date,
        stg_stu_section.is_homeroom,
        -- create indicator for active enrollment
        iff(
            -- is highest school year observed by tenant
            stg_stu_section.school_year = max(stg_stu_section.school_year) 
                over(partition by stg_stu_section.tenant_code)
            -- not yet exited
            and (stg_stu_section.end_date is null
                or stg_stu_section.end_date >= current_date())
            -- enrollment has begun
            and stg_stu_section.begin_date <= current_date(),
            true, false
        ) as is_active_enrollment,
        stg_stu_section.teacher_student_data_link_exclusion,
        stg_stu_section.attempt_status,
        stg_stu_section.repeat_identifier,

        -- effective student-section scheduling periods
        -- might be disabled depending on config
        {% if var(
            'edu:schedule:bound_student_schedule_dates_by_school_enrollment',
            false
        ) %}
        coalesce(
            schedule_summary.effective_period_count,
            0
        ) as effective_period_count,
        {% endif %}

        schedule_summary.first_effective_date,
        schedule_summary.last_effective_date,

        -- applicable course-section scheduling metrics
        schedule_summary.first_schedule_date,
        schedule_summary.last_schedule_date,
        schedule_summary.date_count,

        schedule_summary.total_scheduled_minutes,
        schedule_summary.total_scheduled_minutes_without_overlap,

        schedule_summary.avg_scheduled_minutes_per_day,
        schedule_summary.avg_scheduled_minutes_without_overlap_per_day,

        -- scheduling diagnostics on applicable dates
        coalesce(
            schedule_summary.has_overlapping_meeting_times,
            false
        ) as has_overlapping_meeting_times,

        coalesce(
            schedule_summary.has_class_period_duplicate_dates,
            false
        ) as has_class_period_duplicate_dates,

        coalesce(
            schedule_summary.has_class_period_overlap,
            false
        ) as has_class_period_overlap

        {# add any extension columns configured from stg_ef3__student_section_associations #}
        {{ edu_edfi_source.extract_extension(model_name='stg_ef3__student_section_associations', flatten=False) }}

        -- custom data sources columns
        {{ edu_wh.add_cds_columns(custom_data_sources=custom_data_sources) }}
    from stg_stu_section
    join dim_student 
        on stg_stu_section.k_student = dim_student.k_student
    join dim_course_section
        on stg_stu_section.k_course_section = dim_course_section.k_course_section
    left join schedule_summary
        on schedule_summary.k_student =
            stg_stu_section.k_student

        and schedule_summary.k_course_section =
            stg_stu_section.k_course_section

        and schedule_summary.begin_date =
            stg_stu_section.begin_date
        
    -- custom data sources
    {{ edu_wh.add_cds_joins_v1(custom_data_sources=custom_data_sources, driving_alias='stg_stu_section', join_cols=['k_student', 'k_course_section', 'begin_date']) }}
    {{ edu_wh.add_cds_joins_v2(custom_data_sources=custom_data_sources) }}
)
select * from formatted
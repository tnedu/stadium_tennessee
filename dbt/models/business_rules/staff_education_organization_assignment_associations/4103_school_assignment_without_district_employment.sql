{{
  config(
    materialized="table",
    schema="stg_data_errors"
  )
}}
{% set error_code = 4103 %}

with brule as (
    select tdoe_error_code,
        cast(error_school_year_start as int) as error_school_year_start,
        cast(ifnull(error_school_year_end, 9999) as int) as error_school_year_end,
        tdoe_severity
    from {{ source('stadium_tennessee', 'business_rules_year_ranges') }} br
    where br.tdoe_error_code = {{ error_code }}
        and rule_model = '{{ this.identifier }}'
),
schools as (
    select sch.k_school, sch.k_lea, sch.lea_id
    from {{ ref('stg_ef3__schools') }} sch
),
stg_school_assignments as (
    select seoaa.k_staff, seoaa.k_lea, seoaa.k_school, cast(seoaa.school_year as int) as school_year, seoaa.ed_org_id, seoaa.staff_unique_id, seoaa.begin_date, seoaa.staff_classification,
        sch.k_lea as district_k_lea, sch.lea_id as district_id,
        brule.tdoe_error_code, brule.tdoe_severity
    from {{ ref('stg_ef3__staff_education_organization_assignment_associations') }} seoaa
    join schools sch
        on sch.k_school = seoaa.k_school
    join brule
        on cast(seoaa.school_year as int) between brule.error_school_year_start and brule.error_school_year_end
    where seoaa.k_school is not null
),
errors as (
    select sa.k_staff, sa.k_lea, sa.k_school, sa.school_year, sa.ed_org_id, sa.staff_unique_id, sa.begin_date, sa.staff_classification,
        sa.tdoe_error_code as error_code,
        concat('Staff ', sa.staff_unique_id, ' has an assignment (classification ', coalesce(sa.staff_classification, '[no value]'), ') at School ', cast(sa.ed_org_id as string), ' beginning ', coalesce(cast(sa.begin_date as string), '[no value]'), ' but no employment association with District ', cast(sa.district_id as string), '. ',
            'School level assignment requires an employment association with the district that governs the school.') as error,
        {{ severity_to_severity_code_case_clause('sa.tdoe_severity') }},
        sa.tdoe_severity
    from stg_school_assignments sa
    where not exists (
        select 1
        from {{ ref('stg_ef3__staff_education_organization_employment_associations') }} seoea
        where seoea.k_staff = sa.k_staff
            and seoea.k_lea = sa.district_k_lea
            and cast(seoea.school_year as int) = sa.school_year
    )
)
select *
from errors
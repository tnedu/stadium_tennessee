{{
  config(
    materialized="table",
    schema="stg_data_errors"
  )
}}
{% set error_code = 4102 %}

with brule as (
    select tdoe_error_code,
        cast(error_school_year_start as int) as error_school_year_start,
        cast(ifnull(error_school_year_end, 9999) as int) as error_school_year_end,
        tdoe_severity
    from {{ source('stadium_tennessee', 'business_rules_year_ranges') }} br
    where br.tdoe_error_code = {{ error_code }}
        and rule_model = '{{ this.identifier }}'
),
stg_district_assignments as (
    select seoaa.k_staff, seoaa.k_lea, seoaa.k_school, cast(seoaa.school_year as int) as school_year, seoaa.ed_org_id, seoaa.staff_unique_id, seoaa.begin_date, seoaa.staff_classification,
        brule.tdoe_error_code, brule.tdoe_severity
    from {{ ref('stg_ef3__staff_education_organization_assignment_associations') }} seoaa
    join brule
        on cast(seoaa.school_year as int) between brule.error_school_year_start and brule.error_school_year_end
    where seoaa.k_lea is not null
        and seoaa.k_school is null
),
errors as (
    select da.k_staff, da.k_lea, da.k_school, da.school_year, da.ed_org_id, da.staff_unique_id, da.begin_date, da.staff_classification,
        da.tdoe_error_code as error_code,
        concat('Staff ', da.staff_unique_id, ' has an assignment (classification ', coalesce(da.staff_classification, '[no value]'), ') at District ', cast(da.ed_org_id as string), ' beginning ', coalesce(cast(da.begin_date as string), '[no value]'), ' but no employment association with that district. ',
            'District level assignment requires a district level employment association for the same district.') as error,
        {{ severity_to_severity_code_case_clause('da.tdoe_severity') }},
        da.tdoe_severity
    from stg_district_assignments da
    where not exists (
        select 1
        from {{ ref('stg_ef3__staff_education_organization_employment_associations') }} seoea
        where seoea.k_staff = da.k_staff
            and seoea.k_school is null
            and seoea.ed_org_id = da.ed_org_id
            and cast(seoea.school_year as int) = da.school_year
    )
)
select *
from errors

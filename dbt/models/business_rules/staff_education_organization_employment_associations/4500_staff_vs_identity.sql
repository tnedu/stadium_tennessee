{{
  config(
    materialized="table",
    schema="stg_data_errors"
  )
}}
{% set error_code = 4500 %}

with brule as (
    select tdoe_error_code,
        cast(error_school_year_start as int) as error_school_year_start,
        cast(ifnull(error_school_year_end, 9999) as int) as error_school_year_end,
        tdoe_severity
    from {{ source('stadium_tennessee', 'business_rules_year_ranges') }} br
    where br.tdoe_error_code = {{ error_code }}
        and rule_model = '{{ this.identifier }}'
),
staff_ed_orgs as (
    select seoea.k_staff, seoea.staff_unique_id, seoea.api_year, case when seoea.k_school is not null then {{ get_district_from_school_id('seoea.ed_org_id') }} else seoea.ed_org_id end as ed_org_id
    from {{ ref('stg_ef3__staff_education_organization_employment_associations') }} seoea
    union
    select seoaa.k_staff, seoaa.staff_unique_id, seoaa.api_year, case when seoaa.k_school is not null then {{ get_district_from_school_id('seoaa.ed_org_id') }} else seoaa.ed_org_id end as ed_org_id
    from {{ ref('stg_ef3__staff_education_organization_assignment_associations') }} seoaa
    union
    select seoca.k_staff, seoca.staff_unique_id, seoca.api_year, case when seoca.k_school is not null then {{ get_district_from_school_id('seoca.ed_org_id') }} else seoca.ed_org_id end as ed_org_id
    from {{ ref('stg_ef3__staff_education_organization_contact_associations') }} seoca
    union
    select ssa.k_staff, ssa.staff_unique_id, ssa.api_year, {{ get_district_from_school_id('ssa.school_id') }} as ed_org_id
    from {{ ref('stg_ef3__staff_school_associations') }} ssa
    union
    select ssec.k_staff, ssec.staff_unique_id, ssec.api_year, {{ get_district_from_school_id('ssec.school_id') }} as ed_org_id
    from {{ ref('stg_ef3__staff_section_associations') }} ssec
),
staff_districts as (
    select seo.k_staff, seo.staff_unique_id, seo.api_year, cast(seo.api_year as int) as school_year, seo.ed_org_id,
        brule.tdoe_error_code, brule.tdoe_severity
    from staff_ed_orgs seo
    join brule
        on cast(seo.api_year as int) between brule.error_school_year_start and brule.error_school_year_end
),
identities as (
    select i.UniqueId as staff_unique_id, i.FirstName as first_name, i.MiddleName as middle_name, i.LastName as last_name
    from {{ source('identity', 'identities') }} i
    where i.Role = 1 /* 1 = staff */
),
errors as (
    select sd.k_staff, sd.staff_unique_id, sd.school_year, sd.ed_org_id,
        sd.tdoe_error_code as error_code,
        concat('Staff ', sd.staff_unique_id, ' demographic data submitted by District ', coalesce(cast(sd.ed_org_id as string), '[no value]'), ' does not match Identity. ',
            'Ed-Fi: { First: ', coalesce(s.first_name, '[no value]'), ', Middle: ', coalesce(s.middle_name, '[no value]'), ', Last: ', coalesce(s.last_name, '[no value]'), ' }, ',
            'Identity: { First: ', coalesce(i.first_name, '[no value]'), ', Middle: ', coalesce(i.middle_name, '[no value]'), ', Last: ', coalesce(i.last_name, '[no value]'), ' }') as error,
        {{ severity_to_severity_code_case_clause('sd.tdoe_severity') }},
        sd.tdoe_severity
    from staff_districts sd
    join {{ ref('edu_edfi_source', 'stg_ef3__staffs') }} s
        on s.k_staff = sd.k_staff
        and s.api_year = sd.api_year
    join identities i
        on i.staff_unique_id = sd.staff_unique_id
    where upper(trim(coalesce(s.first_name, ''))) <> upper(trim(coalesce(i.first_name, '')))
        or upper(trim(coalesce(s.middle_name, ''))) <> upper(trim(coalesce(i.middle_name, '')))
        or upper(trim(coalesce(s.last_name, ''))) <> upper(trim(coalesce(i.last_name, '')))
)
select *
from errors
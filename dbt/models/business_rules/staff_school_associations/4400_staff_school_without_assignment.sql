{{
  config(
    materialized="table",
    schema="stg_data_errors"
  )
}}
{% set error_code = 4400 %}

with brule as (
    select tdoe_error_code,
        cast(error_school_year_start as int) as error_school_year_start,
        cast(ifnull(error_school_year_end, 9999) as int) as error_school_year_end,
        tdoe_severity
    from {{ source('stadium_tennessee', 'business_rules_year_ranges') }} br
    where br.tdoe_error_code = {{ error_code }}
        and rule_model = '{{ this.identifier }}'
),
stg_staff_school_assoc as (
    select distinct ssa.k_staff, ssa.k_school, cast(ssa.school_year as int) as school_year, ssa.school_id, ssa.staff_unique_id,
        brule.tdoe_error_code, brule.tdoe_severity
    from {{ ref('stg_ef3__staff_school_associations') }} ssa
    join brule
        on cast(ssa.school_year as int) between brule.error_school_year_start and brule.error_school_year_end
),
errors as (
    select ssa.k_staff, ssa.k_school, ssa.school_year, ssa.school_id as ed_org_id, ssa.staff_unique_id,
        ssa.tdoe_error_code as error_code,
        concat('Staff ', ssa.staff_unique_id, ' has a Staff School Association at School ', cast(ssa.school_id as string), ' but no Staff Education Organization Assignment Association for the same school. ',
            'Staff School Association requires at least one Staff Education Organization Assignment Association for the same school.') as error,
        {{ severity_to_severity_code_case_clause('ssa.tdoe_severity') }},
        ssa.tdoe_severity
    from stg_staff_school_assoc ssa
    where not exists (
        select 1
        from {{ ref('stg_ef3__staff_education_organization_assignment_associations') }} seoaa
        where seoaa.k_staff = ssa.k_staff
            and seoaa.k_school = ssa.k_school
            and cast(seoaa.school_year as int) = ssa.school_year
    )
)
select *
from errors

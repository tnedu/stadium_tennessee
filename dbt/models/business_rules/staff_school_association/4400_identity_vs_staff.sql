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
stg_staff_school_associations as (
    select ssa.k_staff, ssa.k_school, ssa.school_id, ssa.staff_unique_id, ssa.school_year, ssa.api_year,
        brule.tdoe_error_code, brule.tdoe_severity
    from {{ ref('stg_ef3__staff_school_associations') }} ssa
    join brule
        on cast(ssa.school_year as int) between brule.error_school_year_start and brule.error_school_year_end
    qualify row_number() over (partition by ssa.k_staff, ssa.k_school, ssa.school_year order by ssa.program_assignment) = 1
),
identities as (
    select i.UniqueId as staff_unique_id, i.FirstName as first_name, i.MiddleName as middle_name, i.LastName as last_name
    from {{ source('identity', 'identities') }} i
    where i.Role = 1 /* 1 = staff */
),
errors as (
    select ssa.k_staff, ssa.k_school, ssa.school_id, ssa.staff_unique_id, ssa.school_year,
        ssa.tdoe_error_code as error_code,
        concat('Staff ', ssa.staff_unique_id, ' demographic data submitted for School ', coalesce(cast(ssa.school_id as string), '[no value]'), ' does not match Identity. ',
            'Ed-Fi: { First: ', coalesce(s.first_name, '[no value]'), ', Middle: ', coalesce(s.middle_name, '[no value]'), ', Last: ', coalesce(s.last_name, '[no value]'), ' }, ',
            'Identity: { First: ', coalesce(i.first_name, '[no value]'), ', Middle: ', coalesce(i.middle_name, '[no value]'), ', Last: ', coalesce(i.last_name, '[no value]'), ' }') as error,
        {{ severity_to_severity_code_case_clause('ssa.tdoe_severity') }},
        ssa.tdoe_severity
    from stg_staff_school_associations ssa
    join {{ ref('edu_edfi_source', 'stg_ef3__staffs') }} s
        on s.k_staff = ssa.k_staff
        and s.api_year = ssa.api_year
    join identities i
        on i.staff_unique_id = ssa.staff_unique_id
    where upper(trim(coalesce(s.first_name, ''))) <> upper(trim(coalesce(i.first_name, '')))
        or upper(trim(coalesce(s.middle_name, ''))) <> upper(trim(coalesce(i.middle_name, '')))
        or upper(trim(coalesce(s.last_name, ''))) <> upper(trim(coalesce(i.last_name, '')))
)
select *
from errors

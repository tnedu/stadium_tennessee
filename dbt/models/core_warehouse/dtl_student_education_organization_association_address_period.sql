{{
  config(
    materialized="table",
    schema="wh",
    post_hook=[
        "alter table {{ this }} alter column k_student_education_organization_association_address_period set not null",
        "alter table {{ this }} add primary key (k_student_education_organization_association_address_period)",
        "alter table {{ this }} alter column k_student_education_organization_association_address set not null",
        "alter table {{ this }} add constraint fk_{{ this.name }}_address foreign key (k_student_education_organization_association_address) 
            references {{ ref('fct_student_education_organization_association_address') }}"
    ]
  )
}}

{{ edu_wh.cds_depends_on('tdoe:stu_ed_org_address_period:custom_data_sources') }}
{% set custom_data_sources = var('tdoe:stu_ed_org_address_period:custom_data_sources', []) %}

with student_education_organization_assoc as (
    select *
    from {{ ref('stg_ef3__student_education_organization_associations') }} 
),
addresses as (
    select *
    from {{ ref('stg_ef3__stu_ed_org__addresses') }}
),
formatted as (
    select 
        {{ dbt_utils.generate_surrogate_key(
            [
                'seoa.tenant_code',
                'seoa.api_year',
                'seoa.ed_org_id',
                'seoa.student_unique_id',
                'addr.address_type',
                'addr.state_code',
                'addr.city',
                'addr.postal_code',
                'addr.street_address',
                'addr.address_begin_date'
            ]
        )}} as k_student_education_organization_association_address_period,
        {{ dbt_utils.generate_surrogate_key(
            [
                'seoa.tenant_code',
                'seoa.api_year',
                'seoa.ed_org_id',
                'seoa.student_unique_id',
                'addr.address_type',
                'addr.state_code',
                'addr.city',
                'addr.postal_code',
                'addr.street_address'
            ]
        )}} as k_student_education_organization_association_address,
        addr.tenant_code,
        addr.api_year as school_year,
        addr.address_begin_date,
        addr.address_end_date,
        (
            (addr.address_begin_date IS NULL OR addr.address_begin_date <= CURRENT_DATE())
            AND (addr.address_end_date IS NULL OR addr.address_end_date >= CURRENT_DATE())
        ) AS is_period_current
    from student_education_organization_assoc seoa
    left join addresses addr
        on addr.k_student = seoa.k_student
        and addr.k_lea <=> seoa.k_lea
        and addr.k_school <=> seoa.k_school
)
select * from formatted
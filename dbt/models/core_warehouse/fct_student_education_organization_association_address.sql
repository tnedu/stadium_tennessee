{{
  config(
    materialized="table",
    schema="wh",
    post_hook=[
        "alter table {{ this }} alter column k_student_education_organization_association set not null",
        "alter table {{ this }} alter column k_student_education_organization_association_address set not null",
        "alter table {{ this }} alter column k_student set not null",
        "alter table {{ this }} add primary key (k_student_education_organization_association_address)",
        "alter table {{ this }} add constraint fk_{{ this.name }}_student foreign key (k_student) references {{ ref('edu_wh', 'dim_student') }}",
        "alter table {{ this }} add constraint fk_{{ this.name }}_lea foreign key (k_lea) references {{ ref('edu_wh', 'dim_school') }}",
        "alter table {{ this }} add constraint fk_{{ this.name }}_school foreign key (k_school) references {{ ref('edu_wh', 'dim_school') }}"
    ]
  )
}}

{{ edu_wh.cds_depends_on('tdoe:stu_ed_org_address:custom_data_sources') }}
{% set custom_data_sources = var('tdoe:stu_ed_org_address:custom_data_sources', []) %}

/*sae student standard day for prior years*/
with student_education_organization_assoc as (
    select *
    from {{ ref('stg_ef3__student_education_organization_associations') }} 
),
addresses as (
    select *
    from {{ ref('stg_ef3__stu_ed_org__addresses') }}
),
formatted as (
    select distinct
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
        {{ dbt_utils.generate_surrogate_key(
            [
                'seoa.tenant_code',
                'seoa.school_year',
                'seoa.ed_org_id',
                'seoa.student_unique_id'
            ]
        )}} as k_student_education_organization_association,
        seoa.k_student,
        seoa.k_student_xyear,
        seoa.k_lea,
        seoa.k_school,
        seoa.tenant_code,
        seoa.school_year,
        seoa.ed_org_id,
        seoa.ed_org_type,
        addr.address_type,
        addr.street_address,
        addr.apartment_room_suite_number,
        addr.city,
        addr.state_code,
        addr.postal_code,
        addr.name_of_county,
        addr.building_site_number,
        addr.locale,
        addr.congressional_district,
        addr.county_fips_code,
        addr.do_not_publish,
        addr.latitude,
        addr.longitude,
        addr.full_address
    from student_education_organization_assoc seoa
    join addresses addr
        on addr.k_student = seoa.k_student
        and coalesce(addr.k_lea, 'null_lea') = coalesce(seoa.k_lea, 'null_lea')
        and coalesce(addr.k_school, 'null_school') = coalesce(seoa.k_school, 'null_school')
),
address_period_rows as (
    select distinct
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
        addr.address_begin_date,
        addr.address_end_date
    from student_education_organization_assoc seoa
    join addresses addr
        on addr.k_student = seoa.k_student
        and addr.k_lea <=> seoa.k_lea
        and addr.k_school <=> seoa.k_school
),
address_periods as (
    select
        k_student_education_organization_association_address,
        case
            when count_if(address_begin_date is not null) = 0 then null
            else sort_array(
                collect_list(
                    case
                        when address_begin_date is not null then
                            named_struct(
                                'begin_date', address_begin_date,
                                'end_date', address_end_date
                            )
                    end
                )
            )
        end as address_periods,
        max(
            case
                when (address_begin_date is null or address_begin_date <= current_date())
                 and (address_end_date is null or address_end_date >= current_date())
                then 1
                else 0
            end
        ) = 1 as is_current_address
    from address_period_rows
    group by k_student_education_organization_association_address
),
addresses_with_periods as (
    select
        f.*,
        p.address_periods,
        coalesce(p.is_current_address, false) as is_current_address
    from formatted f
    left join address_periods p
        on f.k_student_education_organization_association_address =
           p.k_student_education_organization_association_address
),
final as (
    select
        *,
        sum(case when is_current_address then 1 else 0 end)
            over (
                partition by
                    k_student_education_organization_association,
                    address_type
            ) as current_address_type_count
    from addresses_with_periods
)
select * from final
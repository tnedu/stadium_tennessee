{{
  config(
    materialized="table",
    schema="wh",
    post_hook=[
        "alter table {{ this }} alter column district_number set not null",
        "alter table {{ this }} alter column school_year_start set not null",
        "alter table {{ this }} alter column email_domain set not null",
        "alter table {{ this }} add primary key (district_number, school_year_start, email_domain)",
    ]
  )
}}

with source_whitelist as (
    select DistrictNumber as district_number,
           BeginSchoolYear as school_year_start,
           EndSchoolYear as school_year_end,
           lower(regexp_replace(trim(EmailDomain), '^@', '')) as email_domain,
           case upper(trim(Active))
               when 'A' then 'Active'
               when 'I' then 'Inactive'
           end as active_status,
           CreatedDateUTC as created_date_utc,
           ModifiedDateUTC as modified_date_utc
    from {{ source('identity', 'whitelisteddomains') }}
),
/*
  Removing duplicates based on district_number, school_year_start, and email_domain.  
  If there are duplicates, Recent ones based on modified_date_utc and created_date_utc.
  Remove nulls from email_domain to avoid duplicates with nulls.
*/
whitelist as (
    select *
    from source_whitelist
    where coalesce(email_domain, '') != ''
    qualify row_number() over (
        partition by district_number, school_year_start, email_domain
        order by modified_date_utc desc nulls last,
                 created_date_utc desc nulls last) = 1
)
select
      {{ dbt_utils.generate_surrogate_key(
          ['district_number',
          'school_year_start',
          'email_domain']
        ) }} as k_whitelisted_domain,
      district_number,
      school_year_start,
      school_year_end,
      email_domain,
      active_status,
      created_date_utc 
from whitelist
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

with whitelist as (
    select DistrictNumber as district_number,
           school_year_start,
           school_year_end,
           lower(trim(regexp_replace(EmailDomain, '^@', ''))) as email_domain,
           Active,
           CreatedDateUTC
    from {{ source('identity', 'whitelisteddomains') }}
)
select * from whitelist
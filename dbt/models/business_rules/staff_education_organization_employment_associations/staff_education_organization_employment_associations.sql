{{
  config(
    materialized="table",
    schema="data_errors"
  )
}}

select *
from {{ ref('staff_education_organization_employment_associations_errors_unioned') }}
where tdoe_severity != 'potential'
{{
  config(
    materialized="table",
    schema="data_errors"
  )
}}

select *
from {{ ref('4100_full_time_equivalency_values') }}
union
select *
from {{ ref('4101_order_of_assignment_values') }}
union
select *
from {{ ref('4102_district_assignment_without_employment') }}
union
select *
from {{ ref('4103_school_assignment_without_district_employment') }}
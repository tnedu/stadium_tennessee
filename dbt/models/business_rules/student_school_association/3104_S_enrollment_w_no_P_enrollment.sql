{{
  config(
    materialized="table",
    schema="stg_data_errors"
  )
}}

{% set error_code = 3104 %}

with brule as (
    select tdoe_error_code, 
        cast(error_school_year_start as int) as error_school_year_start, 
        cast(ifnull(error_school_year_end, 9999) as int) as error_school_year_end,
        tdoe_severity
    from {{ source('stadium_tennessee', 'business_rules_year_ranges') }} br
    where br.tdoe_error_code = {{ error_code }}
    and rule_model = '{{ this.identifier }}'
),
stg_student_school_associations as (
    select *,
        brule.tdoe_error_code,
        brule.tdoe_severity
    from {{ ref('stg_ef3__student_school_associations') }} ssa
    join brule
        on cast(ssa.school_year as int)
           between brule.error_school_year_start and brule.error_school_year_end
),
primary_enroll_incl_exit_date as (
    select k_student, entry_date, exit_withdraw_date,
        case when exit_withdraw_date is not null
             then date_sub(exit_withdraw_date, 1)
             else to_date('9999-12-31', 'yyyy-MM-dd')
        end as exit_date
    from stg_student_school_associations
    where is_primary_school = true
),
primary_enroll_ordered as (
    select *,
        max(exit_date) over (
            partition by k_student
            order by entry_date, exit_date
            rows between unbounded preceding and 1 preceding) as prev_max_exit
    from primary_enroll_incl_exit_date
    where entry_date <= exit_date
),
primary_islands as (
    /* New island starts when there is a gap of 1+ days after all prior primary enrollments */
    select *,
        sum(case when prev_max_exit is null
                   or date_sub(entry_date, 1) > prev_max_exit
                 then 1 else 0 end) over (
            partition by k_student
            order by entry_date, exit_date
            rows between unbounded preceding and current row) as prim_enroll_rank_id
    from primary_enroll_ordered
),
primary_enrollments as (
    select k_student, prim_enroll_rank_id,
        min(entry_date) as p_entry_date,
        max(exit_date) as p_exit_withdraw_date
    from primary_islands
    group by k_student, prim_enroll_rank_id
),
secondary_enrollments_incl_exit_date as (
    select *,
        case when exit_withdraw_date is not null
             then date_sub(exit_withdraw_date, 1)
             else to_date('9999-12-31', 'yyyy-MM-dd')
        end as inclusive_sec_exit_date
    from stg_student_school_associations
    where is_primary_school = false
),
errors as (
    /* Secondary enrollments require an active Primary enrollment. */
    select s.k_student, s.k_school, s.k_school_calendar, s.school_id, s.student_unique_id, s.school_year, 
        s.entry_date, s.entry_grade_level, s.entry_type,
        s2.state_student_id as legacy_state_student_id,
        s.tdoe_error_code as error_code,
        concat('No Active Primary Enrollment designated for Student ', 
            s.student_unique_id, ' (', coalesce(s2.state_student_id, '[no value]'), ')',
            '. Student Service School: ', s.school_id) as error,
        {{ severity_to_severity_code_case_clause('s.tdoe_severity') }},
        s.tdoe_severity
    from secondary_enrollments_incl_exit_date s
    join {{ ref('stg_ef3__students') }} s2
        on s2.k_student = s.k_student
    where s.entry_date <= s.inclusive_sec_exit_date
        and not exists (
            select 1
            from primary_enrollments p
            where p.k_student = s.k_student
                and s.entry_date >= p.p_entry_date
                and s.inclusive_sec_exit_date <= p.p_exit_withdraw_date
        )
)
select *
from errors
select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

with all_values as (

    select
        es_esi as value_field,
        count(*) as n_records

    from "student_data"."main_marts"."dim_students"
    group by es_esi

)

select *
from all_values
where value_field not in (
    'True','False'
)



      
    ) dbt_internal_test
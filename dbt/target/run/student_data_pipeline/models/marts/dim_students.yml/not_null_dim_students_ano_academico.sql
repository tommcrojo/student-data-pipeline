select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select ano_academico
from "student_data"."main_marts"."dim_students"
where ano_academico is null



      
    ) dbt_internal_test
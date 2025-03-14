select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select edad
from "student_data"."main_marts"."dim_students"
where edad is null



      
    ) dbt_internal_test
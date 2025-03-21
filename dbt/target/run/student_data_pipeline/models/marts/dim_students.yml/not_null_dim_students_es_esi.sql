select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select es_esi
from "student_data"."main_marts"."dim_students"
where es_esi is null



      
    ) dbt_internal_test
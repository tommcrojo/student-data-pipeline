select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select es_titulopropio
from "student_data"."main_marts"."dim_students"
where es_titulopropio is null



      
    ) dbt_internal_test
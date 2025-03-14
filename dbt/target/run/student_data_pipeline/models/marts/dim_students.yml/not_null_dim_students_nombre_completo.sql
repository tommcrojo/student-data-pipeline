select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select nombre_completo
from "student_data"."main_marts"."dim_students"
where nombre_completo is null



      
    ) dbt_internal_test
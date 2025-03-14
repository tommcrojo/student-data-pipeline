select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select nip_alumno
from "student_data"."main_marts"."dim_students"
where nip_alumno is null



      
    ) dbt_internal_test
select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

select
    dni_pasaporte_alumno as unique_field,
    count(*) as n_records

from "student_data"."main_marts"."dim_students"
where dni_pasaporte_alumno is not null
group by dni_pasaporte_alumno
having count(*) > 1



      
    ) dbt_internal_test
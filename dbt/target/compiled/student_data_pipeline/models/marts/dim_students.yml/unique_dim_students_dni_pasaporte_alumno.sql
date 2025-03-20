
    
    

select
    dni_pasaporte_alumno as unique_field,
    count(*) as n_records

from "student_data"."main_marts"."dim_students"
where dni_pasaporte_alumno is not null
group by dni_pasaporte_alumno
having count(*) > 1



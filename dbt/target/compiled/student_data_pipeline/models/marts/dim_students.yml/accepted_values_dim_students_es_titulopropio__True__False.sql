
    
    

with all_values as (

    select
        es_titulopropio as value_field,
        count(*) as n_records

    from "student_data"."main_marts"."dim_students"
    group by es_titulopropio

)

select *
from all_values
where value_field not in (
    'True','False'
)



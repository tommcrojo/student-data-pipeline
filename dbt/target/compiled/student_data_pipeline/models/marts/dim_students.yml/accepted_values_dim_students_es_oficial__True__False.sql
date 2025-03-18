
    
    

with all_values as (

    select
        es_oficial as value_field,
        count(*) as n_records

    from "student_data"."main_marts"."dim_students"
    group by es_oficial

)

select *
from all_values
where value_field not in (
    'True','False'
)



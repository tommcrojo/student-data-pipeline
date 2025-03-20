
  
  create view "student_data"."main_intermediate"."int_all_students_combined__dbt_tmp" as (
    -- Combine all student sources with a unified schema
WITH all_students AS (
    SELECT * FROM "student_data"."main_staging"."stg_oficial_students"
    UNION ALL
    SELECT * FROM "student_data"."main_staging"."stg_esi_students"
    UNION ALL
    SELECT * FROM "student_data"."main_staging"."stg_titp_students"
),

with_continents AS (
    SELECT 
        s.*,
        c.continent AS continente_nacimiento
    FROM all_students s
    LEFT JOIN "student_data"."main"."country_continent_mapping" c
        ON s.pais_nacimiento = c.country
),

-- Add calculated age where missing
final AS (
    SELECT
        *,
        -- Calculate age from fecha_nacimiento if edad is null
        COALESCE(
            edad,
            CASE 
                WHEN fecha_nacimiento IS NOT NULL 
                THEN YEAR(CURRENT_DATE) - YEAR(fecha_nacimiento)
                ELSE NULL
            END
        ) AS edad_calculada
    FROM with_continents
)

SELECT * FROM final
  );

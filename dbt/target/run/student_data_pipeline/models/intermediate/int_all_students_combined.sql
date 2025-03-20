
  
  create view "student_data"."main_intermediate"."int_all_students_combined__dbt_tmp" as (
    -- Combine all student sources with a unified schema
WITH all_students AS (
    SELECT 
        dni_pasaporte_alumno, nip_alumno, nombre_alumno, apellido1_alumno,
        apellido2_alumno, apellidos_alumno, nombre_completo, sexo_alumno,
        edad, fecha_nacimiento, correo_electronico_alumno, correo_electronico2_alumno,
        pais_nacimiento, pais_nacionalidad, comunidad_habitual, comunidad_nacimiento,
        provincia_habitual, provincia_nacimiento, localidad_habitual, localidad_nacimiento,
        es_extranjero, ano_academico, ano_acceso, descripcion_estudio, codigo_estudio,
        descriptor_agrupado, tipo_estudio, rama_conocimiento, plan_codigo, descripcion_plan,
        nuevo_ingreso, curso, curso_mas_alto, creditos_matriculados, creditos_reconocidos,
        fecha_matricula, tipo_matricula, turno, importe_academico, importe_administrativo,
        importe_opcional, clase_liquidacion, tipo_beca, tipo_acceso, via_acceso,
        programa_intercambio, estado_condicional, estado_condicional_original,
        descripcion_centro, es_cartagena_campus, es_online, es_oficial, es_esi,
        es_titulopropio, timestamp
    FROM "student_data"."main_staging"."stg_oficial_students"
    
    UNION ALL
    
    SELECT 
        dni_pasaporte_alumno, nip_alumno, nombre_alumno, apellido1_alumno,
        apellido2_alumno, apellidos_alumno, nombre_completo, sexo_alumno,
        edad, fecha_nacimiento, correo_electronico_alumno, correo_electronico2_alumno,
        pais_nacimiento, pais_nacionalidad, comunidad_habitual, comunidad_nacimiento,
        provincia_habitual, provincia_nacimiento, localidad_habitual, localidad_nacimiento,
        es_extranjero, ano_academico, ano_acceso, descripcion_estudio, codigo_estudio,
        descriptor_agrupado, tipo_estudio, rama_conocimiento, plan_codigo, descripcion_plan,
        nuevo_ingreso, curso, curso_mas_alto, creditos_matriculados, creditos_reconocidos,
        fecha_matricula, tipo_matricula, turno, importe_academico, importe_administrativo,
        importe_opcional, clase_liquidacion, tipo_beca, tipo_acceso, via_acceso,
        programa_intercambio, estado_condicional, estado_condicional_original,
        descripcion_centro, es_cartagena_campus, es_online, es_oficial, es_esi,
        es_titulopropio, timestamp
    FROM "student_data"."main_staging"."stg_esi_students"
    
    UNION ALL
    
    SELECT 
        dni_pasaporte_alumno, nip_alumno, nombre_alumno, apellido1_alumno,
        apellido2_alumno, apellidos_alumno, nombre_completo, sexo_alumno,
        edad, fecha_nacimiento, correo_electronico_alumno, correo_electronico2_alumno,
        pais_nacimiento, pais_nacionalidad, comunidad_habitual, comunidad_nacimiento,
        provincia_habitual, provincia_nacimiento, localidad_habitual, localidad_nacimiento,
        es_extranjero, ano_academico, ano_acceso, descripcion_estudio, codigo_estudio,
        descriptor_agrupado, tipo_estudio, rama_conocimiento, plan_codigo, descripcion_plan,
        nuevo_ingreso, curso, curso_mas_alto, creditos_matriculados, creditos_reconocidos,
        fecha_matricula, tipo_matricula, turno, importe_academico, importe_administrativo,
        importe_opcional, clase_liquidacion, tipo_beca, tipo_acceso, via_acceso,
        programa_intercambio, estado_condicional, estado_condicional_original,
        descripcion_centro, es_cartagena_campus, es_online, es_oficial, es_esi,
        es_titulopropio, timestamp
    FROM "student_data"."main_staging"."stg_titp_students"
),

with_continents AS (
    SELECT 
        s.*,
        c.continent AS continente_nacimiento
    FROM all_students s
    LEFT JOIN "student_data"."main"."country_continent_mapping" c
        ON s.pais_nacimiento = c.country
),

final AS (
    SELECT
        *,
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

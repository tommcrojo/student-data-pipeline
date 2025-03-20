
  
  create view "student_data"."main_staging"."stg_esi_students__dbt_tmp" as (
    WITH raw_data AS (
    SELECT * FROM read_csv_auto(
        '/opt/airflow/data/raw/esi_student_raw.csv',
        delim=';',
        header=true,
        ignore_errors=true
    )
),

cleaned AS (
    SELECT
        -- Identifiers
        "Dni Pasaporte" AS dni_pasaporte_alumno,
        TRY_CAST("Nip Alumno" AS INTEGER) AS nip_alumno,
        
        -- Personal Info
        "Nombre Alumno" AS nombre_alumno,
        "Primer Apellido Alumno" AS apellido1_alumno,
        "Segundo Apellido Alumno" AS apellido2_alumno,
        "Primer Apellido Alumno" || ' ' || COALESCE("Segundo Apellido Alumno", '') AS apellidos_alumno,
        "Nombre Alumno" || ' ' || "Primer Apellido Alumno" || ' ' || COALESCE("Segundo Apellido Alumno", '') AS nombre_completo,
        "Sexo Alumno" AS sexo_alumno,
        YEAR(CURRENT_DATE) - YEAR(TRY_CAST("Fecha nacimiento alumno" AS DATE)) AS edad,
        TRY_CAST("Fecha nacimiento alumno" AS DATE) AS fecha_nacimiento,
        
        -- Contact Info
        "Email" AS correo_electronico_alumno,
        "Email 2" AS correo_electronico2_alumno,
        
        -- Geographic Info
        "Denominación País 1" AS pais_nacimiento,
        NULL AS pais_nacionalidad,
        NULL AS comunidad_habitual,
        NULL AS comunidad_nacimiento,
        NULL AS provincia_habitual,
        NULL AS provincia_nacimiento,
        "Localidad Habitual" AS localidad_habitual,
        NULL AS localidad_nacimiento,
        CASE 
            WHEN "Denominación País 1" != 'España' THEN true 
            ELSE false 
        END AS es_extranjero,
        
        -- Academic Info
        TRY_CAST("Año Académico" AS INTEGER) AS ano_academico,
        NULL AS ano_acceso,
        "Denominación Estudio" AS descripcion_estudio,
        "Código Estudio" AS codigo_estudio,
        NULL AS descriptor_agrupado,
        'ESI' AS tipo_estudio,
        NULL AS rama_conocimiento,
        NULL AS plan_codigo,
        NULL AS descripcion_plan,
        FALSE AS es_oficial,       
        TRUE AS es_esi,            
        FALSE AS es_titulopropio,   
        
        -- Enrollment Details
        NULL AS nuevo_ingreso,
        NULL AS curso,
        NULL AS curso_mas_alto,
        TRY_CAST("Número Créditos Matriculados" AS DOUBLE) AS creditos_matriculados,
        NULL AS creditos_reconocidos,
        TRY_CAST("Fecha Matrícula" AS DATE) AS fecha_matricula,
        NULL AS tipo_matricula,
        NULL AS turno,
        
        -- Financial Info
        TRY_CAST(REPLACE("Total Tasa Académica", ',', '.') AS DOUBLE) AS importe_academico,
        NULL AS importe_administrativo,
        NULL AS importe_opcional,
        NULL AS clase_liquidacion,
        "Solicita Beca" AS tipo_beca,
        
        -- Access Info
        NULL AS tipo_acceso,
        NULL AS via_acceso,
        NULL AS programa_intercambio,
        
        -- Status Info
        "Estado Expediente" AS estado_condicional,
        NULL AS estado_condicional_original,
        
        -- Institution Info
        "Centro" AS descripcion_centro,
        false AS es_cartagena_campus,
        false AS es_online,
        
        -- Source Flags
        false AS es_oficial,
        true AS es_esi,
        false AS es_titulopropio,
        
        -- Metadata
        TRY_CAST("TIMESTAMP" AS TIMESTAMP) AS timestamp
        
    FROM raw_data
    WHERE "Dni Pasaporte" IS NOT NULL
)

SELECT * FROM cleaned
  );

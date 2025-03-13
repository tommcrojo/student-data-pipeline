
  
  create view "student_data"."main_staging"."stg_oficial_students__dbt_tmp" as (
    WITH raw_data AS (
    SELECT * FROM read_csv_auto(
        '/opt/airflow/data/raw/official_student_raw.csv',
        delim=';',
        header=true,
        ignore_errors=true
    )
),

cleaned AS (
    SELECT
        -- Identifiers
        "DNI/Pasaporte alumno" AS dni_pasaporte_alumno,
        TRY_CAST("NIP alumno" AS INTEGER) AS nip_alumno,
        
        -- Personal Info
        "Nombre alumno" AS nombre_alumno,
        "Apellido 1 alumno" AS apellido1_alumno,
        "Apellido 2 alumno" AS apellido2_alumno,
        "Apellidos (juntos)" AS apellidos_alumno,
        "Nombre alumno" || ' ' || "Apellidos (juntos)" AS nombre_completo,
        "Sexo alumno" AS sexo_alumno,
        "Edad" AS edad,
        NULL AS fecha_nacimiento,
        
        -- Contact Info
        "Correo elec alumno" AS correo_electronico_alumno,
        "Correo elec 2 alumno" AS correo_electronico2_alumno,
        
        -- Geographic Info
        "País nacimiento" AS pais_nacimiento,
        "País nacionalidad" AS pais_nacionalidad,
        "Comunidad habit" AS comunidad_habitual,
        "Comunidad nacim" AS comunidad_nacimiento,
        "Provincia habit" AS provincia_habitual,
        "Provincia nacim" AS provincia_nacimiento,
        "Localidad habit" AS localidad_habitual,
        "Localidad nacim" AS localidad_nacimiento,
        CASE 
            WHEN "espanol_o_extranjero" = 'extranjero' THEN true 
            ELSE false 
        END AS es_extranjero,
        
        -- Academic Info
        TRY_CAST("Año académico" AS INTEGER) AS ano_academico,
        TRY_CAST("Año acceso" AS INTEGER) AS ano_acceso,
        "DESCRIPCIÓN ESTUDIO" AS descripcion_estudio,
        "CÓDIGO ESTUDIO" AS codigo_estudio,
        "DESCRIPTOR AGRUPADO" AS descriptor_agrupado,
        "Tipo estudio" AS tipo_estudio,
        "Rama conocimiento" AS rama_conocimiento,
        TRY_CAST("Plan código" AS INTEGER) AS plan_codigo,
        "Plan desc." AS descripcion_plan,
        
        -- Enrollment Details
        CASE 
            WHEN "NUEVO INGRESO?" = 'NUEVO INGRESO' THEN true 
            ELSE false 
        END AS nuevo_ingreso,
        TRY_CAST("Curso" AS INTEGER) AS curso,
        TRY_CAST("Curso más alto" AS INTEGER) AS curso_mas_alto,
        TRY_CAST(REPLACE("Créditos matriculados", ',', '.') AS DOUBLE) AS creditos_matriculados,
        TRY_CAST(REPLACE("Créditos reconocidos", ',', '.') AS DOUBLE) AS creditos_reconocidos,
        TRY_CAST("Fecha matrícula" AS DATE) AS fecha_matricula,
        "Tipo matrícula" AS tipo_matricula,
        "Turno" AS turno,
        
        -- Financial Info
        TRY_CAST(
            REPLACE(REPLACE("Importe académico", '.', ''), ',', '.') 
            AS DOUBLE
        ) AS importe_academico,
        TRY_CAST(REPLACE("Importe admin", ',', '.') AS DOUBLE) AS importe_administrativo,
        TRY_CAST(REPLACE("Importe opc", ',', '.') AS DOUBLE) AS importe_opcional,
        "Clase liquidación" AS clase_liquidacion,
        "Tipo beca" AS tipo_beca,
        
        -- Access Info
        "Tipo acceso" AS tipo_acceso,
        "Vía acceso" AS via_acceso,
        "Programa intercambio" AS programa_intercambio,
        
        -- Status Info
        "Estado condicional" AS estado_condicional,
        "Estado condicional original" AS estado_condicional_original,
        
        -- Institution Info
        "Centro desc." AS descripcion_centro,
        CASE 
            WHEN "cartagena_campus?" = '1' THEN true 
            ELSE false 
        END AS es_cartagena_campus,
        CASE 
            WHEN UPPER("online") IN ('TRUE', 'VERDADERO', '1') THEN true 
            ELSE false 
        END AS es_online,
        
        -- Source Flags
        true AS es_oficial,
        false AS es_esi,
        false AS es_titulopropio,
        
        -- Metadata
        TRY_CAST("TIMESTAMP" AS TIMESTAMP) AS timestamp
        
    FROM raw_data
    WHERE "DNI/Pasaporte alumno" IS NOT NULL
)

SELECT * FROM cleaned
  );

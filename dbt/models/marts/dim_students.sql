{{
    config(
        materialized='table',
        indexes=[
            {'columns': ['dni_pasaporte_alumno']},
            {'columns': ['nip_alumno']},
            {'columns': ['ano_academico']},
        ]
    )
}}

WITH final AS (
    SELECT
        -- Identifiers
        dni_pasaporte_alumno,
        nip_alumno,
            {{ dbt_utils.generate_surrogate_key([
            'dni_pasaporte_alumno', 
            'ano_academico',
            'descripcion_plan'
            ]) }} AS enrollment_id,
        
        -- Personal Info
        nombre_completo,
        nombre_alumno,
        apellido1_alumno,
        apellido2_alumno,
        apellidos_alumno,
        sexo_alumno,
        edad_calculada AS edad,
        fecha_nacimiento,
        correo_electronico_alumno,
        correo_electronico2_alumno,
        
        -- Geographic Info
        pais_nacimiento,
        continente_nacimiento,
        es_extranjero,
        pais_nacionalidad,
        comunidad_habitual,
        comunidad_nacimiento,
        provincia_habitual,
        provincia_nacimiento,
        localidad_habitual,
        localidad_nacimiento,
        
        -- Academic Info
        ano_academico,
        ano_acceso,
        descripcion_estudio,
        codigo_estudio,
        descriptor_agrupado,
        tipo_estudio,
        rama_conocimiento,
        plan_codigo,
        descripcion_plan,
        
        -- Enrollment Details
        nuevo_ingreso,
        curso,
        curso_mas_alto,
        creditos_matriculados,
        creditos_reconocidos,
        fecha_matricula,
        tipo_matricula,
        turno,
        
        -- Financial Info
        importe_academico,
        importe_administrativo,
        importe_opcional,
        clase_liquidacion,
        tipo_beca,
        
        -- Access Info
        tipo_acceso,
        via_acceso,
        programa_intercambio,
        
        -- Status Info
        estado_condicional,
        estado_condicional_original,
        
        -- Institution Info
        descripcion_centro,
        es_cartagena_campus,
        es_online,
        
        -- Source Flags
        es_oficial,
        es_esi,
        es_titulopropio,
        
        -- Metadata
        timestamp,
        CURRENT_TIMESTAMP AS dbt_updated_at
        
    FROM {{ ref('int_all_students_combined') }}
)

SELECT * FROM final

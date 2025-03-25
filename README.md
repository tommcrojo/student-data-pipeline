# Student Data ETL Pipeline

![Python](https://img.shields.io/badge/python-3.9+-blue.svg)
![Airflow](https://img.shields.io/badge/Airflow-2.7.1-017CEE.svg)
![dbt](https://img.shields.io/badge/dbt-1.5.2-FF694B.svg)
![DuckDB](https://img.shields.io/badge/DuckDB-0.9.1-FFF000.svg)
![License](https://img.shields.io/badge/license-MIT-green.svg)

Pipeline ETL de producción para consolidar y transformar datos de estudiantes de múltiples fuentes académicas usando Airflow, dbt y DuckDB.

## 🎯 Visión General

Este proyecto implementa un pipeline de datos modular y escalable que:
- Procesa datos de estudiantes de **3 fuentes independientes** (Oficial, ESI, Título Propio)
- Ejecuta validaciones de calidad de datos en paralelo
- Aplica transformaciones tipo **medallion architecture** (staging → intermediate → marts)
- Genera una tabla de dimensión analítica consolidada (`dim_students`)
- Orquesta todo el flujo con **Apache Airflow**

**Casos de uso:**
- Consolidación de datos de estudiantes para análisis centralizado
- Reporting académico y métricas de matrícula
- Detección de duplicados entre sistemas
- Base para modelos predictivos de retención estudiantil

## 📊 Arquitectura del Pipeline de Datos

```
┌──────────────┐   ┌──────────────┐   ┌──────────────┐
│   Oficial    │   │     ESI      │   │  Tít. Propio │
│  (68M CSV)   │   │   (2M CSV)   │   │   (2.8M CSV) │
└──────┬───────┘   └──────┬───────┘   └──────┬───────┘
       │                  │                   │
       └──────────────────┴───────────────────┘
                          │
                  [Quality Checks]
                          │
       ┌──────────────────┴───────────────────┐
       │          dbt Transformations          │
       │  ┌────────────────────────────────┐  │
       │  │  staging/                      │  │
       │  │  - stg_oficial_students.sql    │  │
       │  │  - stg_esi_students.sql        │  │
       │  │  - stg_titp_students.sql       │  │
       │  └────────────┬───────────────────┘  │
       │               │                       │
       │  ┌────────────▼───────────────────┐  │
       │  │  intermediate/                 │  │
       │  │  - int_all_students_combined   │  │
       │  └────────────┬───────────────────┘  │
       │               │                       │
       │  ┌────────────▼───────────────────┐  │
       │  │  marts/                        │  │
       │  │  - dim_students (final)        │  │
       │  └────────────────────────────────┘  │
       └────────────────────────────────────── ┘
                          │
                   [DuckDB Warehouse]
```

### Flujo de Datos Detallado

1. **Ingesta**: 3 fuentes CSV con datos de estudiantes (oficial, ESI, título propio)
2. **Validación**: Checks paralelos de existencia, tamaño y formato de archivos
3. **Staging**: Limpieza y normalización de cada fuente de forma independiente
4. **Intermediate**: Combinación de las 3 fuentes con lógica de deduplicación
5. **Marts**: Tabla dimensional final con índices optimizados y tests de calidad
6. **Storage**: DuckDB como data warehouse analítico

[PLACEHOLDER: Insertar Diagrama de Flujo de Datos o Captura de Pantalla]

## 🛠️ Tech Stack

| Categoría | Tecnologías |
|-----------|------------|
| **Orquestación** | Apache Airflow 2.7.1, LocalExecutor |
| **Transformación** | dbt-core 1.5.2, dbt-duckdb |
| **Data Warehouse** | DuckDB 0.9.1 (columnar, OLAP) |
| **Metadatos Airflow** | PostgreSQL 13 |
| **Containerización** | Docker, Docker Compose |
| **Calidad de Datos** | dbt tests (unique, not_null, accepted_values) |
| **Python** | 3.9+ con type hints |

## 🚀 Configuración Local

### Prerrequisitos

- Docker 20.10+ y Docker Compose 2.0+
- 4GB+ RAM disponibles
- 2GB+ espacio en disco

### Instalación

1. Clonar el repositorio:

```bash
git clone https://github.com/tommcrojo/student-etl-pipeline.git
cd student-etl-pipeline
```

2. Crear archivo `.env` (opcional):

```bash
cp .env.example .env
# Editar valores si es necesario
```

3. Levantar servicios con Docker Compose:

```bash
docker-compose up -d
```

4. Esperar a que Airflow inicialice (30-60 segundos):

```bash
docker-compose logs -f airflow-init
```

5. Acceder a la UI de Airflow:
- URL: http://localhost:8080
- Usuario: `airflow`
- Contraseña: `airflow`

### Estructura de Datos

Colocar los archivos CSV en `data/raw/`:
- `official_student_raw.csv`
- `esi_student_raw.csv`
- `titp_student_raw.csv`

Formato esperado: CSV delimitado por `;` con las columnas apropiadas.

## 📝 Uso

### Ejecutar el Pipeline

1. En la UI de Airflow, activar el DAG `student_data_pipeline`
2. Hacer clic en "Trigger DAG" para ejecutarlo manualmente
3. Monitorear el progreso en la vista de Graph o Tree

### Ejecución Manual de dbt

```bash
# Entrar al contenedor de Airflow
docker-compose exec airflow-webserver bash

# Navegar a la carpeta dbt
cd /opt/airflow/dbt

# Ejecutar transformaciones
dbt run --profiles-dir .

# Ejecutar tests de calidad
dbt test --profiles-dir .

# Generar documentación
dbt docs generate --profiles-dir .
dbt docs serve --profiles-dir .
```

### Consultar Datos Finales

```bash
# Conectarse a DuckDB
docker-compose exec airflow-webserver bash
python3 -c "import duckdb; con = duckdb.connect('dbt/student_data.duckdb'); print(con.execute('SELECT * FROM dim_students LIMIT 5').df())"
```

## 📂 Estructura del Proyecto

```
student-etl-pipeline/
├── airflow/
│   ├── dags/
│   │   └── student_data_pipeline.py    # DAG principal de Airflow
│   └── logs/                            # Logs de ejecución
├── dbt/
│   ├── models/
│   │   ├── staging/                     # Modelos de limpieza por fuente
│   │   ├── intermediate/                # Combinación de fuentes
│   │   └── marts/                       # Tablas dimensionales finales
│   ├── seeds/
│   │   └── country_continent_mapping.csv
│   ├── dbt_project.yml
│   └── profiles.yml
├── scripts/
│   └── data_quality_checks.py           # Validaciones de archivos
├── data/
│   ├── raw/                             # CSVs de entrada
│   └── processed/                       # Archivos procesados (opcional)
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── README.md
```

## 🔄 Detalles del Pipeline DAG

### Fases de Ejecución

1. **Parallel Quality Checks**: Validación simultánea de los 3 archivos CSV
2. **dbt Seed**: Carga de datos de referencia (mapeo país-continente)
3. **Sequential Staging**: Transformaciones staging (limitación de DuckDB single-writer)
4. **Staging Tests**: Validación de modelos staging
5. **Intermediate Layer**: Combinación de las 3 fuentes
6. **Marts Layer**: Generación de `dim_students`
7. **Marts Tests**: Tests de unicidad, not null, accepted values
8. **Documentation**: Generación de docs dbt

### SLA y Performance

- **Duración típica**: ~5-8 minutos (con 125k registros totales)
- **Schedule**: `@daily` (1:00 AM UTC)
- **Retries**: 1 con delay de 5 minutos
- **Paralelismo**: 3 tasks concurrentes en fase de quality checks

## 🧪 Testing y Calidad de Datos

### dbt Tests Implementados

```yaml
# models/marts/dim_students.yml
tests:
  - unique:
      column_name: dni_pasaporte_alumno
  - not_null:
      columns: [dni_pasaporte_alumno, nip_alumno, nombre_completo]
  - accepted_values:
      column_name: es_oficial
      values: [True, False]
```

### Ejecutar Tests

```bash
# Todos los tests
dbt test --profiles-dir .

# Solo tests de marts
dbt test --select marts --profiles-dir .
```

## 🔧 Consideraciones de Producción

### Escalabilidad
- Migrar de DuckDB a **Snowflake/BigQuery** para >10M registros
- Usar **Celery Executor** en Airflow para paralelismo real
- Implementar **particionamiento por año académico**
- Considerar **incremental models** en dbt para grandes volúmenes

### Monitoreo
- Alertas de fallo del DAG (integración con Slack/Email)
- Métricas de data quality (% de duplicados, registros rechazados)
- Dashboard de Airflow para SLAs y duración de tasks

### Seguridad
- Datos sensibles (DNI, NIP) deben **enmascararse** o **tokenizarse**
- Implementar RBAC en Airflow
- Usar secrets managers (AWS Secrets Manager, HashiCorp Vault)

## 📄 Licencia

Este proyecto está licenciado bajo la licencia MIT. Ver el archivo `LICENSE` para más detalles.

## 👤 Autor

**Tomás Campoy Rojo**
- GitHub: [@tommcrojo](https://github.com/tommcrojo)

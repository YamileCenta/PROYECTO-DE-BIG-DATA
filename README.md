# PROYECTO-DE-BIG-DATA
Big Data y Analítica para la detección temprana de complicaciones críticas en pacientes diabéticos del SIS: comorbilidades, severidad y riesgo de reingreso.

## Descripción del proyecto

La solución tiene como organización beneficiaria al **Seguro Integral de Salud (SIS)** y busca analizar información de afiliados con Diabetes Mellitus para apoyar la identificación temprana de perfiles con mayor riesgo de hospitalización o reingreso.

Se utilizan dos fuentes reales:

1. **Afiliados activos con diagnóstico de Diabetes Mellitus del SIS**, como fuente principal.
2. **MIMIC-IV v3.1**, como fuente clínica complementaria.

La integración entre ambas fuentes no se realiza por identidad de pacientes, debido a que pertenecen a poblaciones diferentes y no comparten identificadores. La unión se realiza mediante perfiles agregados construidos a partir de variables homologables.

---

## Objetivo

Desarrollar una solución de Big Data y analítica que permita estimar el riesgo de nueva hospitalización o reingreso en afiliados con diabetes mellitus del SIS, utilizando información demográfica, comorbilidades, antecedentes hospitalarios e indicadores complementarios derivados de MIMIC-IV.

---

## Arquitectura

La implementación reproducible presente en el repositorio usa una arquitectura AWS bajo demanda:

- Terraform para VPC, buckets privados S3, IAM, EMR, Glue y Athena.
- PySpark en EMR para las etapas Silver, perfiles, Gold, calidad, EDA y modelo.
- Parquet/Snappy en S3 y catálogo Glue; Athena consulta los agregados.
- QuickSight se configura en `iac/quicksight/` después de que exista la tabla Gold.
- `run_local.py --demo` permite probar el pipeline con datos sintéticos, sin AWS.

La arquitectura on-premise HDFS/YARN descrita en documentación académica previa no corresponde a los ejecutables actuales de este repositorio.

<img width="1600" height="549" alt="WhatsApp Image 2026-10-11 at 11 06 25 PM" src="https://github.com/user-attachments/assets/17478578-55bc-4aa1-bbc9-1592873879a7" />

El flujo general implementado es:

```text
GitHub Actions (manual + OIDC)
          │
          ├── Terraform: VPC, S3, EMR, Glue, Athena
          ├── Fuentes privadas SIS + MIMIC (S3 Bronze)
          │
          ▼
EMR / PySpark: Silver → perfiles MIMIC → Gold → calidad → EDA/modelo
          │
          ├── Parquet/Snappy en S3 Silver y Gold
          ├── Glue: tabla agregada indicadores_departamento
          └── Athena Direct Query → QuickSight
                    │
                    └── solo agregados SIS por corte y departamento
```

---

# Pipeline de Big Data implementado

Las ejecuciones AWS son versionadas por `run_id`; los datos se escriben en buckets privados S3 bajo `silver/runs/<run_id>/` y `gold/runs/<run_id>/`. Las seis fuentes MIMIC del módulo `hosp` son `patients`, `admissions`, `diagnoses_icd`, `d_icd_diagnoses`, `labevents` y `d_labitems`; ICU no se carga. En el workflow, los datos deben estar preubicados en S3. En ejecución local AWS, `pipeline/aws_ops.py` también permite cargar entradas locales de forma selectiva.

La secuencia la ejecuta `main.py` en EMR:

1. `01_silver.py`: valida/limpia SIS y MIMIC, conserva columnas originales para auditoría y escribe Parquet/Snappy, rechazos y conteos de control.
2. `02_profiles.py`: determina admisiones elegibles y reingreso a 30 días dentro de MIMIC; solo publica perfiles con al menos 30 pacientes.
3. `03_gold.py`: une SIS con los perfiles MIMIC por grupo de edad y sexo normalizados; escribe afiliados enriquecidos e indicadores agregados SIS por corte y departamento.
4. `04_quality.py`: verifica conciliación de filas, claves, métricas y cobertura; falla la ejecución si encuentra errores.
5. `05_eda.py` y `06_model.py`: producen estadísticas exploratorias, evaluaciones y modelos/predicciones dentro de las rutas analíticas MIMIC.

Al finalizar, `main.py` registra en Glue únicamente `sis_gold.indicadores_departamento`. El módulo aislado `iac/quicksight/` crea un dataset Athena Direct Query y un dashboard a partir de esa tabla agregada; no otorga a QuickSight acceso al bucket MIMIC ni al conjunto individual SIS.

---
# Modelo base

Los valores de esta sección son resultados de una ejecución académica anterior; no son una garantía de la ejecución actual ni una salida verificada por CI.

Se implementó una Regresión Logística mediante Spark ML como línea base
técnica para el problema de clasificación.

Resultados obtenidos:

| Métrica | Resultado |
|---|---:|
| Accuracy | 79.86 % |
| AUC-ROC | 0.5724 |
| AUC-PR | 0.2453 |

El modelo base presenta una capacidad discriminativa limitada y dificultades para identificar correctamente la clase positiva con el umbral utilizado.
Estos resultados se utilizarán como línea base técnica para evaluar posteriormente mejoras mediante:
- ajuste del umbral de clasificación;
- tratamiento del desbalance de clases;
- incorporación de nuevas características;
- evaluación de modelos alternativos.

---

# Optimización del rendimiento

Las cifras siguientes corresponden a mediciones históricas; los scripts de benchmark descritos anteriormente no están incluidos en el repositorio actual.

Se evaluó el uso de **Broadcast Join** para la integración entre el padrón SIS y la tabla agregada de perfiles MIMIC-IV.

La tabla MIMIC agregada es considerablemente menor que el conjunto principal SIS, por lo que puede distribuirse entre los ejecutores evitando un shuffle completo.

Resultados medidos:

| Estrategia | Mediana |
|---|---:|
| Standard Join — SortMergeJoin | 0.6188 s |
| Broadcast Join — BroadcastHashJoin | 0.4289 s |
| Mejora | 30.68 % |

La estrategia física fue comprobada mediante:

```python
df.explain("formatted")
```
---

# Prueba de escalabilidad

Los resultados de esta sección son históricos y no se reproducen con los workflows actuales. La prueba se realizó exclusivamente para evaluar rendimiento.

Los registros replicados **no se utilizan en el análisis exploratorio ni en el modelo predictivo**.

## Pipeline principal

| Factor | Filas de entrada | Espacio estimado requerido | Tiempo | RAM pico | Estado |
|---|---:|---:|---:|---:|---|
| 1x | 7,814,429 | 2.79 GB | 35.32 s | 15.13 GB | OK |
| 10x | — | 98.74 GB | — | — | Omitido por capacidad |
| 100x | — | 852.41 GB | — | — | Omitido por capacidad |

La máquina virtual disponía de aproximadamente **48.42 GB libres**.

Por ello, los escenarios 10x y 100x no fueron materializados para evitar la saturación del almacenamiento.

Como prueba complementaria se evaluó el comportamiento incremental sobre `labevents`.

| Factor | Tiempo | RAM pico | Spill memoria | Spill disco |
|---|---:|---:|---:|---:|
| 1x | 9.02 s | 14.79 GB | 0 GB | 0 GB |
| 2x | 14.65 s | 14.80 GB | 0 GB | 0 GB |
| 4x | 27.36 s | 15.13 GB | 0 GB | 0 GB |
| 8x | 83.09 s | 15.42 GB | 11.937 GB | 1.958 GB |

El escenario 8x fue el primero en presentar spill significativo y uso máximo de CPU, evidenciando una degradación del rendimiento.

---

# Línea base del negocio

La línea base se obtuvo a partir de los datos reales del SIS correspondientes al corte del **16/10/2025**.

| Indicador | Valor |
|---|---:|
| Afiliados diabéticos | 539,286 |
| Afiliados hospitalizados | 8,185 |
| Tasa de hospitalización | 1.52 % |
| Promedio de días hospitalizados | 12.73 días |
| Mediana de días hospitalizados | 7 días |
| Valor hospitalario promedio | S/ 2,785.10 |
| Mediana del valor hospitalario | S/ 1,238.66 |
| Hipertensión | 37.51 % |
| Obesidad / dislipidemia | 62.60 % |

La tasa de hospitalización de **1.52 %** constituye la línea base principal del proyecto.

---

# Requisitos del entorno

CI usa Python, Java y Terraform en versiones fijadas en el workflow:

```text
GitHub Actions: ubuntu-latest
Python 3.11
Java 17 (Temurin)
Terraform 1.10.5
```

Para ejecución local, instala las dependencias de `requirements.txt` y `requirements-local.txt`. La ejecución AWS requiere credenciales autorizadas, Terraform y permisos para los servicios indicados en la sección de automatización; EMR ejecuta el procesamiento Spark.

---

# Automatización con GitHub Actions

Los workflows están en `.github/workflows/`:

- `ci.yml`: ejecuta las pruebas con datos sintéticos y valida/formatea ambos módulos Terraform. No accede a AWS ni requiere los datasets reales.
- `aws-bootstrap.yml`: aprovisiona manualmente la infraestructura persistente (S3, red, IAM, Glue y Athena), sin iniciar EMR.
- `aws-pipeline.yml`: solo manual (`workflow_dispatch`), ejecuta las fuentes CSV/CSV.GZ directamente desde S3 con EMR, registra la tabla agregada en Glue y publica un dashboard QuickSight en modo Direct Query. No descarga datasets ni los adjunta a artefactos de GitHub.

## Preparación única para el workflow AWS

1. Cree fuera de Terraform un bucket de estado dedicado en `us-east-2`, con versionado, cifrado y bloqueo de acceso público. No use ninguno de los buckets de datos. El workflow valida estos controles y utiliza locking S3 (`use_lockfile`).
2. Configure un proveedor OIDC de GitHub en AWS y un rol IAM de despliegue. Limite la relación de confianza a `repo:YamileCenta/PROYECTO-DE-BIG-DATA:environment:aws-production`, con audiencia `sts.amazonaws.com`; no configure claves IAM persistentes en GitHub.
3. En GitHub, cree el environment `aws-production`, configure revisores requeridos y limite sus ramas de despliegue a la rama protegida que usan. El environment protege cada ejecución manual; los consentimientos del workflow también deben marcarse explícitamente.
4. Configure las siguientes **variables de repositorio** (no son credenciales):

   `AWS_REGION` (`us-east-2`), `AWS_ACCOUNT_ID`, `AWS_ROLE_ARN`, `TF_STATE_BUCKET`, `AWS_BUCKET_SUFFIX`, `PROJECT_NAME`, `QUICKSIGHT_PRINCIPAL_ARN`, `SIS_DELIMITER` (`,`, `;`, `|` o tabulador), `SIS_S3_URI` y `MIMIC_PATIENTS_S3_URI`, `MIMIC_ADMISSIONS_S3_URI`, `MIMIC_DIAGNOSES_ICD_S3_URI`, `MIMIC_D_ICD_DIAGNOSES_S3_URI`, `MIMIC_LABEVENTS_S3_URI`, `MIMIC_D_LABITEMS_S3_URI`.

   En una cuenta nueva, ejecute primero `aws-bootstrap.yml` y cargue luego los archivos autorizados a los buckets que imprima Terraform. Los URI deben apuntar a objetos CSV/CSV.GZ de esos buckets: SIS al bucket SIS, y las seis tablas MIMIC al bucket MIMIC. Los nombres se derivan de `PROJECT_NAME` y `AWS_BUCKET_SUFFIX`. El acceso MIMIC debe estar autorizado para esta cuenta, región, rol y modalidad de procesamiento. Si la infraestructura ya existe, migre su estado Terraform antes de usar Actions.
5. Active previamente una suscripción QuickSight en la región y configure `QUICKSIGHT_PRINCIPAL_ARN` con el ARN de un usuario o grupo existente que deba ver el dashboard. QuickSight consume únicamente la tabla agregada `sis_gold.indicadores_departamento`; nunca se expone el dataset individual SIS ni las tablas MIMIC.

El estado Terraform se almacena en dos claves del bucket de estado (`sis-mimic/terraform.tfstate` y `sis-mimic/quicksight.tfstate`). La primera ejecución de `aws-bootstrap.yml` crea la infraestructura base si aún no existe; no crea EMR ni NAT. No borrar manualmente esos objetos de estado. El rol OIDC necesita permisos revisados para Terraform (VPC, S3, IAM/PassRole, EMR, Glue, Athena y QuickSight) y el estado; no le asignes acceso de administrador global.

El workflow genera EMR y NAT temporalmente; el código intenta retirar esos recursos al terminar, pero no impone un límite monetario. S3, Athena, EMR, NAT y QuickSight pueden generar cargos. No hay ejecución programada: el disparo manual y la aprobación son intencionales.

Si ya se desplegó infraestructura con estado Terraform local, migra primero ese estado al backend S3 desde el equipo donde está `iac/terraform.tfstate` (`terraform -chdir=iac init -migrate-state` con la configuración del backend). No ejecutes el workflow con un estado remoto vacío frente a recursos existentes, porque Terraform podría intentar recrearlos. La aprobación del environment ocurre antes de generar el plan y autoriza el flujo completo; Terraform muestra sus cambios en los logs y los aplica automáticamente. Por tanto, usa este workflow solo cuando sus variables y el alcance de cambios estén previamente revisados; no es una etapa de aprobación manual del plan generado.

## Ejecución local

Para una demostración reproducible sin credenciales ni datos clínicos:

```bash
python run_local.py --demo --output resultados
```

Para usar datos reales localmente, configura los archivos excluidos por `.gitignore` a partir de `config/pipeline.example.json` y sigue `data/README.md`. Para despliegue AWS local, se requiere Terraform y el acceso AWS autorizado; el pipeline conserva confirmaciones interactivas.

> Las instrucciones y evidencias HDFS/YARN de versiones académicas anteriores no son comandos válidos para la implementación AWS actual. Los puntos de entrada vigentes son `main.py`, `run_local.py`, `pipeline/`, `tests/` e `iac/`.

---

# Estructura del repositorio

```text
PROYECTO-DE-BIG-DATA/
│
├── .github/workflows/  # CI, bootstrap AWS y pipeline AWS
├── artifacts/          # salidas generadas localmente; no incluir datos sensibles
├── config/             # ejemplos de configuración local y S3
├── data/               # instrucciones y rutas locales excluidas de Git
├── examples/           # entradas pequeñas sintéticas
├── iac/                # Terraform para AWS y módulo QuickSight
├── pipeline/           # configuración, procesamiento y operaciones AWS
├── tests/              # pruebas unitarias y de configuración
├── main.py             # orquestación AWS
├── run_local.py        # modo local/demo
└── README.md
```

---

# Datos

## SIS

Fuente:

**Seguro Integral de Salud – Plataforma Nacional de Datos Abiertos**

Dataset:

```text
Afiliados activos en el Seguro Integral de Salud
con diagnóstico de Diabetes Mellitus
```

El conjunto completo puede obtenerse directamente desde la fuente institucional.

---

## MIMIC-IV

MIMIC-IV v3.1 es distribuido mediante **PhysioNet** y requiere acceso credencializado.

Por sus condiciones de uso:

**Los archivos de MIMIC-IV no se incluyen en este repositorio.**

El usuario debe obtenerlos directamente desde PhysioNet y cumplir con las condiciones de acceso correspondientes.

---

# Documentación y resultados

La configuración de despliegue se describe en `iac/README.md`; la preparación y ubicación de datos, en `data/README.md`. Los workflows se encuentran en `.github/workflows/`. Las salidas locales se escriben en `artifacts/`; no publiques allí datos personales ni archivos MIMIC-IV.

---

# Limitaciones

- MIMIC-IV corresponde a una población hospitalaria de Estados Unidos y sus patrones no son directamente generalizables a los afiliados del SIS.
- La integración SIS–MIMIC se realiza mediante perfiles agregados y no mediante identidad individual.
- El entorno utilizado corresponde a máquinas virtuales académicas y no a infraestructura oficial del SIS.
- El módulo ICU de MIMIC-IV no forma parte del alcance implementado.
- En las pruebas académicas anteriores, los escenarios 10x y 100x no se materializaron por límites de almacenamiento; esto no describe una limitación medida de EMR/AWS.
- Los resultados tienen fines académicos y de apoyo analítico; no constituyen diagnóstico ni recomendación médica.

---

# Equipo de trabajo

**Grupo 8**

| Integrante | Unidad 1 | Unidad 2 |
|---|---|---|
| Mariños Gonzalez, Luis Bryan | Coordinación | Ingeniería de datos |
| Rabanal Ocampo, Estalin | Ingeniería de datos | Calidad y documentación |
| Ruiz Tulumba, Bryan | Análisis y modelado | Coordinación |
| Centa Fernandez, Mayli | Calidad y documentación | Análisis y modelado |

---

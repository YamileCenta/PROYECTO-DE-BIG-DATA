# Datos de entrada (no incluidos)

## SIS

Fuente: Plataforma Nacional de Datos Abiertos del Perú, https://www.datosabiertos.gob.pe/ . Busque **Afiliados activos en el Seguro Integral de Salud con diagnóstico de Diabetes Mellitus** y seleccione el recurso histórico de marzo de 2023 (archivo original `Afiliados activos con DM 202303.zip`). No sustituya silenciosamente por otro corte si no está disponible. Renombre el ZIP a `sis_diabetes_202303.zip` y colóquelo en `data/sis/`. Si contiene varios CSV, indique el miembro exacto en `sis_member`.

## MIMIC-IV v3.1

Fuente oficial: https://physionet.org/content/mimiciv/3.1/ . Cada usuario debe obtener acceso autorizado, completar los requisitos de PhysioNet y aceptar su acuerdo de uso. No comparta credenciales, archivos ni resultados restringidos. Compruebe las condiciones antes de usar servicios cloud.

Descargue las seis tablas de `hosp/` y empaquételas en un ZIP llamado `mimic_iv_3.1.zip` en `data/mimic/`, conservando los nombres internos. Estructura esperada (se admiten directorios intermedios):

```text
mimic_iv_3.1.zip
└── 3.1/
    └── hosp/
        ├── patients.csv.gz
        ├── admissions.csv.gz
        ├── diagnoses_icd.csv.gz
        ├── d_icd_diagnoses.csv.gz
        ├── labevents.csv.gz
        └── d_labitems.csv.gz
```

No es necesario incluir ICU ni descomprimir los CSV.GZ. Si el ZIP original ya contiene estas tablas bajo un directorio `3.1/hosp/`, basta con renombrarlo. Si solo contiene `hosp/`, compruebe la versión externamente y configure `mimic_version` como `null` en su JSON local. Las seis tablas deben estar en el mismo directorio `hosp/`.

## Comprobación

Copie `config/pipeline.example.json` a `config/pipeline.json` (véase README principal). No publique ninguno de los datasets. Para reproducir sin acceso clínico, utilice `python run_local.py --demo --output resultados` con las dependencias locales instaladas. Registre privadamente el origen, versión, fecha y SHA-256 de los archivos utilizados; los hashes de los originales no se incluyen porque no se han recibido los datasets.

Para GitHub Actions, no cargue los archivos al repositorio ni a artefactos. Tras el bootstrap de la infraestructura, prepare directamente en los buckets privados del proyecto las fuentes CSV/CSV.GZ (SIS en el bucket SIS, las seis tablas MIMIC en el bucket MIMIC) y configure sus URI como variables de repositorio siguiendo `config/pipeline.s3.example.json`. El runner de GitHub solo verifica metadatos de existencia/cifrado; Spark valida los esquemas y procesa los archivos dentro de EMR, sin descargar filas al runner. Configure también `SIS_DELIMITER` según el archivo SIS.

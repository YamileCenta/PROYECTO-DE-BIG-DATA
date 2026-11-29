"""Indicadores internos por corte, con denominadores y cobertura observada."""
from pyspark.sql import functions as F
from common import execute, hospital_summary, parquet


def run(spark, c):
    if c.get('new_sis', True):
        sis = spark.read.parquet(c['gold']['sis'] + '/afiliados_enriquecidos')
        root = c['gold']['sis'] + '/eda'
        for dim in ('GRUPO_EDAD','SEXO_NORM','DEPARTAMENTO','TIPO_DM','TIPO_DIABETES'):
            if dim in sis.columns:
                parquet(hospital_summary(sis, ['FECHA_CORTE',dim]), root + '/' + dim.lower())
        for flag in ('CON_DX_OBESIDAD','CON_DX_HIPERTENSION','CON_DX_SALUDMENTAL'):
            if flag in sis.columns:
                code = F.upper(F.trim(flag))
                positive = code.isin('1','SI','SÍ','S')
                known = positive | code.isin('0','NO','N')
                stats = sis.groupBy('FECHA_CORTE').agg(
                    F.count('*').alias('registros'), F.count(F.when(known, 1)).alias('informados'),
                    F.count(F.when(positive, 1)).alias('positivos'))
                parquet(stats.withColumn('proporcion', F.when(F.col('informados') > 0,
                        F.col('positivos') / F.col('informados'))), root + '/' + flag.lower())
        for field in ('DIAS_HOSP','VALOR_NETO_HOSP','CANT_ATENCIONES'):
            if field in sis.columns:
                summary = sis.groupBy('FECHA_CORTE').agg(F.count('*').alias('registros'),
                           F.count(field).alias('informados'), F.avg(field).alias('media'),
                           F.percentile_approx(field, [0.25, 0.5, 0.75]).alias('cuartiles'))
                parquet(summary, root + '/' + field.lower())
    if c.get('new_profiles', True):
        index = spark.read.parquet(c['silver']['mimic'] + '/admissions_modelo')
        parquet(index.groupBy('grupo_edad','sexo_norm').agg(F.count('*').alias('altas'),
                F.countDistinct('subject_id').alias('pacientes'), F.sum('readmit30').alias('reingresos'),
                F.avg('readmit30').alias('tasa_observada'), F.avg('dias_estancia').alias('estancia_media')),
                c['gold']['mimic'] + '/eda_cohorte')


if __name__ == '__main__':
    execute(run)

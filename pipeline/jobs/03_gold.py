from pyspark.sql import functions as F
from common import execute, hospital_summary, parquet, unique


def run(spark, c):
    sis = spark.read.parquet(c['silver']['sis'] + '/afiliados')
    keys = ['GRUPO_EDAD', 'SEXO_NORM']
    profiles = (spark.read.parquet(c['gold']['mimic'] + '/metricas_perfil_mimic')
                .withColumnRenamed('grupo_edad', keys[0]).withColumnRenamed('sexo_norm', keys[1]))
    unique(profiles, keys, 'Perfiles')
    unique(sis, ['CODIGO_ANONIMIZADO','FECHA_CORTE'], 'SIS')
    joined = (sis.join(F.broadcast(profiles), keys, 'left')
              .withColumn('sin_ref_mimic', F.col('n_indice').isNull().cast('int')))
    root = c['gold']['sis']
    parquet(joined, root + '/afiliados_enriquecidos')
    summary = hospital_summary(joined, ['FECHA_CORTE','DEPARTAMENTO'])
    parquet(summary, root + '/indicadores_departamento')
    if c.get('incremental'):
        # Exportación separada para Glue: exclusivamente agregados SIS, sin perfiles MIMIC.
        cols = ['DEPARTAMENTO','total_registros','con_dato_hosp','registros_hospitalizados','sin_dato_hosp','tasa_hospitalizacion']
        parquet(summary.select(*[F.col(n).alias(n.lower()) for n in cols]), root+'/publicacion/indicadores_departamento')


if __name__ == '__main__':
    execute(run)

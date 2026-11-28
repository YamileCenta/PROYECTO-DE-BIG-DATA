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
    parquet(hospital_summary(joined, ['FECHA_CORTE','DEPARTAMENTO']), root + '/indicadores_departamento')


if __name__ == '__main__':
    execute(run)

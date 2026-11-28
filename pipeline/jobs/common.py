import argparse
import json
from pyspark.sql import SparkSession, functions as F


def setup():
    parser = argparse.ArgumentParser()
    parser.add_argument('--config', required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.appName('sis-mimic-inicial').getOrCreate()
    cfg = json.loads(spark.sparkContext.wholeTextFiles(args.config).first()[1])
    return spark, cfg


def parquet(df, uri):
    df.write.mode('errorifexists').option('compression', 'snappy').parquet(uri)


def age_group(c):
    return (F.when(c.between(0,17), '<18').when(c.between(18,44),'18-44')
            .when(c.between(45,64),'45-64').when(c.between(65,120),'65+'))


def norm_sex(c):
    v = F.upper(F.trim(c.cast('string')))
    return F.when(v.isin('M','MASCULINO','MALE'),'M').when(v.isin('F','FEMENINO','FEMALE'),'F')


def require(df, cols, name):
    missing = set(cols) - set(df.columns)
    if missing:
        raise ValueError(f'{name}: columnas obligatorias ausentes: {sorted(missing)}')


def csv_strings(spark, uri, delimiter, *, uppercase=False):
    frame = (spark.read.option('header', True).option('inferSchema', False)
             .option('mode', 'FAILFAST').option('multiLine', True)
             .option('escape', '"').option('sep', delimiter).csv(uri))
    names = [col.strip().upper() if uppercase else col.strip().lower() for col in frame.columns]
    if len(set(names)) != len(names) or not all(names):
        raise ValueError('Cabeceras vacías o repetidas tras normalización')
    return frame.toDF(*names)


def typed(df, field, kind, *, nonnegative=False):
    """Conservar el texto original para auditar conversiones y unidades."""
    raw = field + '_raw'
    if raw.lower() in {name.lower() for name in df.columns}:
        raise ValueError(f'Columna de auditoría ya presente: {raw}')
    value = F.expr(f'try_cast(trim(`{field}`) as {kind})')
    if kind == 'double':
        value = F.when(value.between(float('-1.7976931348623157e308'),
                                     float('1.7976931348623157e308')), value)
    if nonnegative:
        value = F.when(value >= 0, value)
    return df.withColumn(raw, F.col(field)).withColumn(field, value)


def execute(run):
    spark, config = setup()
    try:
        spark.conf.set('spark.sql.session.timeZone', 'UTC')
        run(spark, config)
    finally:
        spark.stop()


def json_report(spark, path, report):
    record = json.dumps(report, ensure_ascii=False, allow_nan=False)
    spark.sparkContext.parallelize([record], 1).saveAsTextFile(path)


def unique(df, keys, name):
    if df.groupBy(*keys).count().filter('count > 1').limit(1).count():
        raise ValueError(f'{name}: clave duplicada {keys}')


def hospital_summary(df, groups):
    visits = F.col('CANT_ATENCIONES_HOSP')
    return (df.groupBy(*groups).agg(
        F.count('*').alias('total_registros'), F.count(visits).alias('con_dato_hosp'),
        F.sum(F.when(visits > 0, 1).otherwise(0)).alias('registros_hospitalizados'),
        F.sum('sin_ref_mimic').alias('sin_referencia_mimic'))
        .withColumn('sin_dato_hosp', F.col('total_registros') - F.col('con_dato_hosp'))
        .withColumn('tasa_hospitalizacion', F.when(F.col('con_dato_hosp') > 0,
                    F.col('registros_hospitalizados') / F.col('con_dato_hosp'))))

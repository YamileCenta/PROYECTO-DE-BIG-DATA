"""Limpieza Silver compartida por el ejecutor local y spark-submit en EMR."""
from functools import reduce

from pyspark.sql import functions as F

from common import age_group, csv_strings, norm_sex, parquet, require, setup, typed


# Claves cuya duplicación exacta puede consolidarse. Un conflicto detiene la corrida.
KEYS = {
    'patients': ['subject_id'],
    'admissions': ['hadm_id'],
    'diagnoses_icd': ['hadm_id', 'seq_num'],
    'd_icd_diagnoses': ['icd_version', 'icd_code'],
    'labevents': [],  # Mediciones repetidas pueden ser legítimas.
    'd_labitems': ['itemid'],
}
TYPES = {
    'patients': {'subject_id': 'bigint', 'anchor_age': 'int', 'anchor_year': 'int'},
    'admissions': {'subject_id': 'bigint', 'hadm_id': 'bigint', 'admittime': 'timestamp',
                   'dischtime': 'timestamp', 'hospital_expire_flag': 'int'},
    'diagnoses_icd': {'subject_id': 'bigint', 'hadm_id': 'bigint', 'seq_num': 'int', 'icd_version': 'int'},
    'd_icd_diagnoses': {'icd_version': 'int'},
    'labevents': {'subject_id': 'bigint', 'hadm_id': 'bigint', 'itemid': 'bigint',
                  'charttime': 'timestamp', 'valuenum': 'double'},
    'd_labitems': {'itemid': 'bigint'},
}
TEXT = {'patients': ['gender'], 'admissions': [], 'diagnoses_icd': ['icd_code'],
        'd_icd_diagnoses': ['icd_code', 'long_title'], 'labevents': ['valueuom'], 'd_labitems': ['label']}


def clean_sis(frame, cut_date):
    require(frame, ['CODIGO_ANONIMIZADO', 'EDAD', 'SEXO', 'DEPARTAMENTO', 'CANT_ATENCIONES_HOSP'], 'SIS')
    if 'FECHA_CORTE' not in frame.columns:
        if not cut_date:
            raise ValueError('Falta FECHA_CORTE y falta la fecha verificada del corte')
        frame = frame.withColumn('FECHA_CORTE', F.lit(cut_date))
    frame = typed(frame, 'EDAD', 'int')
    date = F.trim('FECHA_CORTE')
    iso = (F.when(date.rlike('^[0-9]{8}$'), F.concat_ws('-', F.substring(date, 1, 4),
                                                        F.substring(date, 5, 2), F.substring(date, 7, 2)))
           .when(date.rlike('^[0-9]{4}-[0-9]{2}-[0-9]{2}$'), date))
    frame = (frame.withColumn('FECHA_CORTE_raw', frame.FECHA_CORTE)
             .withColumn('FECHA_CORTE', iso).withColumn('FECHA_CORTE', F.expr('try_cast(FECHA_CORTE as date)'))
             .withColumn('CODIGO_ANONIMIZADO', F.trim('CODIGO_ANONIMIZADO'))
             .withColumn('GRUPO_EDAD', age_group(F.col('EDAD')))
             .withColumn('SEXO_NORM', norm_sex(F.col('SEXO')))
             .withColumn('DEPARTAMENTO', F.when(F.length(F.trim('DEPARTAMENTO')) > 0,
                                                F.upper(F.trim('DEPARTAMENTO')))))
    for field in ('CANT_ATENCIONES', 'CANT_ATENCIONES_HOSP', 'DIAS_HOSP', 'VALOR_NETO', 'VALOR_NETO_HOSP'):
        if field in frame.columns:
            frame = typed(frame, field, 'double', nonnegative=field in ('CANT_ATENCIONES', 'CANT_ATENCIONES_HOSP', 'DIAS_HOSP'))
    for field in ('CON_DX_OBESIDAD', 'CON_DX_HIPERTENSION', 'CON_DX_SALUDMENTAL'):
        if field in frame.columns:
            frame = frame.withColumn(field, F.upper(F.trim(field)))
    valid = (F.length('CODIGO_ANONIMIZADO') > 0) & F.col('FECHA_CORTE').isNotNull() & F.col('EDAD').between(0, 120)
    return frame, valid


def clean_mimic(frame, table):
    require(frame, list(TYPES[table]) + TEXT[table], table)
    for field, kind in TYPES[table].items():
        frame = typed(frame, field, kind)
    if 'icd_code' in frame.columns:
        frame = frame.withColumn('icd_code', F.upper(F.trim('icd_code')))
    required = set(KEYS[table])
    if 'subject_id' in TYPES[table]:
        required.add('subject_id')
    if table == 'labevents':
        required.add('itemid')
    valid = reduce(lambda a, b: a & b, (F.col(k).isNotNull() for k in sorted(required)), F.lit(True))
    if table in ('diagnoses_icd', 'd_icd_diagnoses'):
        valid = valid & (F.length('icd_code') > 0) & F.col('icd_version').isin(9, 10)
    if table == 'admissions':
        valid = valid & (F.col('dischtime') >= F.col('admittime')) & F.col('hospital_expire_flag').isin(0, 1)
    return frame, valid


def publish(frame, valid, keys, root, table):
    checked = frame.withColumn('_valid', F.coalesce(valid, F.lit(False))).persist()
    try:
        counts = {r['_valid']: r['count'] for r in checked.groupBy('_valid').count().collect()}
        good = checked.filter('_valid').drop('_valid')
        if not counts.get(True):
            raise ValueError(f'{table}: sin filas válidas')
        expected = counts[True]
        if keys:
            good = good.distinct()
            expected = good.count()
            if good.groupBy(*keys).count().filter('count > 1').limit(1).count():
                raise ValueError(f'{table}: registros distintos con la misma clave')
        if counts.get(False):
            parquet(checked.filter('NOT _valid').drop('_valid'), root + '/_rechazados/' + table)
        target = root + '/' + table
        parquet(good, target)
        written = frame.sparkSession.read.parquet(target).count()
        duplicates = counts[True] - written
        if written != expected:
            raise RuntimeError(f'{table}: conteo de salida inesperado')
        return (table, sum(counts.values()), written, counts.get(False, 0), duplicates)
    finally:
        checked.unpersist()


def reference_counts(spark, root):
    """Cuenta referencias ausentes sin descartar registros de laboratorio."""
    relations = [
        ('admissions', 'patients', ['subject_id']),
        ('diagnoses_icd', 'admissions', ['subject_id', 'hadm_id']),
        ('diagnoses_icd', 'd_icd_diagnoses', ['icd_version', 'icd_code']),
        ('labevents', 'patients', ['subject_id']),
        ('labevents', 'admissions', ['subject_id', 'hadm_id']),
        ('labevents', 'd_labitems', ['itemid']),
    ]
    rows = []
    for child, parent, keys in relations:
        references = spark.read.parquet(root + '/' + child).select(*keys).dropna()
        parents = spark.read.parquet(root + '/' + parent).select(*keys)
        missing = references.join(parents, keys, 'left_anti').count()
        rows.append((child, parent, ','.join(keys), missing))
    return spark.createDataFrame(rows, ['tabla', 'referencia', 'clave', 'filas_sin_referencia'])


def run(spark, config):
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    sources, roots = config['sources'], config['silver']
    if set(sources['mimic']) != set(KEYS):
        raise ValueError('Se requieren las seis tablas MIMIC')
    metrics = []
    do_sis = config.get('new_sis', True)
    do_mimic = config.get('new_profiles', True)
    if do_sis:
        sis = csv_strings(spark, sources['sis'], config.get('sis_delimiter', ','), uppercase=True)
        frame, valid = clean_sis(sis, config.get('sis_cut_date'))
        if config.get('incremental'):
            cuts = frame.filter(valid).select('FECHA_CORTE').distinct().limit(2).collect()
            if len(cuts) != 1 or (config.get('sis_cut_date') and str(cuts[0][0]) != config['sis_cut_date']):
                raise ValueError('Cada ejecución incremental debe contener exactamente un corte SIS coherente')
        row = publish(frame, valid, ['CODIGO_ANONIMIZADO', 'FECHA_CORTE'], roots['sis'], 'afiliados')
        metrics.append(row)
        parquet(spark.createDataFrame([row], ['tabla','entrada','silver','rechazadas','duplicadas']), roots['sis']+'/_control/conteos')
    if do_mimic:
        rows = []
        for table, keys in KEYS.items():
            frame, valid = clean_mimic(csv_strings(spark, sources['mimic'][table], ','), table)
            rows.append(publish(frame, valid, keys, roots['mimic'], table))
        metrics.extend(rows)
        parquet(spark.createDataFrame(rows, ['tabla','entrada','silver','rechazadas','duplicadas']), roots['mimic']+'/_control/conteos')
        parquet(reference_counts(spark, roots['mimic']), roots['mimic']+'/_control/referencias')
    return metrics


if __name__ == '__main__':
    session, runtime = setup()
    try:
        run(session, runtime)
        print('SILVER_OK')
    finally:
        session.stop()

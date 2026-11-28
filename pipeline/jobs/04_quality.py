from common import execute, json_report
from pyspark.sql import functions as F


def run(spark, c):
    read = spark.read.parquet
    sis = read(c['silver']['sis'] + '/afiliados')
    gold = read(c['gold']['sis'] + '/afiliados_enriquecidos')
    profiles = read(c['gold']['mimic'] + '/metricas_perfil_mimic')
    keys = ['CODIGO_ANONIMIZADO', 'FECHA_CORTE']
    sk, gk = sis.select(*keys), gold.select(*keys)
    problems = {}
    problems['claves_perdidas_o_multiplicadas'] = sk.exceptAll(gk).count() + gk.exceptAll(sk).count()
    problems['claves_duplicadas'] = sk.groupBy(*keys).count().filter('count > 1').count()
    problems['demografia_invalida'] = sis.filter(
        'CODIGO_ANONIMIZADO IS NULL OR trim(CODIGO_ANONIMIZADO) = "" OR FECHA_CORTE IS NULL '
        'OR EDAD IS NULL OR EDAD NOT BETWEEN 0 AND 120').count()
    problems['perfil_invalido'] = profiles.filter(
        'NOT coalesce(n_pacientes_mimic >= 30 AND n_indice >= n_pacientes_mimic AND '
        'n_reingresos_30d BETWEEN 0 AND n_indice AND abs(tasa_reingreso_30d_mimic '
        '- n_reingresos_30d / n_indice) < 1e-10, false)').count()
    for domain, root in c['silver'].items():
        counts = read(root + '/_control/conteos')
        problems['conciliacion_' + domain] = counts.filter('entrada <> silver + rechazadas + duplicadas').count()
    refs = read(c['silver']['mimic'] + '/_control/referencias')
    missing = {r.tabla + '/' + r.referencia: r.filas_sin_referencia for r in refs.collect()}
    coverage = (gold.groupBy('FECHA_CORTE').agg(F.count('*').alias('n'),
                F.sum('sin_ref_mimic').alias('sin_ref')).orderBy('FECHA_CORTE').collect())
    problems['sin_datos_o_sin_cobertura'] = int(not coverage or all(r.sin_ref == r.n for r in coverage))
    report = {'run_id': c['run_id'], 'fallos': problems, 'referencias_ausentes': missing,
              'cobertura': [dict(corte=str(r.FECHA_CORTE), total=r.n, sin_referencia=r.sin_ref) for r in coverage],
              'estado': 'FALLO' if any(problems.values()) else 'OK'}
    json_report(spark, c['results']['metrics'] + '/calidad', report)
    if report['estado'] == 'FALLO':
        raise ValueError(f'Calidad: {problems}')
    return report


if __name__ == '__main__':
    execute(run)

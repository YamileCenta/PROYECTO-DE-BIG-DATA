"""Episodios índice diabéticos al alta y reingreso observado en el mismo hospital."""
from pyspark.sql import Window, functions as F
from common import age_group, norm_sex, parquet, require, execute


def run(spark, c):
    root = c['silver']['mimic']
    read = lambda table: spark.read.parquet(root + '/' + table)
    p = read('patients')
    require(p, ['anchor_year_group', 'dod'], 'patients v3.1')
    dx = read('diagnoses_icd').join(read('d_icd_diagnoses').select('icd_code', 'icd_version'),
                                    ['icd_code', 'icd_version'], 'left_semi')
    prefix = F.substring('icd_code', 1, 3)
    dm = dx.filter(((F.col('icd_version') == 9) & prefix.isin('249', '250')) |
                   ((F.col('icd_version') == 10) & prefix.isin('E08','E09','E10','E11','E13')))
    indices = dm.select('subject_id', 'hadm_id').distinct()
    # El retorno puede darse por cualquier causa, incluso sin código de diabetes.
    w = Window.partitionBy('subject_id').orderBy('admittime', 'hadm_id')
    a = (read('admissions').withColumn('next_start', F.lead('admittime').over(w))
         .withColumn('prev_end', F.max('dischtime').over(w.rowsBetween(Window.unboundedPreceding, -1)))
         .withColumn('prior_admissions', F.row_number().over(w) - 1)
         .join(indices, ['subject_id', 'hadm_id'], 'left_semi')
         .join(p.select('subject_id','anchor_year','anchor_year_group','gender','anchor_age','dod'),
               'subject_id', 'left')
         .withColumn('edad_aprox', F.col('anchor_age') + F.year('admittime') - F.col('anchor_year'))
         .withColumn('grupo_edad', age_group(F.col('edad_aprox')))
         .withColumn('sexo_norm', norm_sex(F.col('gender')))
         .withColumn('horizonte', F.expr('dischtime + INTERVAL 30 DAYS'))
         .withColumn('dias_estancia', (F.col('dischtime').cast('long') - F.col('admittime').cast('long')) / 86400)
         .withColumn('retorno', F.coalesce(F.col('next_start') <= F.col('horizonte'), F.lit(False))))
    # Regla conservadora por paciente: reservar un año adicional por el desplazamiento
    # dentro del año ancla. Aplicar a positivos y negativos antes de tomar la etiqueta.
    known_group = F.trim('anchor_year_group').isin(*[f'{y} - {y+2}' for y in range(2008, 2021, 3)])
    end_year = F.expr('try_cast(right(trim(anchor_year_group), 4) as int)')
    upper_year = end_year + F.year('horizonte') - F.col('anchor_year') + 1
    dod = F.expr('try_cast(dod as date)')
    reason = (F.when(F.col('hospital_expire_flag') != 0, 'muerte_al_alta')
              .when((F.col('prev_end') >= F.col('admittime')) |
                    (F.col('next_start') <= F.col('dischtime')), 'solapamiento_o_traslado')
              .when(F.col('grupo_edad').isNull() | F.col('sexo_norm').isNull(), 'demografia_incompleta')
              .when(~F.coalesce(known_group & (upper_year <= 2022), F.lit(False)), 'ventana_incierta')
              .when(F.col('dod').isNotNull() & dod.isNull(), 'fecha_muerte_invalida')
              .when((dod <= F.to_date('horizonte')) & ~F.col('retorno'), 'muerte_sin_reingreso')
              .otherwise('elegible'))
    a = a.withColumn('estado', reason)
    parquet(a.groupBy('estado').count(), root + '/seleccion_cohorte')
    eligible = (a.filter("estado = 'elegible'").select(
        'subject_id','hadm_id','admittime','dischtime','grupo_edad','sexo_norm','edad_aprox',
        'prior_admissions','dias_estancia',F.col('retorno').cast('int').alias('readmit30')))
    parquet(eligible, root + '/admissions_modelo')
    profiles = (read('admissions_modelo').groupBy('grupo_edad','sexo_norm')
                .agg(F.countDistinct('subject_id').alias('n_pacientes_mimic'), F.count('*').alias('n_indice'),
                     F.sum('readmit30').alias('n_reingresos_30d')).filter('n_pacientes_mimic >= 30')
                .withColumn('tasa_reingreso_30d_mimic', F.col('n_reingresos_30d') / F.col('n_indice')))
    parquet(profiles, c['gold']['mimic'] + '/metricas_perfil_mimic')


if __name__ == '__main__':
    execute(run)

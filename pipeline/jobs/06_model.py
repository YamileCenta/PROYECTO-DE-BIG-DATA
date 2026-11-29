"""Evaluación retrospectiva al alta. Todas las salidas permanecen en el dominio MIMIC."""
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from common import execute, json_report, parquet


def metrics(pred):
    counts = {(int(r.label), int(r.prediction)): r['count'] for r in pred.groupBy('label','prediction').count().collect()}
    tn, fp, fn, tp = (counts.get(key, 0) for key in ((0,0),(0,1),(1,0),(1,1)))
    n = tn + fp + fn + tp
    def ratio(a, b):
        return a / b if b else None
    stats = dict(n=n, tn=tn, tp=tp, fn=fn, fp=fp, prevalencia=(tp+fn)/n,
                 accuracy=(tn+tp)/n, precision=ratio(tp,tp+fp), recall=ratio(tp,tp+fn),
                 especificidad=ratio(tn,tn+fp), f1=ratio(2*tp,2*tp+fp+fn))
    for key, metric in [('pr_auc','areaUnderPR'), ('roc_auc','areaUnderROC')]:
        stats[key] = BinaryClassificationEvaluator(rawPredictionCol='score', metricName=metric).evaluate(pred)
    stats['brier'] = pred.select(F.avg((F.col('score') - F.col('label'))**2)).first()[0]
    return stats


def run(spark, c):
    root = c.get('model_root') or c['gold']['mimic']
    df = (spark.read.parquet(c['silver']['mimic'] + '/admissions_modelo')
          .withColumn('male', (F.col('sexo_norm') == 'M').cast('double'))
          .withColumn('label', F.col('readmit30').cast('double'))
          .withColumn('fold', F.pmod(F.xxhash64('subject_id'), F.lit(10)))
          .withColumn('split', F.when(F.col('fold') < 7, 'train').when(F.col('fold') == 7, 'valid').otherwise('test')))
    splits = {r.split: dict(filas=r.n, pacientes=r.p, positivos=r.pos) for r in df.groupBy('split').agg(
        F.count('*').alias('n'), F.countDistinct('subject_id').alias('p'), F.sum('readmit30').alias('pos')).collect()}
    if len(splits) != 3 or any(not 0 < s['positivos'] < s['filas'] for s in splits.values()):
        raise ValueError(f'Se requieren ambas clases en cada partición: {splits}')
    train, valid, test = [df.filter(F.col('split') == split) for split in ('train','valid','test')]
    basic = ['edad_aprox','prior_admissions','male']
    candidates = {'logistica_base': basic, 'logistica_estancia': basic + ['dias_estancia']}
    report = dict(run_id=c['run_id'], spark=spark.version, alcance='Reingreso MIMIC observado a 30 días',
                  split='pmod(xxhash64(subject_id), 10): 0-6 train, 7 valid, 8-9 test',
                  particiones=splits, variables=candidates, umbral=0.5, validacion={}, prueba={})
    models = {}
    def predict(model, data):
        return model.transform(data).withColumn('score', vector_to_array('probability')[1])
    for name, features in candidates.items():
        model = Pipeline(stages=[VectorAssembler(inputCols=features, outputCol='features'),
                     LogisticRegression(maxIter=60, regParam=0.01)]).fit(train)
        models[name] = model
        report['validacion'][name] = metrics(predict(model, valid))
    best = max(models, key=lambda name: report['validacion'][name]['pr_auc'])
    report['seleccion_por_pr_auc_validacion'] = best
    naive = test.withColumn('prediction', F.lit(0.0)).withColumn('score', F.lit(0.0))
    report['prueba']['siempre_sin_reingreso'] = metrics(naive)
    for name, model in models.items():
        pred = predict(model, test)
        report['prueba'][name] = metrics(pred)
        model.write().save(root + '/modelos/' + name)
        parquet(pred.select('subject_id','hadm_id','label','prediction','score'), root + '/predicciones/' + name)
        if name == best:
            parquet(pred.groupBy('grupo_edad','sexo_norm').agg(F.count('*').alias('n'),
                    F.avg('label').alias('observado'), F.avg('score').alias('prob_media')),
                    root + '/evaluacion_grupos')
    json_report(spark, root + '/evaluacion_modelo', report)
    return report


if __name__ == '__main__':
    execute(run)

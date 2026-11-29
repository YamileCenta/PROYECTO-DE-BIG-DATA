"""CSV ficticios hasta persistencia de predicciones y métricas. No usa AWS."""
import json
import sys
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from run_local import run


from examples.sinteticos import fixture


class TestIntegral(unittest.TestCase):
    def test_pipeline(self):
        spark = (SparkSession.builder.master('local[2]').appName('integral-sintetico')
                 .config('spark.ui.enabled','false').config('spark.sql.shuffle.partitions','2')
                 .config('spark.sql.ansi.enabled','true').getOrCreate())
        spark.sparkContext.setLogLevel('ERROR')
        try:
            with tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                result = run(spark, fixture(root), root)
                read = lambda path: spark.read.parquet((result / path).as_uri())
                def report(path):
                    return json.loads(next((result / path).glob('part-*')).read_text())
                index = read('silver/mimic/admissions_modelo')
                labels = {r.subject_id:r.readmit30 for r in index.collect()}
                self.assertEqual((labels[5], labels[1]), (1,0))  # 30 y 31 días
                for excluded in (2,179,180):
                    self.assertNotIn(excluded, labels)
                profile = read('gold/mimic/metricas_perfil_mimic').collect()
                self.assertEqual([r.sexo_norm for r in profile], ['M'])  # 29 mujeres
                terr = read('gold/sis/indicadores_departamento').orderBy('FECHA_CORTE').collect()
                self.assertEqual([(r.total_registros,r.con_dato_hosp,r.tasa_hospitalizacion) for r in terr],
                                 [(2,1,1.0),(1,1,0.0)])
                self.assertEqual(report('control/calidad')['estado'],'OK')
                m = report('gold/mimic/evaluacion_modelo')
                naive = m['prueba']['siempre_sin_reingreso']
                self.assertAlmostEqual(naive['accuracy'],1-naive['prevalencia'])
                self.assertEqual(naive['tp'],0)
                selection = {r.estado:r['count'] for r in read('silver/mimic/seleccion_cohorte').collect()}
                self.assertEqual(selection['muerte_al_alta'],1)
                self.assertEqual(selection['ventana_incierta'],1)
                self.assertGreater(selection['solapamiento_o_traslado'],0)
                self.assertEqual(sum(s['pacientes'] for s in m['particiones'].values()),len(labels))
                for name in m['variables']:
                    self.assertEqual(read('gold/mimic/predicciones/'+name).count(),naive['n'])
                self.assertTrue((result/'hospitalizacion_sis.html').is_file())
        finally:
            spark.stop()


if __name__ == '__main__':
    unittest.main()

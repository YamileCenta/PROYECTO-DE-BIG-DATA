"""Prueba independiente con CSV sintéticos y lectura real de Parquet."""
import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession

JOBS = Path(__file__).resolve().parents[1] / 'pipeline' / 'jobs'
sys.path.insert(0, str(JOBS))
spec = importlib.util.spec_from_file_location('silver_job', JOBS / '01_silver.py')
silver = importlib.util.module_from_spec(spec)
spec.loader.exec_module(silver)


class SilverLocal(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master('local[2]').appName('silver-sintetico')
                     .config('spark.ui.enabled', 'false').config('spark.sql.shuffle.partitions', '2')
                     .config('spark.sql.ansi.enabled', 'true').getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_local_pipeline(self):
        tables = {
            'patients': 'subject_id,anchor_age,anchor_year,gender\n1,45,2170,F',
            'admissions': 'subject_id,hadm_id,admittime,dischtime,hospital_expire_flag\n1,10,2170-01-01,2170-01-04,0\n1,11,error,2170-01-04,0',
            'diagnoses_icd': 'subject_id,hadm_id,seq_num,icd_code,icd_version\n1,10,1,0010,9',
            'd_icd_diagnoses': 'icd_code,icd_version,long_title\n0010,9,ejemplo',
            'labevents': 'subject_id,hadm_id,itemid,charttime,valuenum,valueuom\n1,,30,2170-01-02,9.4,U\n1,10,31,2170-01-03,error,U',
            'd_labitems': 'itemid,label\n30,ejemplo',
        }
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            inputs = {}
            for name, content in tables.items():
                path = root / (name + '.csv')
                path.write_text(content + '\n', encoding='utf-8')
                inputs[name] = str(path)
            sis = root / 'sis.csv'
            header = 'CODIGO_ANONIMIZADO;EDAD;SEXO;DEPARTAMENTO;CANT_ATENCIONES_HOSP;FECHA_CORTE;TIPO_DM'
            rows = ['A;45;Femenino;;-1;20260331;T2'] * 2 + [
                'B;17;X; costa ;1;2026-03-31;T1', ' ;45;F;X;1;20260331;T2',
                'C;error;F;X;0;20260331;T2', 'D;45;M;X;0;20260230;T2']
            sis.write_text('\n'.join([header] + rows) + '\n', encoding='utf-8')
            outputs = {k: str(root / k) for k in ('sis', 'mimic')}
            metrics = silver.run(self.spark, {'sources': {'sis': str(sis), 'mimic': inputs},
                                              'silver': outputs, 'sis_delimiter': ';'})
            self.assertEqual(metrics[0], ('afiliados', 6, 2, 3, 1))
            self.assertEqual(next(m for m in metrics if m[0] == 'admissions'), ('admissions', 2, 1, 1, 0))
            read = self.spark.read.parquet
            a, b = read(outputs['sis'] + '/afiliados').orderBy('CODIGO_ANONIMIZADO').collect()
            self.assertEqual((a.TIPO_DM, a.GRUPO_EDAD, a.SEXO_NORM, a.DEPARTAMENTO,
                              a.CANT_ATENCIONES_HOSP), ('T2', '45-64', 'F', None, None))
            self.assertEqual((b.GRUPO_EDAD, b.SEXO_NORM, b.DEPARTAMENTO), ('<18', None, 'COSTA'))
            self.assertEqual(read(outputs['mimic'] + '/diagnoses_icd').first().icd_code, '0010')
            labs = read(outputs['mimic'] + '/labevents')
            self.assertEqual(dict(labs.dtypes)['charttime'], 'timestamp')
            self.assertEqual(dict(labs.dtypes)['valuenum'], 'double')
            first, second = labs.orderBy('charttime').collect()
            self.assertEqual((first.hadm_id, first.valuenum, first.valueuom), (None, 9.4, 'U'))
            self.assertEqual((second.valuenum, second.valuenum_raw), (None, 'error'))
            refs = read(outputs['mimic'] + '/_control/referencias')
            orphan = refs.filter('filas_sin_referencia > 0').collect()
            self.assertEqual([(r.tabla, r.referencia, r.filas_sin_referencia) for r in orphan],
                             [('labevents', 'd_labitems', 1)])
            for row in metrics:
                self.assertEqual(row[1], sum(row[2:]))
            for domain, expected in [('sis', 1), ('mimic', 6)]:
                self.assertEqual(read(outputs[domain] + '/_control/conteos').count(), expected)

    def test_conflicting_keys(self):
        with tempfile.TemporaryDirectory() as tmp:
            frame = self.spark.createDataFrame([(1, 'A'), (1, 'B')], ['key', 'value'])
            with self.assertRaisesRegex(ValueError, 'misma clave'):
                silver.publish(frame, silver.F.lit(True), ['key'], tmp, 'conflict')
            self.assertFalse((Path(tmp) / 'conflict').exists())


if __name__ == '__main__':
    unittest.main()

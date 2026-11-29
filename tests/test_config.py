import json
import tempfile
import unittest
from pathlib import Path
from pipeline.config import MIMIC_TABLES, load_config, validate_inputs


class TestConfig(unittest.TestCase):
    def test_execution_account_and_schema(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'config.json'
            cfg = {'sis_file': 'sis.zip', 'mimic_archive': 'mimic.zip', 'region': 'us-east-2'}
            for invalid in ({}, {'expected_account_id': 123456789012},
                            {'expected_account_id': '123456789012', 'sis_cut_date': '2023-02-30'},
                            {'expected_account_id': '123456789012', 'unknown': True}):
                with self.subTest(invalid=invalid):
                    path.write_text(json.dumps({**cfg, **invalid}))
                    with self.assertRaises(ValueError):
                        load_config(path, require_account=True)
            path.write_text(json.dumps({**cfg, 'expected_account_id': '012345678901'}))
            self.assertEqual(load_config(path, require_account=True)['expected_account_id'], '012345678901')

    def test_portable_example_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'repo with spaces'
            (root / 'config').mkdir(parents=True)
            example = Path(__file__).resolve().parents[1] / 'config' / 'pipeline.example.json'
            path = root / 'config' / 'pipeline.json'
            path.write_text(example.read_text(encoding='utf-8'), encoding='utf-8')
            cfg = load_config(path)
            for key, relative in [('sis_file', 'data/sis/sis_diabetes_202303.zip'),
                                  ('mimic_archive', 'data/mimic/mimic_iv_3.1.zip')]:
                expected = root / relative
                self.assertEqual(Path(cfg[key]), expected.resolve())
                expected.parent.mkdir(parents=True, exist_ok=True)
                expected.touch()
            validate_inputs(cfg)

    def test_missing_files_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'config').mkdir()
            cfg = {'region':'us-east-2', 'sis_file':'data/sis.csv',
                   'mimic_files':{k:'data/'+k+'.csv.gz' for k in
                       ('patients','admissions','diagnoses_icd','d_icd_diagnoses','labevents','d_labitems')}}
            (root / 'config' / 'pipeline.json').write_text(json.dumps(cfg))
            result = load_config(root / 'config' / 'pipeline.json')
            with self.assertRaises(FileNotFoundError):
                validate_inputs(result)

    def test_s3_inputs_do_not_require_local_dataset_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'config').mkdir()
            cfg = {
                'region': 'us-east-2',
                'sis_s3_uri': 's3://project-sis-data/bronze/afiliados.csv',
                'mimic_s3_uris': {
                    table: f's3://project-mimic-data/bronze/{table}.csv.gz'
                    for table in MIMIC_TABLES
                },
            }
            path = root / 'config' / 'pipeline.json'
            path.write_text(json.dumps(cfg), encoding='utf-8')
            loaded = load_config(path)
            validate_inputs(loaded)
            self.assertIsNone(loaded['sis_file'])
            self.assertEqual(set(loaded['mimic_s3_uris']), set(MIMIC_TABLES))

    def test_s3_inputs_must_be_complete_and_csv_objects(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'config').mkdir()
            base = {
                'region': 'us-east-2',
                'sis_s3_uri': 's3://project-sis-data/bronze/afiliados.csv',
                'mimic_s3_uris': {
                    table: f's3://project-mimic-data/bronze/{table}.csv.gz'
                    for table in MIMIC_TABLES
                },
            }
            path = root / 'config' / 'pipeline.json'
            for invalid in (
                {**base, 'sis_file': 'local.csv'},
                {**base, 'mimic_s3_uris': {'patients': 's3://bucket/patients.csv.gz'}},
                {**base, 'sis_s3_uri': 's3://bucket/archive.zip'},
                {**base, 'sis_delimiter': ':'},
            ):
                with self.subTest(invalid=invalid):
                    path.write_text(json.dumps(invalid), encoding='utf-8')
                    with self.assertRaises(ValueError):
                        load_config(path)


if __name__ == '__main__':
    unittest.main()

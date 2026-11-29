import gzip
import json
import tempfile
import unittest
import zipfile
from pathlib import Path

from pipeline.archive import discover_mimic, discover_sis, validate_headers, validate_s3_sources
from pipeline.config import load_config, validate_inputs

HEADERS = {
    'patients': 'subject_id,anchor_age,anchor_year,gender',
    'admissions': 'subject_id,hadm_id,admittime,dischtime,hospital_expire_flag',
    'diagnoses_icd': 'subject_id,hadm_id,seq_num,icd_code,icd_version',
    'd_icd_diagnoses': 'icd_code,icd_version,long_title',
    'labevents': 'subject_id,hadm_id,itemid,charttime,valuenum,valueuom',
    'd_labitems': 'itemid,label',
}

class TestArchiveDiscovery(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root/'config').mkdir()
        self.sis = self.root/'Afiliados activos con DM 202303.zip'
        self.mimic = self.root/'physionet.org.zip'
        with zipfile.ZipFile(self.sis, 'w') as z:
            z.writestr('sis/afiliados.csv', 'CODIGO_ANONIMIZADO;EDAD;SEXO;DEPARTAMENTO;CANT_ATENCIONES_HOSP;FECHA_CORTE\na;33;M;LIMA;0;20230331\n')
        with zipfile.ZipFile(self.mimic, 'w') as z:
            z.writestr('physionet.org/files/mimiciv/3.1/icu/chartevents.csv.gz', gzip.compress(b'a,b\n'))
            for name, header in HEADERS.items():
                z.writestr(f'physionet.org/files/mimiciv/3.1/hosp/{name}.csv.gz', gzip.compress((header+'\n1,2\n').encode()))
        cfg = {'region':'us-east-2', 'sis_file':str(self.sis), 'mimic_archive':str(self.mimic),
               'max_emr_runtime_minutes':90}
        (self.root/'config'/'pipeline.json').write_text(json.dumps(cfg), encoding='utf-8')
        self.cfg = load_config(self.root/'config'/'pipeline.json')

    def tearDown(self):
        self.tmp.cleanup()

    def test_discovery(self):
        validate_inputs(self.cfg)
        self.assertEqual(len(discover_mimic(self.cfg['mimic_archive'])), 6)
        self.assertEqual(discover_sis(self.cfg['sis_file']).filename, 'sis/afiliados.csv')
        self.assertEqual(validate_headers(self.cfg)['sis_delimiter'], ';')

    def test_duplicate_version_requires_selection(self):
        with zipfile.ZipFile(self.mimic, 'a') as z:
            z.writestr('physionet.org/files/mimiciv/3.0/hosp/patients.csv.gz', gzip.compress(b'subject_id,anchor_age,anchor_year,gender\n'))
        with self.assertRaises(ValueError):
            discover_mimic(str(self.mimic))
        chosen = discover_mimic(str(self.mimic), version='3.1')
        self.assertEqual(len(chosen), 6)

    def test_mixed_versions(self):
        with zipfile.ZipFile(self.mimic, 'w') as archive:
            for table in HEADERS:
                version = '3.0' if table == 'admissions' else '3.1'
                archive.writestr(f'{version}/hosp/{table}.csv', HEADERS[table])
        with self.assertRaisesRegex(ValueError, 'mismo directorio'):
            discover_mimic(str(self.mimic))

    def test_duplicate_header(self):
        with zipfile.ZipFile(self.sis, 'w') as archive:
            archive.writestr('sis.csv', 'EDAD,edad')
        with self.assertRaisesRegex(ValueError, 'duplicadas'):
            validate_headers(self.cfg)

    def test_invalid_encoding(self):
        with zipfile.ZipFile(self.sis, 'w') as archive:
            archive.writestr('sis.csv', bytes([255, 254, 128]))
        with self.assertRaises(UnicodeDecodeError):
            validate_headers(self.cfg)

    def test_missing_sis_cut_date(self):
        with zipfile.ZipFile(self.sis, 'w') as z:
            z.writestr('afiliados.csv', 'CODIGO_ANONIMIZADO,EDAD,SEXO,DEPARTAMENTO,CANT_ATENCIONES_HOSP\n')
        with self.assertRaisesRegex(ValueError, 'FECHA_CORTE'):
            validate_headers(self.cfg)
        self.cfg['sis_cut_date'] = '2023-03-31'
        self.assertEqual(validate_headers(self.cfg)['sis_delimiter'], ',')

    def test_s3_source_validation_reads_metadata_without_fetching_contents(self):
        class S3Stub:
            def head_object(self, *, Bucket, Key):
                return {'ContentLength': 1024, 'ServerSideEncryption': 'AES256'}

        cfg = {
            'sis_s3_uri': 's3://project-sis/sis/afiliados.csv',
            'mimic_s3_uris': {
                table: f's3://project-mimic/mimic/{table}.csv.gz' for table in HEADERS
            },
        }
        validate_s3_sources(S3Stub(), cfg)

    def test_s3_sources_reject_empty_or_unencrypted_objects(self):
        cfg = {
            'sis_s3_uri': 's3://project-sis/sis/afiliados.csv',
            'mimic_s3_uris': {
                table: f's3://project-mimic/mimic/{table}.csv.gz' for table in HEADERS
            },
        }

        class S3Stub:
            def __init__(self, response):
                self.response = response

            def head_object(self, *, Bucket, Key):
                return self.response

        for response in ({'ContentLength': 0, 'ServerSideEncryption': 'AES256'},
                         {'ContentLength': 1024, 'ServerSideEncryption': 'aws:kms'}):
            with self.subTest(response=response):
                with self.assertRaises(ValueError):
                    validate_s3_sources(S3Stub(response), cfg)

if __name__ == '__main__':
    unittest.main()

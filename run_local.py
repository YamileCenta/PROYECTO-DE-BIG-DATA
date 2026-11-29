"""Ejecuta los seis trabajos en una sola sesión local, sin credenciales AWS."""
import argparse
import html
import importlib
import json
import shutil
import sys
import uuid
import zipfile
from pathlib import Path

from pipeline.archive import discover_mimic, discover_sis, validate_headers
from pipeline.config import load_config, validate_inputs

JOBS = Path(__file__).resolve().parent / 'pipeline' / 'jobs'
sys.path.insert(0, str(JOBS))


def copy_member(z, member, target):
    with z.open(member) as source, target.open('xb') as out:
        shutil.copyfileobj(source, out, length=1024*1024)
    return target.as_uri()


def sources(cfg, output):
    validate_inputs(cfg)
    check = validate_headers(cfg)
    staging = output / 'bronze'
    staging.mkdir()
    path = cfg['sis_file']
    member = discover_sis(path, cfg.get('sis_member'))
    if member:
        with zipfile.ZipFile(path) as z:
            sis = copy_member(z, member, staging / 'sis.csv')
    else:
        sis = Path(path).as_uri()
    if cfg.get('mimic_archive'):
        path = cfg['mimic_archive']
        members = discover_mimic(path, cfg.get('mimic_version'))
        with zipfile.ZipFile(path) as z:
            mimic = {k: copy_member(z, m, staging / (k + ('.csv.gz' if m.filename.lower().endswith('.gz') else '.csv')))
                     for k,m in members.items()}
    else:
        mimic = {k: Path(v).as_uri() for k,v in cfg['mimic_files'].items()}
    return {'sis':sis,'mimic':mimic}, check['sis_delimiter']


def chart(spark, config, output):
    rows = spark.read.parquet(config['gold']['sis'] + '/indicadores_departamento').orderBy(
        'FECHA_CORTE','DEPARTAMENTO').toLocalIterator()
    with (output / 'hospitalizacion_sis.html').open('w', encoding='utf8') as f:
        f.write('<meta charset="utf-8"><title>Hospitalización SIS</title><h1>Hospitalización SIS por corte y territorio</h1>'
                '<p>Proporción de registros con al menos una atención hospitalaria entre los que informan ese campo.</p>'
                '<table><tr><th>Corte<th>Departamento<th>Hospitalizados<th>Con dato<th>Sin dato<th>Tasa</tr>')
        for r in rows:
            rate = r.tasa_hospitalizacion
            bar = 'Sin denominador' if rate is None else f'<meter min="0" max="1" value="{rate}"></meter> {rate:.2%}'
            f.write(f'<tr><td>{r.FECHA_CORTE}<td>{html.escape(r.DEPARTAMENTO or "Sin territorio")}'
                    f'<td>{r.registros_hospitalizados}<td>{r.con_dato_hosp}<td>{r.sin_dato_hosp}<td>{bar}</tr>')
        f.write('</table>')


def run(spark, cfg, parent):
    output = Path(parent).resolve() / ('run-' + uuid.uuid4().hex)
    output.mkdir(parents=True)
    source, delimiter = sources(cfg, output)
    runtime = dict(run_id=output.name, sources=source, sis_delimiter=delimiter, sis_cut_date=cfg.get('sis_cut_date'),
                   results={'metrics': (output/'control').as_uri()})
    for stage in ['silver','gold']:
        runtime[stage] = {d: (output/stage/d).as_uri() for d in ['sis','mimic']}
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    for job in ['01_silver','02_profiles','03_gold','04_quality','05_eda','06_model']:
        print(job, flush=True)
        importlib.import_module(job).run(spark, runtime)
    chart(spark, runtime, output)
    print('Resultados:', output, flush=True)
    return output


if __name__ == '__main__':
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--config')
    mode.add_argument('--demo', action='store_true', help='Generar datos sintéticos locales')
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    session = SparkSession.builder.master('local[2]').appName('SIS-MIMIC-local').getOrCreate()
    try:
        if args.demo:
            from examples.sinteticos import fixture
            inputs = Path(args.output).resolve() / ('demo-' + uuid.uuid4().hex)
            inputs.mkdir(parents=True)
            config = fixture(inputs)
            session.conf.set('spark.sql.shuffle.partitions', '2')
        else:
            config = load_config(args.config)
            if config.get('sis_s3_uri'):
                raise ValueError('run_local.py solo admite fuentes locales; ejecuta main.py run para las fuentes privadas S3')
        run(session, config, args.output)
    finally:
        session.stop()

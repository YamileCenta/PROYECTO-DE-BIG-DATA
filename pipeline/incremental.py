"""Fuentes S3 existentes, caché MIMIC y commits inmutables de cortes SIS.
Los workflows deben serializar todas las operaciones sobre el mismo estado AWS.
No se publica información individual ni modelos MIMIC en Glue/Athena.
"""
import datetime as dt
import hashlib
import json
import time
from pathlib import Path
from botocore.exceptions import ClientError
from .config import split_s3
from .archive import _header_from_stream, _validate_mimic_table

TABLE = 'indicadores_departamento_historico'
COLUMNS = [('departamento','string'), ('total_registros','bigint'),
           ('con_dato_hosp','bigint'), ('registros_hospitalizados','bigint'),
           ('sin_dato_hosp','bigint'), ('tasa_hospitalizacion','double')]
MISSING = {'404','NoSuchKey','NotFound'}


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',',':')).encode()).hexdigest()


def read_json(s3, bucket, key):
    try:
        body = s3.get_object(Bucket=bucket, Key=key)['Body']
        try:
            return json.loads(body.read())
        finally:
            body.close()
    except ClientError as exc:
        if exc.response['Error']['Code'] in MISSING:
            return None
        raise


def put_json(s3, bucket, key, data, *, immutable=False):
    opts = {'IfNoneMatch':'*'} if immutable else {}
    s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(data, ensure_ascii=False, allow_nan=False).encode(),
                  ContentType='application/json', ServerSideEncryption='AES256', **opts)


def fingerprint(s3, uri, account):
    bucket, key = split_s3(uri)
    head = s3.head_object(Bucket=bucket, Key=key, ExpectedBucketOwner=account)
    if not head['ContentLength'] or not head.get('VersionId') or head['VersionId'] == 'null':
        raise ValueError('Objeto vacío o sin versión S3 válida: ' + uri)
    return {'uri':uri, 'version':head['VersionId'], 'etag':head['ETag'], 'bytes':head['ContentLength'],
            'sha256':head.get('Metadata',{}).get('sha256')}


def header(s3, identity, account):
    bucket, key = split_s3(identity['uri'])
    body = s3.get_object(Bucket=bucket, Key=key, VersionId=identity['version'], ExpectedBucketOwner=account)['Body']
    try:
        return _header_from_stream(body, key.lower().endswith('.gz'))
    finally:
        body.close()


def stage_sources(s3, cfg, buckets, upload_sources):
    """No vuelve a subir ni descargar fuentes remotas; lee cabeceras y fija identidad."""
    urls = ({'sis':cfg.get('sis_s3_uri'), 'mimic':cfg['mimic_s3_uris']}
            if cfg.get('mimic_s3_uris') else upload_sources(s3, cfg, buckets))
    account = cfg['expected_account_id']
    items = {'mimic': {}}
    seen = set()
    for name, uri in ([('sis',urls['sis'])] if urls.get('sis') else []) + list(urls['mimic'].items()):
        bucket, key = split_s3(uri)
        domain = 'sis' if name == 'sis' else 'mimic'
        if bucket != buckets[domain] or not key.startswith(('raw/','bronze/','uploads/')):
            raise ValueError(f'{name}: debe estar en el bucket {domain} y prefijo raw/, bronze/ o uploads/')
        if uri in seen:
            raise ValueError('No se admite reutilizar el mismo objeto para tablas distintas')
        seen.add(uri)
        ident = fingerprint(s3, uri, account)
        columns, delimiter = header(s3, ident, account)
        if domain == 'sis':
            needed = {'CODIGO_ANONIMIZADO','EDAD','SEXO','DEPARTAMENTO','CANT_ATENCIONES_HOSP'}
            cols = {v.upper() for v in columns}
            if not needed <= cols or ('FECHA_CORTE' not in cols and not cfg.get('sis_cut_date')):
                raise ValueError('SIS: cabecera incompleta o falta fecha de corte')
            if cfg.get('sis_delimiter') and cfg['sis_delimiter'] != delimiter:
                raise ValueError(f'Separador SIS configurado no coincide: detectado {delimiter!r}')
            cfg['sis_delimiter'] = delimiter
            items['sis'] = ident
        else:
            _validate_mimic_table(name, columns, delimiter)
            if name == 'patients' and not {'anchor_year_group','dod'} <= {x.lower() for x in columns}:
                raise ValueError('patients: faltan anchor_year_group o dod')
            items['mimic'][name] = ident
        print(f'Fuente {name} validada: {ident["bytes"]} bytes')
    return urls, items


def verify_sources(s3, runtime):
    ids = runtime['fingerprints']
    for old in list(ids['mimic'].values()) + ([ids['sis']] if 'sis' in ids else []):
        if fingerprint(s3, old['uri'], runtime['account']) != old:
            raise RuntimeError('Una fuente cambió durante la ejecución; no se publican resultados')


def code_version(names):
    root = Path(__file__).parent / 'jobs'
    return digest({n:hashlib.sha256((root/(n+'.py')).read_bytes()).hexdigest() for n in names})


def plan_run(s3, cfg, buckets, run_id, urls, fingerprints, mode='run'):
    artifact = buckets['artifacts']
    mv = digest({'sources':fingerprints['mimic'], 'code':code_version(['common','01_silver','02_profiles'])})
    mk = 'control/mimic/profiles/'+mv+'.json'
    profiles = read_json(s3, artifact, mk)
    model_version = digest({'profiles':mv, 'code':code_version(['common','06_model'])})
    model_key = 'control/mimic/models/'+model_version+'.json'
    model = read_json(s3, artifact, model_key)
    wants_sis = mode in ('run','process')
    wants_model = mode in ('run','train')
    if mode in ('process','train') and not profiles:
        raise RuntimeError('Primero prepara los perfiles MIMIC con catalog o run')
    if wants_sis and 'sis' not in fingerprints:
        raise ValueError('Se requiere una fuente SIS para esta operación')
    sv = digest({'source':fingerprints['sis'], 'date':cfg.get('sis_cut_date'),
                 'delimiter':cfg.get('sis_delimiter'), 'profiles':mv,
                 'code':code_version(['common','01_silver','03_gold','04_quality','05_eda'])}) if wants_sis else None
    # El mismo objeto/corte no se procesa otra vez, aunque se omita la fecha explícita.
    source_key = 'control/sis/sources/'+digest(fingerprints['sis'])+'.json' if wants_sis else None
    existing = read_json(s3, artifact, source_key) if source_key else None
    if wants_sis and not existing:
        for page in s3.get_paginator('list_objects_v2').paginate(Bucket=artifact, Prefix='control/sis/cuts/'):
            for obj in page.get('Contents', []):
                record = read_json(s3,artifact,obj['Key'])
                if record and record['source'] == fingerprints['sis']:
                    existing = record
                    break
            if existing: break
    requested = cfg.get('sis_cut_date')
    if wants_sis and requested:
        by_date = read_json(s3, artifact, f'control/sis/cuts/{requested}.json')
        if by_date and (by_date['source'] != fingerprints['sis'] or by_date['mimic_version'] != mv):
            raise ValueError('El corte ya existe con otra fuente o perfiles; no se sobrescribe')
        if by_date:
            existing = by_date
    if existing and (existing['mimic_version'] != mv or (requested and existing['cut'] != requested)):
        raise ValueError('Fuente ya procesada con otra versión o fecha; requiere migración explícita')
    new_sis = wants_sis and not existing
    new_profiles = not profiles and mode in ('run','catalog')
    new_model = wants_model and not model
    silver_m = profiles['silver'] if profiles else f's3://{buckets["mimic"]}/silver/runs/{run_id}'
    gold_m = profiles['gold'] if profiles else f's3://{buckets["mimic"]}/gold/runs/{run_id}'
    model_root = model['root'] if model else f's3://{buckets["mimic"]}/models/runs/{run_id}'
    runtime = dict(run_id=run_id, account=cfg['expected_account_id'], sources=urls, fingerprints=fingerprints,
        sis_cut_date=requested, sis_delimiter=cfg.get('sis_delimiter',','),
        silver={'sis':existing['silver'] if existing else f's3://{buckets["sis"]}/silver/runs/{run_id}', 'mimic':silver_m},
        gold={'sis':existing['gold'] if existing else f's3://{buckets["sis"]}/gold/runs/{run_id}', 'mimic':gold_m},
        results={'metrics':f's3://{buckets["mimic"]}/control/runs/{run_id}'},
        model_root=model_root, mimic_version=mv, model_version=model_version, sis_version=sv,
        profile_key=mk, model_key=model_key, source_key=source_key, existing_cut=existing,
        new_sis=new_sis, new_profiles=new_profiles, new_model=new_model,
        mode=mode, incremental=True, artifact_bucket=artifact)
    jobs = []
    if new_sis or new_profiles: jobs.append('01_silver')
    if new_profiles: jobs.append('02_profiles')
    if new_sis: jobs += ['03_gold','04_quality']
    if new_sis or new_profiles: jobs.append('05_eda')
    if new_model: jobs.append('06_model')
    return runtime, jobs


def save_state(s3, bucket, run_id, status, runtime):
    # Solo estado operacional, no filas, ni URI MIMIC o resultados clínicos.
    record = {'run_id':run_id, 'status':status, 'mode':runtime['mode'],
              'updated_at':dt.datetime.now(dt.timezone.utc).isoformat(),
              'cut':runtime.get('cut') or (runtime.get('existing_cut') or {}).get('cut') or runtime.get('sis_cut_date'),
              'stage':runtime.get('stage','validated'), 'stage_status':runtime.get('stage_status'),
              'athena_query_id':runtime.get('athena_query_id'),
              'mimic_version':runtime['mimic_version'], 'model_version':runtime['model_version'],
              'new_sis':runtime['new_sis'], 'new_profiles':runtime['new_profiles'], 'new_model':runtime['new_model']}
    put_json(s3,bucket,f'status/runs/{run_id}.json',record)


def read_report(s3, uri):
    bucket, key = split_s3(uri)
    parts = []
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=key.rstrip('/')+'/part-'):
        parts.extend(i['Key'] for i in page.get('Contents', []))
    if len(parts) != 1:
        raise RuntimeError('Se esperaba un reporte JSON de una sola parte')
    return read_json(s3,bucket,parts[0])


def finish_run(s3, artifact, runtime):
    verify_sources(s3, runtime)
    if runtime['new_profiles']:
        put_json(s3,artifact,runtime['profile_key'],{'version':runtime['mimic_version'],
                 'silver':runtime['silver']['mimic'],'gold':runtime['gold']['mimic']},immutable=True)
    if runtime['new_model']:
        put_json(s3,artifact,runtime['model_key'],{'version':runtime['model_version'],
                 'root':runtime['model_root']},immutable=True)

    if runtime['new_sis']:
        quality = read_report(s3,runtime['results']['metrics']+'/calidad')
        if not quality or quality['estado'] != 'OK' or len(quality['cobertura']) != 1:
            raise RuntimeError('Calidad fallida o más de un corte SIS')
        cut = quality['cobertura'][0]['corte']
        if runtime['sis_cut_date'] and cut != runtime['sis_cut_date']:
            raise RuntimeError('Fecha real del corte distinta de la fecha solicitada')
        key = f'control/sis/cuts/{cut}.json'
        if read_json(s3,artifact,key):
            raise RuntimeError('El corte ya fue registrado; no se reemplaza')
        record = dict(cut=cut, run_id=runtime['run_id'], source=runtime['fingerprints']['sis'],
                      mimic_version=runtime['mimic_version'], sis_version=runtime['sis_version'],
                      silver=runtime['silver']['sis'], gold=runtime['gold']['sis'])
        # El marcador por corte es la fuente de verdad; un índice por objeto acelera reintentos.
        put_json(s3,artifact,key,record,immutable=True)
        put_json(s3,artifact,runtime['source_key'],record)
        runtime['existing_cut'] = record
        runtime['cut'] = cut


def publish_catalog(glue, db, runtime):
    record = runtime.get('existing_cut')
    if not record:
        return
    location = record['gold']+'/publicacion/indicadores_departamento/'
    # La ubicación base es un prefijo vacío; solo se consultan particiones aprobadas.
    base = record['gold'].split('/gold/')[0]+'/catalog/indicadores_departamento/'
    storage = {'Columns':[{'Name':n,'Type':t} for n,t in COLUMNS], 'Location':base,
        'InputFormat':'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat',
        'OutputFormat':'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat',
        'SerdeInfo':{'SerializationLibrary':'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'}}
    table = {'Name':TABLE,'TableType':'EXTERNAL_TABLE','Parameters':{'classification':'parquet','EXTERNAL':'TRUE'},
             'StorageDescriptor':storage,'PartitionKeys':[{'Name':'fecha_corte','Type':'string'}]}
    try:
        current = glue.get_table(DatabaseName=db,Name=TABLE)['Table']
        if current.get('PartitionKeys') != table['PartitionKeys'] or [(c['Name'],c['Type']) for c in current['StorageDescriptor']['Columns']] != COLUMNS:
            raise RuntimeError('Esquema histórico Glue incompatible; no se reemplaza')
    except ClientError as exc:
        if exc.response['Error']['Code'] != 'EntityNotFoundException': raise
        glue.create_table(DatabaseName=db,TableInput=table)
    part = {'Values':[record['cut']], 'StorageDescriptor':{**storage,'Location':location},
            'Parameters':{'run_id':record['run_id']}}
    try:
        old = glue.get_partition(DatabaseName=db,TableName=TABLE,PartitionValues=part['Values'])['Partition']
        if old['StorageDescriptor']['Location'] != location:
            raise RuntimeError('La partición histórica apunta a otro resultado; no se sobrescribe')
    except ClientError as exc:
        if exc.response['Error']['Code'] != 'EntityNotFoundException': raise
        glue.create_partition(DatabaseName=db,TableName=TABLE,PartitionInput=part)
    print('Partición Glue disponible:',record['cut'])


def run_athena(athena, outputs, run_id, runtime=None):
    if runtime is not None and not runtime.get('existing_cut'):
        return None
    query = (f'SELECT fecha_corte, sum(total_registros) AS total_registros, '
             'sum(con_dato_hosp) AS con_dato_hosp, sum(registros_hospitalizados) AS hospitalizados, '
             'CAST(sum(registros_hospitalizados) AS DOUBLE)/nullif(sum(con_dato_hosp),0) AS tasa_hospitalizacion '
             f'FROM {TABLE} GROUP BY fecha_corte ORDER BY fecha_corte')
    q = athena.start_query_execution(QueryString=query, QueryExecutionContext={'Database':outputs['glue_database']},
        WorkGroup=outputs['athena_workgroup'], ClientRequestToken=digest({'run':run_id,'query':query}))['QueryExecutionId']
    deadline = time.monotonic()+300
    try:
        while time.monotonic() < deadline:
            info = athena.get_query_execution(QueryExecutionId=q)['QueryExecution']
            state = info['Status']['State']
            if state == 'SUCCEEDED':
                print('Athena KPI:',q,'bytes:',info.get('Statistics',{}).get('DataScannedInBytes'))
                return q
            if state in ('FAILED','CANCELLED'):
                raise RuntimeError('Consulta Athena '+state+': '+info['Status'].get('StateChangeReason',''))
            time.sleep(3)
        raise TimeoutError('Athena excedió cinco minutos')
    except BaseException:
        athena.stop_query_execution(QueryExecutionId=q)
        raise

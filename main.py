#!/usr/bin/env python3
"""Ejecutor académico SIS/MIMIC-IV: local -> Terraform -> S3 -> EMR -> Glue -> cleanup."""
import argparse
import datetime as dt
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from pipeline.config import load_config, validate_inputs
from pipeline.archive import inspect_sources, validate_headers, validate_s3_sources

ROOT = Path(__file__).resolve().parent


def confirm(message):
    print('\nATENCIÓN:', message)
    if input('Escribe SI (mayúsculas) para continuar: ').strip() != 'SI':
        raise RuntimeError('Operación cancelada por el usuario')


def local_preflight(cfg, require_files=True):
    if require_files:
        validate_inputs(cfg)
        manifest = inspect_sources(cfg)
        print('Fuentes locales detectadas (sin mostrar registros):')
        print(json.dumps(manifest, ensure_ascii=False, indent=2))
        headers = validate_headers(cfg)
        cfg['sis_delimiter'] = headers['sis_delimiter']
        print('Cabeceras verificadas: SIS (', len(headers['sis_columns']), 'columnas, separador', repr(headers['sis_delimiter']), '); MIMIC 6 tablas')
    if not shutil.which('terraform'):
        raise RuntimeError('Terraform no está disponible en PATH')
    if cfg['region'] != 'us-east-2':
        raise RuntimeError('La región configurada debe ser us-east-2')
    iac = ROOT / 'iac'
    if not (iac / 'versions.tf').exists():
        raise RuntimeError('No se encontró la carpeta iac/ junto a main.py')
    if not (iac / 'terraform.tfvars').exists():
        raise RuntimeError('Crea iac/terraform.tfvars a partir de terraform.tfvars.example y configura bucket_suffix')
    tfvars = (iac / 'terraform.tfvars').read_text(encoding='utf-8')
    if 'cambiar-por-identificador-unico' in tfvars:
        raise RuntimeError('Debes reemplazar el bucket_suffix de ejemplo en iac/terraform.tfvars')
    if 'enable_emr = true' in tfvars:
        print('ADVERTENCIA: terraform.tfvars habilita EMR; el ejecutor lo sobrescribe por fase.')
    print('Preflight local: OK')


def aws_preflight(cfg, approval=confirm):
    import boto3
    profile = cfg.get('aws_profile')
    if profile:
        os.environ['AWS_PROFILE'] = profile
    os.environ['AWS_DEFAULT_REGION'] = cfg['region']
    session = boto3.Session(profile_name=profile or None, region_name=cfg['region'])
    sts = session.client('sts')
    identity = sts.get_caller_identity()
    account, arn = identity['Account'], identity['Arn']
    print(f'AWS cuenta={account} región={cfg["region"]} identidad={arn}')
    if arn.endswith(':root'):
        raise RuntimeError('No utilices las credenciales de usuario raíz de AWS')
    if cfg.get('expected_account_id') and account != str(cfg['expected_account_id']):
        raise RuntimeError('Cuenta AWS distinta de expected_account_id; cancelado')
    approval('¿Confirmas que esta cuenta y este perfil pertenecen al equipo y están autorizados para el proyecto?')
    return session


def ensure_terraform_init():
    iac = ROOT / 'iac'
    state_bucket = os.environ.get('TF_STATE_BUCKET')
    if state_bucket or not (iac / '.terraform').exists():
        print('Inicializando Terraform en:', iac)
        args = ['terraform', 'init', '-input=false']
        if state_bucket:
            args.extend([
                '-backend-config=bucket=' + state_bucket,
                '-backend-config=key=' + os.environ.get('TF_STATE_KEY', 'sis-mimic/terraform.tfstate'),
                '-backend-config=region=' + os.environ.get('TF_STATE_REGION', 'us-east-2'),
                '-backend-config=encrypt=true',
                '-backend-config=use_lockfile=true',
            ])
        else:
            args.append('-backend=false')
        subprocess.run(args, cwd=iac, check=True)
    subprocess.run(['terraform', 'validate'], cwd=iac, check=True)


def register_glue(glue, db, sis_bucket, run_id):
    """Solo agregados por departamento; no publicar registros individuales."""
    table = 'indicadores_departamento'
    location = f's3://{sis_bucket}/gold/runs/{run_id}/indicadores_departamento/'
    columns = [{'Name': k, 'Type': v} for k, v in [
        ('DEPARTAMENTO', 'string'), ('total_registros', 'bigint'),
        ('con_dato_hosp', 'bigint'), ('registros_hospitalizados', 'bigint'),
        ('sin_dato_hosp', 'bigint'), ('sin_referencia_mimic', 'bigint'),
        ('tasa_hospitalizacion', 'double')]]
    inp = {'Name': table, 'TableType': 'EXTERNAL_TABLE',
           'Parameters': {'classification': 'parquet', 'EXTERNAL': 'TRUE'},
           'StorageDescriptor': {'Columns': columns, 'Location': location,
             'InputFormat': 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat',
             'OutputFormat': 'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat',
             'SerdeInfo': {'SerializationLibrary': 'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'}}}
    from botocore.exceptions import ClientError
    try:
        glue.get_table(DatabaseName=db, Name=table)
        glue.update_table(DatabaseName=db, TableInput=inp)
    except ClientError as e:
        if e.response['Error']['Code'] != 'EntityNotFoundException':
            raise
        glue.create_table(DatabaseName=db, TableInput=inp)
    print('Glue actualizado:', db + '.' + table)


def run_pipeline(cfg, acknowledged, approval=confirm):
    if not acknowledged:
        raise RuntimeError('Revisa autorización MIMIC y pasa --acknowledge-mimic-controls para permitir carga')
    from botocore.config import Config
    from pipeline.aws_ops import (terraform_apply, tf_output, upload_sources,
                                  upload_file, submit_steps, validate_bucket_protection)
    session = aws_preflight(cfg, approval)
    ensure_terraform_init()
    iac = ROOT / 'iac'
    run_id = dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    print('RUN_ID:', run_id)
    # Infraestructura persistente: no crear EMR ni NAT todavía.
    terraform_apply(iac, emr=False, approval=approval)
    outputs = tf_output(iac)
    buckets = outputs['s3_bucket_names']
    s3 = session.client('s3', config=Config(retries={'max_attempts': 8, 'mode': 'standard'}))
    validate_bucket_protection(s3, buckets['mimic'])
    print('IMPORTANTE: bloqueo público y cifrado no demuestran autorización ni aislamiento IAM.')
    approval('¿Revisaste los permisos efectivos IAM, acceso del rol EMR y condiciones de uso de MIMIC-IV?')
    if cfg.get('sis_s3_uri'):
        sis_bucket = cfg['sis_s3_uri'].split('/')[2]
        mimic_buckets = {uri.split('/')[2] for uri in cfg['mimic_s3_uris'].values()}
        if sis_bucket != buckets['sis'] or mimic_buckets != {buckets['mimic']}:
            raise RuntimeError('Las fuentes S3 deben estar en los buckets SIS y MIMIC de esta infraestructura')
        validate_s3_sources(s3, cfg)
        urls = {'sis': cfg['sis_s3_uri'], 'mimic': cfg['mimic_s3_uris']}
    else:
        urls = upload_sources(s3, cfg, buckets)
    artifacts = buckets['artifacts']
    runtime = {
        'run_id': run_id, 'sources': urls,
        'sis_cut_date': cfg.get('sis_cut_date'),
        'sis_delimiter': cfg.get('sis_delimiter', ','),
        'silver': {'sis': f's3://{buckets["sis"]}/silver/runs/{run_id}',
                   'mimic': f's3://{buckets["mimic"]}/silver/runs/{run_id}'},
        'gold': {'sis': f's3://{buckets["sis"]}/gold/runs/{run_id}',
                 'mimic': f's3://{buckets["mimic"]}/gold/runs/{run_id}'},
        'results': {'metrics': f's3://{artifacts}/results/runs/{run_id}'}}
    s3.put_object(Bucket=artifacts, Key=f'configs/{run_id}.json',
                  Body=json.dumps(runtime, ensure_ascii=False).encode('utf-8'),
                  ServerSideEncryption='AES256')
    job_names = ['01_silver', '02_profiles', '03_gold', '04_quality', '05_eda', '06_model']
    for name in [*job_names, 'common']:
        upload_file(s3, ROOT / 'pipeline' / 'jobs' / (name + '.py'),
                    artifacts, f'scripts/{run_id}/{name}.py')
    emr_attempted = False
    result = 'FAILED'
    start = time.monotonic()
    try:
        approval('¿Autorizar EMR (1 nodo principal + 2 trabajadores) y NAT Gateway con cargos, sin límite monetario automático?')
        emr_attempted = True
        terraform_apply(iac, emr=True, approval=approval)
        cluster_id = tf_output(iac).get('emr_cluster_id')
        if not cluster_id:
            raise RuntimeError('Terraform no devolvió el identificador de EMR')
        emr = session.client('emr')
        deadline = time.monotonic() + cfg['max_emr_runtime_minutes'] * 60
        print('Esperando EMR:', cluster_id)
        while True:
            if time.monotonic() > deadline:
                raise TimeoutError('EMR excedió el tiempo máximo; se iniciará limpieza')
            state = emr.describe_cluster(ClusterId=cluster_id)['Cluster']['Status']['State']
            if state in ('WAITING', 'RUNNING'):
                break
            if state in ('TERMINATED', 'TERMINATED_WITH_ERRORS', 'TERMINATING'):
                raise RuntimeError('EMR no inició: ' + state)
            time.sleep(20)
        submit_steps(emr, cluster_id, artifacts, run_id, job_names, deadline=deadline)
        register_glue(session.client('glue'), outputs['glue_database'], buckets['sis'], run_id)
        result = 'SUCCESS'
        print('PROCESAMIENTO COMPLETADO:', run_id)
        print('Gold SIS:', runtime['gold']['sis'])
    finally:
        if emr_attempted:
            print('\nLIMPIEZA AUTOMÁTICA: plan limitado a EMR y recursos NAT temporales.')
            try:
                terraform_apply(iac, emr=False, approval=approval, allow_emr_destroy=True,
                                automatic_cleanup=True)
                print('Limpieza Terraform completada; verifica consola AWS y facturación.')
            except BaseException as exc:
                print('ALERTA CRÍTICA: no se pudo confirmar la eliminación de EMR/NAT:', exc,
                      file=sys.stderr)
                print('Revisa EMR, EC2, NAT Gateway y EIP en us-east-2 INMEDIATAMENTE.', file=sys.stderr)
                raise
        print(f'Estado de ejecución: {result}; tiempo transcurrido {int(time.monotonic()-start)} s')


def main():
    parser = argparse.ArgumentParser(description='Pipeline SIS-MIMIC-IV en AWS')
    parser.add_argument('command', choices=['inspect', 'check', 'preflight', 'run'])
    parser.add_argument('--config', default='config/pipeline.json')
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--acknowledge-mimic-controls', action='store_true')
    parser.add_argument('--non-interactive', action='store_true',
                        help='Permite ejecución CI solo con todas las aprobaciones explícitas')
    parser.add_argument('--approve-account', action='store_true')
    parser.add_argument('--approve-terraform-changes', action='store_true')
    parser.add_argument('--approve-cloud-costs', action='store_true')
    args = parser.parse_args()
    config_path = Path(args.config)
    if not config_path.is_absolute():
        config_path = ROOT / config_path
    cfg = load_config(config_path, require_account=args.command == "run" and not args.dry_run)
    validate_inputs(cfg)
    if args.command == 'inspect':
        print(json.dumps(inspect_sources(cfg), ensure_ascii=False, indent=2))
        return
    local_preflight(cfg, require_files=not bool(cfg.get('sis_s3_uri')))
    if args.command == 'check':
        if cfg.get('sis_s3_uri'):
            print('CHECK OK: configuración S3 válida localmente; objetos y cabeceras no se consultaron (sin AWS).')
            return
        print('CHECK OK: rutas y miembros ZIP identificados. AWS no fue consultado.')
        return
    if args.dry_run:
        print('DRY RUN: Terraform base -> carga selectiva S3 -> EMR/NAT temporal -> jobs Spark -> Glue -> limpieza EMR/NAT')
        print('No se han creado ni modificado recursos AWS.')
        return
    if args.command == 'preflight':
        aws_preflight(cfg)
        print('Identidad AWS comprobada; no se han creado recursos.')
        return
    approvals = (args.acknowledge_mimic_controls, args.approve_account,
                 args.approve_terraform_changes, args.approve_cloud_costs)
    if args.non_interactive and not all(approvals):
        raise RuntimeError('CI requiere aprobar explícitamente cuenta AWS, cambios Terraform, costos y controles MIMIC')
    approval = (lambda message: print('Aprobación registrada mediante el entorno protegido de GitHub:', message)) \
        if args.non_interactive else confirm
    run_pipeline(cfg, args.acknowledge_mimic_controls, approval)


if __name__ == '__main__':
    try:
        main()
    except (Exception, KeyboardInterrupt) as exc:
        print('ERROR:', exc, file=sys.stderr)
        sys.exit(1)

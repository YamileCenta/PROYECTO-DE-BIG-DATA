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
import uuid
from pathlib import Path

from pipeline.config import load_config, validate_inputs
from pipeline.archive import inspect_sources, validate_headers

ROOT = Path(__file__).resolve().parent


APPROVALS = None

def confirm(message):
    if APPROVALS is not None:
        print("Autorización explícita CLI:", message)
        return
    print('\nATENCIÓN:', message)
    if input('Escribe SI (mayúsculas) para continuar: ').strip() != 'SI':
        raise RuntimeError('Operación cancelada por el usuario')


def local_preflight(cfg, require_files=True):
    if require_files and not cfg.get("mimic_s3_uris"):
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


def aws_preflight(cfg):
    import boto3
    profile = cfg.get('aws_profile')
    if profile:
        os.environ['AWS_PROFILE'] = profile
    else:
        os.environ.pop('AWS_PROFILE', None)
        os.environ.pop('AWS_DEFAULT_PROFILE', None)
    os.environ['AWS_DEFAULT_REGION'] = cfg['region']
    os.environ['TF_VAR_aws_region'] = cfg['region']
    if cfg.get('expected_account_id'):
        os.environ['TF_VAR_expected_account_id'] = cfg['expected_account_id']
    session = boto3.Session(profile_name=profile or None, region_name=cfg['region'])
    sts = session.client('sts')
    identity = sts.get_caller_identity()
    account, arn = identity['Account'], identity['Arn']
    print(f'AWS cuenta={account} región={cfg["region"]} identidad={arn}')
    if arn.endswith(':root'):
        raise RuntimeError('No utilices las credenciales de usuario raíz de AWS')
    if cfg.get('expected_account_id') and account != str(cfg['expected_account_id']):
        raise RuntimeError('Cuenta AWS distinta de expected_account_id; cancelado')
    confirm('¿Confirmas que esta cuenta y este perfil pertenecen al equipo y están autorizados para el proyecto?')
    return session


def ensure_terraform_init():
    iac = ROOT / 'iac'
    if not (iac / '.terraform').exists():
        bucket = os.environ.get('TF_STATE_BUCKET')
        if not bucket:
            raise RuntimeError('Inicializa backend S3 con TF_STATE_BUCKET y TF_STATE_KEY antes de ejecutar')
        subprocess.run(['terraform', 'init', '-input=false', '-backend-config=bucket='+bucket, '-backend-config=key='+os.environ.get('TF_STATE_KEY','sis-mimic/terraform.tfstate'), '-backend-config=region=us-east-2', '-backend-config=encrypt=true', '-backend-config=use_lockfile=true'], cwd=iac, check=True)
    subprocess.run(['terraform', 'validate'], cwd=iac, check=True)


def run_pipeline(cfg, acknowledged, mode="run", run_lookup=None):
    if not acknowledged:
        raise RuntimeError('Revisa autorización MIMIC y pasa --acknowledge-mimic-controls para permitir carga')
    from botocore.config import Config
    from pipeline.aws_ops import (terraform_apply, tf_output, upload_sources,
                                  upload_file, submit_steps, validate_bucket_protection)
    session = aws_preflight(cfg)
    ensure_terraform_init()
    iac = ROOT / 'iac'
    run_id = dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:12]
    print('RUN_ID:', run_id)
    # Infraestructura persistente: no crear EMR ni NAT todavía.
    outputs = tf_output(iac)
    if not outputs.get('s3_bucket_names'):
        raise RuntimeError('Ejecuta primero bootstrap de infraestructura')
    if outputs.get('aws_account_id') != cfg['expected_account_id']:
        raise RuntimeError('El estado Terraform pertenece a otra cuenta o requiere bootstrap actualizado')
    if mode not in ('status','validate','publish') and outputs.get('emr_cluster_id'):
        raise RuntimeError('Existe EMR previo; revisar y limpiar antes de continuar')
    buckets = outputs['s3_bucket_names']
    s3 = session.client('s3', config=Config(retries={'max_attempts': 8, 'mode': 'standard'}))
    from pipeline.incremental import (stage_sources, plan_run, save_state, finish_run,
                                      publish_catalog, run_athena, read_json, verify_sources)
    artifacts = buckets['artifacts']
    if mode == 'status':
        if not run_lookup or not __import__('re').fullmatch(r'[A-Za-z0-9-]+',run_lookup):
            raise ValueError('status requiere --run-id')
        state = read_json(s3, artifacts, f'status/runs/{run_lookup}.json')
        if not state: raise ValueError('Ejecución no encontrada')
        print(json.dumps(state, ensure_ascii=False, indent=2))
        return
    if mode == 'publish':
        cut = cfg.get('sis_cut_date')
        if not cut: raise ValueError('publish requiere sis_cut_date')
        record = read_json(s3,artifacts,f'control/sis/cuts/{cut}.json')
        if not record: raise ValueError('Corte todavía no procesado')
        confirm('¿Autorizar publicación Glue y consulta Athena?')
        publish_catalog(session.client('glue'), outputs['glue_database'], {'existing_cut':record})
        run_athena(session.client('athena'), outputs, run_id, {'existing_cut':record})
        return
    for domain in ('sis','mimic','artifacts'):
        validate_bucket_protection(s3, buckets[domain])
    confirm('¿Revisaste los permisos efectivos IAM, acceso del rol EMR y condiciones de uso de MIMIC-IV?')
    if mode == 'validate' and not cfg.get('mimic_s3_uris'):
        raise ValueError('validate remoto requiere fuentes S3; para ZIP locales usa inspect/check')
    if mode in ('catalog','train') and cfg.get('mimic_s3_uris'):
        cfg = dict(cfg, sis_s3_uri=None)
    urls, fingerprints = stage_sources(s3, cfg, buckets, upload_sources)
    if mode == 'validate':
        print('VALIDACIÓN S3 COMPLETADA; no se creó EMR')
        return
    runtime, job_names = plan_run(s3, cfg, buckets, run_id, urls, fingerprints, mode=mode)
    save_state(s3, artifacts, run_id, 'RUNNING', runtime)
    emr_attempted = False
    result = 'FAILED'
    start = time.monotonic()
    try:
        if not job_names:
            verify_sources(s3, runtime)
            publish_catalog(session.client('glue'), outputs['glue_database'], runtime)
            runtime['athena_query_id'] = run_athena(session.client('athena'), outputs, run_id, runtime)
            result = 'SUCCESS'
            print('Resultados reutilizados; no se creó EMR.')
            return
        s3.put_object(Bucket=artifacts, Key=f'configs/{run_id}.json', Body=json.dumps(runtime, ensure_ascii=False).encode(), ServerSideEncryption='AES256')
        for name in [*job_names, 'common']:
            upload_file(s3, ROOT/'pipeline'/'jobs'/(name+'.py'), artifacts, f'scripts/{run_id}/{name}.py')
        confirm('¿Autorizar EMR (1 nodo principal + 2 trabajadores) y NAT Gateway con cargos, sin límite monetario automático?')
        emr_attempted = True
        terraform_apply(iac, emr=True, approval=confirm)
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
        def progress(stage, status):
            runtime.update(stage=stage, stage_status=status)
            save_state(s3, artifacts, run_id, 'RUNNING', runtime)
        submit_steps(emr, cluster_id, artifacts, run_id, job_names, deadline=deadline, on_progress=progress)
        progress('publish', 'RUNNING')
        finish_run(s3, artifacts, runtime)
        publish_catalog(session.client('glue'), outputs['glue_database'], runtime)
        runtime['athena_query_id'] = run_athena(session.client('athena'), outputs, run_id, runtime)
        runtime.update(stage='publish', stage_status='COMPLETED')
        result = 'SUCCESS'
        print('PROCESAMIENTO COMPLETADO:', run_id)
        print('Gold SIS:', runtime['gold']['sis'])
    finally:
        if emr_attempted:
            print('\nLIMPIEZA AUTOMÁTICA: plan limitado a EMR y recursos NAT temporales.')
            try:
                terraform_apply(iac, emr=False, approval=confirm, allow_emr_destroy=True,
                                automatic_cleanup=True)
                print('Limpieza Terraform completada; verifica consola AWS y facturación.')
            except BaseException as exc:
                print('ALERTA CRÍTICA: no se pudo confirmar la eliminación de EMR/NAT:', exc,
                      file=sys.stderr)
                print('Revisa EMR, EC2, NAT Gateway y EIP en us-east-2 INMEDIATAMENTE.', file=sys.stderr)
                save_state(s3, artifacts, run_id, 'CLEANUP_FAILED', runtime)
                raise
        save_state(s3, artifacts, run_id, result, runtime)
        print(f'Estado de ejecución: {result}; tiempo transcurrido {int(time.monotonic()-start)} s')


def main():
    parser = argparse.ArgumentParser(description='Pipeline SIS-MIMIC-IV en AWS')
    parser.add_argument('command', choices=['inspect','check','preflight','validate','catalog','train','process','publish','status','run'])
    parser.add_argument('--run-id')
    parser.add_argument('--config', default='config/pipeline.json')
    parser.add_argument('--non-interactive', action='store_true')
    parser.add_argument('--approve-account', action='store_true')
    parser.add_argument('--approve-terraform-changes', action='store_true')
    parser.add_argument('--approve-cloud-costs', action='store_true')
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--acknowledge-mimic-controls', action='store_true')
    args = parser.parse_args()
    global APPROVALS
    if args.non_interactive and not args.dry_run:
        if not all((args.approve_account, args.approve_terraform_changes, args.approve_cloud_costs, args.acknowledge_mimic_controls)):
            parser.error('Modo no interactivo requiere las cuatro aprobaciones explícitas')
        APPROVALS = True
    config_path = Path(args.config)
    if not config_path.is_absolute():
        config_path = ROOT / config_path
    cfg = load_config(config_path, require_account=args.command in ("run","catalog","train","process","validate","publish","status") and not args.dry_run)
    if args.command not in ("publish","status"):
        validate_inputs(cfg)
    if args.command == 'inspect':
        if cfg.get('mimic_s3_uris'):
            print('Fuentes S3 configuradas; inspect no consulta AWS.')
            return
        print(json.dumps(inspect_sources(cfg), ensure_ascii=False, indent=2))
        return
    local_preflight(cfg, require_files=args.command not in ("publish","status"))
    if args.command == 'check':
        print('CHECK OK: configuración local validada. AWS no fue consultado.')
        return
    if args.dry_run:
        print('DRY RUN: bootstrap previo -> fuentes S3 o carga local -> EMR/NAT temporal si hay trabajo -> Glue/Athena -> limpieza EMR/NAT')
        print('No se han creado ni modificado recursos AWS.')
        return
    if args.command == 'preflight':
        aws_preflight(cfg)
        print('Identidad AWS comprobada; no se han creado recursos.')
        return
    run_pipeline(cfg, args.acknowledge_mimic_controls, args.command, args.run_id)


if __name__ == '__main__':
    try:
        main()
    except (Exception, KeyboardInterrupt) as exc:
        print('ERROR:', exc, file=sys.stderr)
        sys.exit(1)

"""Operaciones de AWS. Nunca imprime contenido clínico ni credenciales."""
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
import time
import zipfile
from botocore.exceptions import ClientError
from pathlib import Path


def run_cmd(args, cwd=None, capture=True):
    result = subprocess.run(args, cwd=cwd, text=True, capture_output=capture, check=False)
    if result.returncode:
        raise RuntimeError(f'Falló comando {args[0]} (código {result.returncode}):\n{result.stderr[-3000:]}')
    return result.stdout if capture else ''


def tf_output(iac):
    return {k: v['value'] for k, v in json.loads(run_cmd(['terraform', 'output', '-json'], cwd=iac)).items()}


def terraform_apply(iac, emr, approval, allow_emr_destroy=False, automatic_cleanup=False):
    """Plan guardado + revisión de destrucciones; no acepta destrucciones no previstas."""
    if not shutil.which('terraform'):
        raise RuntimeError('Terraform no está instalado/en PATH')
    with tempfile.TemporaryDirectory(prefix='sis-tf-') as tmp:
        plan_file = str(Path(tmp) / 'apply.tfplan')
        opts = ['-var=enable_emr=' + str(emr).lower(), '-var=enable_quicksight=false']
        run_cmd(['terraform', 'plan', '-input=false', '-out=' + plan_file, *opts], cwd=iac)
        plan = json.loads(run_cmd(['terraform', 'show', '-json', plan_file], cwd=iac))
        changes = plan.get('resource_changes', [])
        creates = [r['address'] for r in changes if 'create' in r['change']['actions']]
        deletes = [r['address'] for r in changes if 'delete' in r['change']['actions']]
        print(f'Terraform: {len(creates)} creaciones, {len(deletes)} eliminaciones; EMR={emr}')
        for a in creates: print('  +', a)
        for a in deletes: print('  -', a)
        allowed = ('aws_emr_cluster.spark', 'aws_nat_gateway.emr', 'aws_eip.nat',
                   'aws_route.private_outbound', 'aws_route_table.public',
                   'aws_route_table_association.public', 'aws_subnet.public',
                   'aws_internet_gateway.emr', 'aws_security_group.emr_service_access')
        mutating = [r['address'] for r in changes if any(x in r['change']['actions'] for x in ('create','update','delete'))]
        if any(not (a in allowed or a.split('[')[0] in allowed) for a in mutating):
            raise RuntimeError('Plan modifica infraestructura persistente; ejecuta bootstrap separado')
        if deletes and (emr or not allow_emr_destroy):
            raise RuntimeError('Plan contiene eliminaciones no permitidas')
        if allow_emr_destroy and creates:
            raise RuntimeError('Cleanup propone crear recursos; revisar manualmente')
        if creates or deletes or any(r['change']['actions'] != ['no-op'] for r in changes):
            if not (automatic_cleanup and allow_emr_destroy and deletes and not creates):
                approval(f'¿Aplicar este plan de Terraform (EMR={emr})?')
            run_cmd(['terraform', 'apply', '-input=false', '-auto-approve', plan_file], cwd=iac)
        else:
            print('Terraform: sin cambios')


def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def upload_file(s3, path, bucket, key):
    digest = sha256(path)
    try:
        obj = s3.head_object(Bucket=bucket, Key=key)
        if obj.get('Metadata', {}).get('sha256') == digest:
            print('Ya existe, se omite:', key)
            return
        raise RuntimeError('Objeto existente con hash distinto; no sobrescribir: ' + key)
    except ClientError as e:
        if e.response['Error']['Code'] not in ('404', 'NoSuchKey', 'NotFound'):
            raise
    s3.upload_file(str(path), bucket, key, ExtraArgs={'Metadata': {'sha256': digest}, 'ServerSideEncryption': 'AES256'})
    print('Subido:', key)


def _hash_stream(stream):
    h = hashlib.sha256()
    for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b''):
        h.update(chunk)
    return h.hexdigest()


def _upload_zip_member(s3, archive_path, info, bucket, prefix, name):
    """Extrae solo el miembro requerido en streaming hacia S3, sin copiarlo al disco."""
    with zipfile.ZipFile(archive_path) as z:
        with z.open(info) as stream:
            digest = _hash_stream(stream)
        key = f'{prefix}/{digest[:20]}/{name}'
        try:
            head = s3.head_object(Bucket=bucket, Key=key)
            if head.get('Metadata', {}).get('sha256') == digest:
                print('Ya existe, se omite:', key)
                return f's3://{bucket}/{key}'
            raise RuntimeError('Colisión de objeto S3, no sobrescribir: ' + key)
        except ClientError as e:
            if e.response['Error']['Code'] not in ('404', 'NoSuchKey', 'NotFound'):
                raise
        with z.open(info) as stream:
            s3.upload_fileobj(stream, bucket, key,
                              ExtraArgs={'Metadata': {'sha256': digest}, 'ServerSideEncryption': 'AES256'})
        print('Subido miembro ZIP:', key)
        return f's3://{bucket}/{key}'


def upload_sources(s3, cfg, buckets):
    """SIS ZIP/CSV y 6 tablas MIMIC dentro de ZIP grande, sin subir el ZIP MIMIC entero."""
    from .archive import discover_mimic, discover_sis
    sis_path = Path(cfg['sis_file'])
    if sis_path.suffix.lower() == '.zip':
        info = discover_sis(str(sis_path), cfg.get('sis_member'))
        sis_uri = _upload_zip_member(s3, sis_path, info, buckets['sis'], 'bronze/sis/versions', 'afiliados.csv')
        # Conservar el ZIP original SIS (dataset público) para trazabilidad.
        original_digest = sha256(sis_path)
        upload_file(s3, sis_path, buckets['sis'], f'bronze/sis/original/{original_digest[:20]}/{sis_path.name}')
    else:
        digest = sha256(sis_path)
        key = f'bronze/sis/versions/{digest[:20]}/afiliados.csv'
        upload_file(s3, sis_path, buckets['sis'], key)
        sis_uri = f's3://{buckets["sis"]}/{key}'

    urls = {'sis': sis_uri, 'mimic': {}}
    if cfg.get('mimic_archive'):
        chosen = discover_mimic(cfg['mimic_archive'], cfg.get('mimic_version'))
        for table, info in chosen.items():
            suffix = '.csv.gz' if info.filename.lower().endswith('.csv.gz') else '.csv'
            urls['mimic'][table] = _upload_zip_member(
                s3, cfg['mimic_archive'], info, buckets['mimic'],
                f'bronze/mimic/hosp/{table}/versions', table + suffix)
    else:
        for table, path in cfg['mimic_files'].items():
            p = Path(path)
            digest = sha256(p)
            key = f'bronze/mimic/hosp/{table}/versions/{digest[:20]}/{p.name}'
            upload_file(s3, p, buckets['mimic'], key)
            urls['mimic'][table] = f's3://{buckets["mimic"]}/{key}'
    return urls


def validate_bucket_protection(s3, bucket):
    """Controles mínimos, NO sustituyen revisión de permisos IAM ni licencia MIMIC."""
    pab = s3.get_public_access_block(Bucket=bucket)['PublicAccessBlockConfiguration']
    required = ('BlockPublicAcls', 'IgnorePublicAcls', 'BlockPublicPolicy', 'RestrictPublicBuckets')
    if not all(pab.get(k) for k in required):
        raise RuntimeError('MIMIC: faltan controles S3 Block Public Access')
    rules = s3.get_bucket_encryption(Bucket=bucket)['ServerSideEncryptionConfiguration']['Rules']
    if not rules:
        raise RuntimeError('MIMIC: bucket sin cifrado predeterminado')
    print('MIMIC: controles mínimos S3 (cifrado y bloqueo público) verificados; IAM pendiente de revisión humana')

def submit_steps(emr, cluster_id, artifact_bucket, run_id, names, deadline=None, on_progress=None):
    steps = []
    for name in names:
        steps.append({'Name': f'{run_id}-{name}', 'ActionOnFailure': 'CONTINUE',
            'HadoopJarStep': {'Jar': 'command-runner.jar', 'Args': [
                'spark-submit', '--deploy-mode', 'client', '--py-files',
                f's3://{artifact_bucket}/scripts/{run_id}/common.py',
                f's3://{artifact_bucket}/scripts/{run_id}/{name}.py',
                '--config', f's3://{artifact_bucket}/configs/{run_id}.json']}})
    # Un step por vez: permite detener la secuencia en cuanto falle.
    for step in steps:
        if on_progress:
            on_progress(step['Name'], 'RUNNING')
        response = emr.add_job_flow_steps(JobFlowId=cluster_id, Steps=[step])
        step_id = response['StepIds'][0]
        print('EMR step:', step['Name'], step_id)
        while True:
            if deadline and time.monotonic() > deadline:
                raise TimeoutError('Se alcanzó el tiempo máximo autorizado de EMR; iniciando cierre')
            state = emr.describe_step(ClusterId=cluster_id, StepId=step_id)['Step']['Status']
            if state['State'] in ('COMPLETED', 'FAILED', 'CANCELLED', 'INTERRUPTED'):
                if state['State'] != 'COMPLETED':
                    raise RuntimeError(f'Step {step["Name"]} falló: {state}')
                if on_progress:
                    on_progress(step['Name'], 'COMPLETED')
                break
            time.sleep(20)

"""Carga de configuración; rutas relativas a la raíz del proyecto o absolutas."""
import json
import os
import re
from datetime import date
from pathlib import Path

MIMIC_TABLES = ('patients', 'admissions', 'diagnoses_icd', 'd_icd_diagnoses', 'labevents', 'd_labitems')


def _resolve_local(value, root):
    if not isinstance(value, str) or not value.strip():
        raise ValueError('Se requiere una ruta de archivo no vacía')
    p = Path(os.path.expandvars(os.path.expanduser(value)))
    if not p.is_absolute():
        p = root / p
    return str(p.resolve())


def load_config(path, *, require_account=False):
    path = Path(path).resolve()
    if not path.is_file():
        raise FileNotFoundError(f'Falta configuración: {path}. Copia config/pipeline.example.json a config/pipeline.json')
    cfg = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(cfg, dict):
        raise ValueError('La configuración debe ser un objeto JSON')
    allowed = {'region', 'aws_profile', 'expected_account_id', 'sis_file', 'sis_member',
               'mimic_archive', 'mimic_files', 'mimic_version', 'max_emr_runtime_minutes', 'sis_cut_date',
               'sis_s3_uri', 'mimic_s3_uris', 'sis_delimiter'}
    unknown = cfg.keys() - allowed
    if unknown:
        raise ValueError('Campos desconocidos: ' + ', '.join(sorted(unknown)))
    for key in ('aws_profile', 'sis_member', 'mimic_version', 'mimic_archive'):
        if cfg.get(key) is not None and (not isinstance(cfg[key], str) or not cfg[key].strip()):
            raise ValueError(f'{key} debe ser texto no vacío')
    remote = bool(cfg.get('sis_s3_uri') or cfg.get('mimic_s3_uris'))
    if remote:
        if any(cfg.get(k) for k in ('sis_file','mimic_archive','mimic_files')):
            raise ValueError('No mezclar fuentes locales y S3')
        validate_s3_config(cfg)
    if not remote and 'sis_file' not in cfg:
        raise ValueError('Falta sis_file')
    if cfg.get('mimic_files') is not None:
        if not isinstance(cfg['mimic_files'], dict) or set(cfg['mimic_files']) != set(MIMIC_TABLES):
            raise ValueError('mimic_files debe contener exactamente las seis tablas MIMIC')
    if cfg.get('sis_cut_date') is not None:
        cut = cfg['sis_cut_date']
        if not isinstance(cut, str) or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', cut):
            raise ValueError('sis_cut_date requiere YYYY-MM-DD')
        date.fromisoformat(cut)
    root = path.parent.parent
    cfg['project_root'] = str(root)
    if not remote:
        cfg['sis_file'] = _resolve_local(cfg['sis_file'], root)
        if cfg.get('mimic_archive'):
            cfg['mimic_archive'] = _resolve_local(cfg['mimic_archive'], root)
            if cfg.get('mimic_files'):
                raise ValueError('Usa mimic_archive O mimic_files, no ambos')
        elif cfg.get('mimic_files'):
            missing = [k for k in MIMIC_TABLES if k not in cfg['mimic_files']]
            if missing:
                raise ValueError('Faltan tablas MIMIC en mimic_files: ' + ', '.join(missing))
            cfg['mimic_files'] = {k: _resolve_local(cfg['mimic_files'][k], root) for k in MIMIC_TABLES}
        else:
            raise ValueError('Configura mimic_archive o mimic_files')
    if cfg.get('region') != 'us-east-2':
        raise ValueError('El proyecto se ha configurado exclusivamente para us-east-2')
    minutes = cfg.get('max_emr_runtime_minutes', 120)
    if type(minutes) is not int or not 30 <= minutes <= 240:
        raise ValueError('max_emr_runtime_minutes debe estar entre 30 y 240')
    cfg['max_emr_runtime_minutes'] = minutes
    account = cfg.get('expected_account_id')
    if require_account or account not in (None, ''):
        if not isinstance(account, str) or not re.fullmatch('[0-9]{12}', account):
            raise ValueError('expected_account_id debe ser una cadena de 12 dígitos')
    return cfg


def validate_inputs(cfg):
    if cfg.get("mimic_s3_uris"):
        validate_s3_config(cfg)
        return
    files = [cfg['sis_file']]
    if cfg.get('mimic_archive'):
        files.append(cfg['mimic_archive'])
    else:
        files.extend(cfg['mimic_files'].values())
    missing = [p for p in files if not Path(p).is_file()]
    if missing:
        raise FileNotFoundError('No se encontraron archivos locales:\n' + '\n'.join(missing) + '\nConsulta data/README.md para descargar y organizar los datasets.')
    if not cfg['sis_file'].lower().endswith(('.zip', '.csv')):
        raise ValueError('SIS debe ser ZIP o CSV')
    if cfg.get('mimic_archive') and not cfg['mimic_archive'].lower().endswith('.zip'):
        raise ValueError('mimic_archive debe ser ZIP')
    for p in cfg.get('mimic_files', {}).values():
        if not p.lower().endswith(('.csv.gz', '.csv')):
            raise ValueError('MIMIC debe ser CSV o CSV.GZ: ' + p)


def split_s3(uri):
    if not isinstance(uri, str) or not uri.startswith('s3://'):
        raise ValueError('Se requiere URI s3://bucket/key')
    bucket, sep, key = uri[5:].partition('/')
    if not sep or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', bucket) or not key or any(x in key for x in ('*','?','#','\\','{','}','[',']')) or any(x in ('', '.', '..') for x in key.split('/')):
        raise ValueError('URI S3 inválida o no corresponde a un objeto exacto')
    return bucket, key


def validate_s3_config(cfg):
    if not isinstance(cfg.get('mimic_s3_uris'), dict) or set(cfg['mimic_s3_uris']) != set(MIMIC_TABLES):
        raise ValueError('mimic_s3_uris debe contener las seis tablas')
    for uri in ([cfg['sis_s3_uri']] if cfg.get('sis_s3_uri') else []) + list(cfg['mimic_s3_uris'].values()):
        _, key = split_s3(uri)
        if not key.lower().endswith(('.csv','.csv.gz')):
            raise ValueError('Fuentes S3 deben ser CSV o CSV.GZ, no ZIP')
    if cfg.get('sis_delimiter', ',') not in (',',';','|','\t'):
        raise ValueError('Separador SIS inválido')

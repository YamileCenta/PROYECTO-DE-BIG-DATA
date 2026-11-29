"""Carga de configuración; rutas relativas a la raíz del proyecto o absolutas."""
import json
import os
import re
from datetime import date
from pathlib import Path
from urllib.parse import urlparse

MIMIC_TABLES = ('patients', 'admissions', 'diagnoses_icd', 'd_icd_diagnoses', 'labevents', 'd_labitems')


def _validate_s3_uri(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f'{name} debe ser una URI s3:// no vacía')
    parsed = urlparse(value)
    if (parsed.scheme != 's3' or not parsed.netloc or not parsed.path.strip('/')
            or parsed.query or parsed.fragment or parsed.username or parsed.password):
        raise ValueError(f'{name} debe tener el formato s3://bucket/key')
    if not parsed.path.lower().endswith(('.csv', '.csv.gz')):
        raise ValueError(f'{name} debe apuntar a un archivo CSV o CSV.GZ')
    return value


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
               'mimic_archive', 'mimic_files', 'mimic_version', 'max_emr_runtime_minutes',
               'sis_cut_date', 'sis_s3_uri', 'mimic_s3_uris', 'sis_delimiter'}
    unknown = cfg.keys() - allowed
    if unknown:
        raise ValueError('Campos desconocidos: ' + ', '.join(sorted(unknown)))
    for key in ('aws_profile', 'sis_member', 'mimic_version', 'mimic_archive'):
        if cfg.get(key) is not None and (not isinstance(cfg[key], str) or not cfg[key].strip()):
            raise ValueError(f'{key} debe ser texto no vacío')
    local_inputs = 'sis_file' in cfg or 'mimic_archive' in cfg or 'mimic_files' in cfg
    s3_inputs = 'sis_s3_uri' in cfg or 'mimic_s3_uris' in cfg
    if local_inputs == s3_inputs:
        raise ValueError('Configura entradas locales (sis_file y MIMIC) o entradas S3 (sis_s3_uri y mimic_s3_uris), no ambas')
    if s3_inputs:
        if set(('sis_s3_uri', 'mimic_s3_uris')) - cfg.keys():
            raise ValueError('Las entradas S3 requieren sis_s3_uri y mimic_s3_uris')
        cfg['sis_s3_uri'] = _validate_s3_uri(cfg['sis_s3_uri'], 'sis_s3_uri')
        if not isinstance(cfg['mimic_s3_uris'], dict) or set(cfg['mimic_s3_uris']) != set(MIMIC_TABLES):
            raise ValueError('mimic_s3_uris debe contener exactamente las seis tablas MIMIC')
        cfg['mimic_s3_uris'] = {
            table: _validate_s3_uri(cfg['mimic_s3_uris'][table], f'mimic_s3_uris.{table}')
            for table in MIMIC_TABLES
        }
        cfg['sis_file'] = None
        cfg['mimic_archive'] = None
        cfg['mimic_files'] = None
    elif 'sis_file' not in cfg:
        raise ValueError('Falta sis_file')
    if cfg.get('mimic_files') is not None:
        if not isinstance(cfg['mimic_files'], dict) or set(cfg['mimic_files']) != set(MIMIC_TABLES):
            raise ValueError('mimic_files debe contener exactamente las seis tablas MIMIC')
    if cfg.get('sis_cut_date') is not None:
        cut = cfg['sis_cut_date']
        if not isinstance(cut, str) or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', cut):
            raise ValueError('sis_cut_date requiere YYYY-MM-DD')
        date.fromisoformat(cut)
    delimiter = cfg.get('sis_delimiter', ',')
    if delimiter not in (',', ';', '|', '\t'):
        raise ValueError('sis_delimiter debe ser coma, punto y coma, barra vertical o tabulador')
    cfg['sis_delimiter'] = delimiter
    root = path.parent.parent
    cfg['project_root'] = str(root)
    if not s3_inputs:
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
    if cfg.get('sis_s3_uri'):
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

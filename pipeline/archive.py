"""Inventario local seguro de archivos ZIP, sin extracción a disco."""
import csv
import re
import zipfile
from pathlib import Path
from urllib.parse import urlparse
from .config import MIMIC_TABLES

# Tablas de MIMIC-IV hosp, no icu/ed/cxr.
_TABLE_RE = re.compile(r'^(patients|admissions|diagnoses_icd|d_icd_diagnoses|labevents|d_labitems)\.csv(?:\.gz)?$', re.I)
MAX_UNCOMPRESSED_MEMBER = 20 * 1024**3
MAX_COMPRESSION_RATIO = 1000


def _safe_members(z):
    for info in z.infolist():
        if info.is_dir():
            continue
        name = info.filename.replace('\\', '/')
        parts = name.split('/')
        if name.startswith('/') or '..' in parts or any('\x00' in p for p in parts):
            raise ValueError('Ruta interna ZIP no segura: ' + name)
        if info.flag_bits & 1:
            raise ValueError('ZIP cifrado no admitido: ' + name)
        yield info, name


def _check_size(info):
    if info.file_size > MAX_UNCOMPRESSED_MEMBER:
        raise ValueError('Archivo interno excede 20 GiB: ' + info.filename)
    if info.compress_size and info.file_size / info.compress_size > MAX_COMPRESSION_RATIO:
        raise ValueError('Compresión ZIP sospechosa (posible zip bomb): ' + info.filename)


def _choose_mimic(candidates, version):
    # Si hay varias versiones, exigir que el usuario indique la versión.
    if version:
        needle = f'/{version.strip("/")}/'
        candidates = [(n, i) for n, i in candidates if needle in '/' + n.replace('\\','/')]
    if len(candidates) != 1:
        paths = [n for n, _ in candidates]
        raise ValueError('Se esperaba exactamente un archivo MIMIC por tabla; encontrados: ' + str(paths[:15]) + '. Configura mimic_version o revisa el ZIP.')
    return candidates[0][1]


def discover_mimic(archive_path, version=None):
    """Devuelve tabla -> ZipInfo, solo para el subárbol hosp de MIMIC-IV."""
    with zipfile.ZipFile(archive_path) as z:
        candidates = {t: [] for t in MIMIC_TABLES}
        for info, name in _safe_members(z):
            norm = '/' + name.lower().strip('/')
            if norm.rsplit('/', 2)[-2] != 'hosp':
                continue
            match = _TABLE_RE.fullmatch(Path(name).name)
            if match:
                candidates[match.group(1).lower()].append((name, info))
        result = {}
        for table in MIMIC_TABLES:
            result[table] = _choose_mimic(candidates[table], version)
            _check_size(result[table])
        parents = {info.filename.replace(chr(92), '/').rsplit('/', 1)[0] for info in result.values()}
        if len(parents) != 1:
            raise ValueError('Las seis tablas deben proceder del mismo directorio hosp')
        return result


def discover_sis(path, preferred_member=None):
    if not path.lower().endswith('.zip'):
        return None
    with zipfile.ZipFile(path) as z:
        candidates = [(name, info) for info, name in _safe_members(z) if name.lower().endswith('.csv')]
        if preferred_member:
            candidates = [(name, info) for name, info in candidates if name == preferred_member]
        if len(candidates) != 1:
            raise ValueError(f'ZIP SIS contiene {len(candidates)} CSV candidatos: {[x[0] for x in candidates[:15]]}. Define sis_member si hay varios.')
        _check_size(candidates[0][1])
        return candidates[0][1]


def inspect_sources(cfg):
    """Solo metadatos ZIP. No imprime filas clínicas ni datos personales."""
    if cfg.get('sis_s3_uri'):
        return {'sis': {'source': 's3'}, 'mimic': {table: {'source': 's3'} for table in MIMIC_TABLES}}
    result = {'sis': {}, 'mimic': {}}
    sis_path = cfg['sis_file']
    sis_member = discover_sis(sis_path, cfg.get('sis_member'))
    result['sis'] = {'archive': sis_path, 'member': sis_member.filename if sis_member else None,
                     'bytes': sis_member.file_size if sis_member else Path(sis_path).stat().st_size}
    if cfg.get('mimic_archive'):
        selected = discover_mimic(cfg['mimic_archive'], cfg.get('mimic_version'))
        result['mimic'] = {t: {'member': info.filename, 'bytes': info.file_size} for t, info in selected.items()}
    else:
        result['mimic'] = {t: {'path': p, 'bytes': Path(p).stat().st_size} for t, p in cfg['mimic_files'].items()}
    return result


def _header_from_stream(raw, gz=False):
    import gzip
    if gz:
        raw = gzip.GzipFile(fileobj=raw)
    line = raw.readline(131072)
    if len(line) >= 131072:
        raise ValueError('Cabecera CSV demasiado larga o no válida')
    header = line.decode('utf-8-sig', errors='strict').strip('\r\n')
    if not header:
        raise ValueError('CSV sin cabecera')
    try:
        dialect = csv.Sniffer().sniff(header, delimiters=',;|\t')
        delim = dialect.delimiter
    except csv.Error:
        delim = ','
    columns = [c.strip() for c in next(csv.reader([header], delimiter=delim))]
    if not all(columns) or len({name.casefold() for name in columns}) != len(columns):
        raise ValueError('Cabecera con columnas vacías o duplicadas')
    return columns, delim


def validate_headers(cfg):
    """Valida cabeceras SIN cargar filas ni publicar datos; devuelve separador SIS."""
    from contextlib import contextmanager
    import gzip

    sis_path = cfg['sis_file']
    if sis_path.lower().endswith('.zip'):
        member = discover_sis(sis_path, cfg.get('sis_member'))
        with zipfile.ZipFile(sis_path) as z, z.open(member) as stream:
            cols, delimiter = _header_from_stream(stream)
    else:
        with open(sis_path, 'rb') as stream:
            cols, delimiter = _header_from_stream(stream)
    sis = {x.upper() for x in cols}
    needed = {'CODIGO_ANONIMIZADO', 'EDAD', 'SEXO', 'DEPARTAMENTO', 'CANT_ATENCIONES_HOSP'}
    missing = needed - sis
    if missing:
        raise ValueError('SIS: faltan columnas para el pipeline: ' + ', '.join(sorted(missing)))
    if 'FECHA_CORTE' not in sis and not cfg.get('sis_cut_date'):
        raise ValueError('SIS: no hay FECHA_CORTE; define sis_cut_date (YYYY-MM-DD) tras verificar la fecha real del corte')
    if cfg.get('sis_cut_date'):
        import datetime
        datetime.date.fromisoformat(cfg['sis_cut_date'])
    if cfg.get('mimic_archive'):
        selected = discover_mimic(cfg['mimic_archive'], cfg.get('mimic_version'))
        with zipfile.ZipFile(cfg['mimic_archive']) as z:
            for table, info in selected.items():
                with z.open(info) as stream:
                    columns, sep = _header_from_stream(stream, info.filename.lower().endswith('.gz'))
                _validate_mimic_table(table, columns, sep)
    else:
        for table, path in cfg['mimic_files'].items():
            opener = gzip.open if path.lower().endswith('.gz') else open
            with opener(path, 'rb') as stream:
                columns, sep = _header_from_stream(stream)
            _validate_mimic_table(table, columns, sep)
    return {'sis_columns': cols, 'sis_delimiter': delimiter, 'mimic_tables': list(MIMIC_TABLES)}


def validate_s3_sources(s3, cfg):
    """Check object metadata only; dataset contents stay in S3 for EMR validation."""
    for uri in [cfg['sis_s3_uri'], *cfg['mimic_s3_uris'].values()]:
        parsed = urlparse(uri)
        obj = s3.head_object(Bucket=parsed.netloc, Key=parsed.path.lstrip('/'))
        if obj.get('ContentLength', 0) <= 0:
            raise ValueError('Una fuente S3 está vacía')
        if obj.get('ServerSideEncryption') != 'AES256':
            raise ValueError('Las fuentes S3 deben tener cifrado SSE-S3 AES256 a nivel de objeto')


def _validate_mimic_table(table, columns, sep):
    required = {
        'patients': {'subject_id','anchor_age','anchor_year','gender'},
        'admissions': {'subject_id','hadm_id','admittime','dischtime','hospital_expire_flag'},
        'diagnoses_icd': {'subject_id','hadm_id','seq_num','icd_code','icd_version'},
        'd_icd_diagnoses': {'icd_code','icd_version','long_title'},
        'labevents': {'subject_id','hadm_id','itemid','charttime','valuenum','valueuom'},
        'd_labitems': {'itemid','label'},
    }
    if sep != ',':
        raise ValueError('MIMIC: se esperaba separador coma en ' + table)
    missing = required[table] - {x.lower() for x in columns}
    if missing:
        raise ValueError(f'MIMIC {table}: faltan columnas {sorted(missing)}')

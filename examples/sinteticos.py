"""Generador local de siete CSV ficticios para la demostración."""
import csv
from datetime import date, timedelta


def fixture(root):
    def write(name, columns, rows):
        path = root / (name + '.csv')
        with path.open('w', newline='', encoding='utf8') as f:
            writer = csv.writer(f)
            writer.writerow(columns.split())
            writer.writerows(rows)
        return str(path)
    p, adm, dx = [], [], []
    start = date(2150, 1, 1)
    for i in range(1, 210):
        sex = 'F' if 181 <= i else 'M'
        p.append([i,50,2150,'2020 - 2022' if i == 180 else '2011 - 2013',sex,''])
        end = start + timedelta(days=1 + i % 5)
        adm.append([i,10*i,start,end,int(i == 179)])
        dx.append([i,10*i,1,'E119',10])
        if i < 179:
            gap = [30,31,0,12,60][i % 5]
            # gap 0: las fechas idénticas representan continuidad ambigua.
            nxt = end + timedelta(days=gap)
            adm.append([i,10*i+1,nxt,nxt+timedelta(days=1),0])
    mimic = {
        'patients': write('patients','subject_id anchor_age anchor_year anchor_year_group gender dod',p),
        'admissions': write('admissions','subject_id hadm_id admittime dischtime hospital_expire_flag',adm),
        'diagnoses_icd': write('diagnoses_icd','subject_id hadm_id seq_num icd_code icd_version',dx),
        'd_icd_diagnoses': write('d_icd_diagnoses','icd_code icd_version long_title',[['E119',10,'Sintético']]),
        'labevents': write('labevents','subject_id hadm_id itemid charttime valuenum valueuom',[[1,'',1,start,5,'U']]),
        'd_labitems': write('d_labitems','itemid label',[[1,'Sintético']])}
    sis = write('sis','CODIGO_ANONIMIZADO FECHA_CORTE EDAD SEXO DEPARTAMENTO CANT_ATENCIONES_HOSP CON_DX_OBESIDAD',
                [['A','20260331',50,'M','LIMA',1,'SI'], ['B','20260331',50,'F','LIMA','','NO'],
                 ['A','20260430',50,'M','LIMA',0,'?']])
    return dict(sis_file=sis, mimic_files=mimic)



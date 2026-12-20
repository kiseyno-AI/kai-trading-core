"""Convert UN Comtrade Korean world exports and Eurostat imports from Korea to industry.csv."""
from __future__ import annotations

import argparse
from calendar import monthrange
import csv
from datetime import UTC, date, datetime
from decimal import Decimal
import hashlib
from io import StringIO
import json
import os
import re
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

_SECTORS = {
    '2710': 'petroleum_products', '3002': 'biological_products', '3004': 'medicaments',
    '3304': 'beauty_products', '7208': 'hot_rolled_steel', '8471': 'computers',
    '8507': 'electric_accumulators', '8541': 'semiconductor_devices',
    '8542': 'integrated_circuits', '8703': 'passenger_vehicles',
    '8708': 'vehicle_parts', '8901': 'transport_vessels',
}


def _amount(value: object) -> Decimal:
    if type(value) not in (int, Decimal) or not re.fullmatch(r'[0-9]{1,16}(?:\.[0-9]{1,12})?', str(value)):
        raise ValueError('expected a non-negative dollar amount')
    return Decimal(str(value))


def _exports(data: bytes, period: str, cutoff: date):
    if not re.fullmatch(r'[0-9]{4}(?:0[1-9]|1[0-2])?', period):
        raise ValueError('expected YYYY or YYYYMM')
    year, month = int(period[:4]), int(period[4:] or 52)
    last = 12 if month == 52 else month
    if date(year, last, monthrange(year, last)[1]) >= cutoff:
        raise ValueError('period not complete at capture')
    expected = {
        'typeCode': 'C', 'freqCode': 'A' if month == 52 else 'M', 'period': period,
        'refYear': year, 'refMonth': month, 'reporterCode': 410, 'reporterISO': 'KOR',
        'flowCode': 'X', 'partnerCode': 0, 'partner2Code': 0, 'motCode': 0,
        'customsCode': 'C00', 'aggrLevel': 4, 'classificationSearchCode': 'HS',
        'isOriginalClassification': True,
    }
    payload = json.loads(data, parse_float=Decimal)
    if (not isinstance(payload, dict) or payload.get('error') != ''
            or not isinstance(payload.get('data'), list) or not payload['data']
            or type(payload.get('count')) is not int or payload['count'] != len(payload['data'])):
        raise ValueError('invalid Comtrade envelope')
    seen: set[str] = set()
    edition = None
    for row in payload['data']:
        if not isinstance(row, dict) or any(
            type(row.get(k)) is not type(v) or row[k] != v for k, v in expected.items()
        ):
            raise ValueError('unexpected export dimensions')
        if edition is None:
            edition = row.get('classificationCode')
        code = row.get('cmdCode')
        if (not isinstance(code, str) or code not in _SECTORS or code in seen
                or edition not in ('H3', 'H4', 'H5', 'H6') or row.get('classificationCode') != edition):
            raise ValueError('duplicate or unsupported HS heading or edition')
        seen.add(code)
        value = _amount(row.get('fobvalue'))
        if value != _amount(row.get('primaryValue')):
            raise ValueError('inconsistent FOB value')
        yield (code, edition, year, month), value


def _eu_imports(data: bytes, captured: datetime):
    rows = csv.DictReader(StringIO(data.decode('utf-8-sig'), newline=''), strict=True)
    fields = 'DATAFLOW,LAST UPDATE,freq,reporter,partner,product,flow,indicators,TIME_PERIOD,OBS_VALUE'
    if rows.fieldnames != fields.split(','):
        raise ValueError('invalid Comext header')
    seen = set()
    for row in rows:
        if (None in row or None in row.values() or row['DATAFLOW'] != 'ESTAT:DS-045409(1.0)'
                or row['freq'] != 'M' or row['reporter'] != 'EU27_2020' or row['partner'] != 'KR'
                or row['flow'] != '1' or row['indicators'] != 'VALUE_IN_EUROS'):
            raise ValueError('unexpected Comext dimensions')
        code, month = row['product'], row['TIME_PERIOD']
        if (code not in _SECTORS or (code, month) in seen or not re.fullmatch(r'[0-9]{4}-[0-9]{2}', month)
                or not re.fullmatch(r'[0-9]{1,16}', row['OBS_VALUE'])):
            raise ValueError('duplicate or invalid Comext observation')
        seen.add((code, month))
        first = date.fromisoformat(month + '-01')
        end = first.replace(day=monthrange(first.year, first.month)[1])
        updated = datetime.strptime(row['LAST UPDATE'], '%d/%m/%y %H:%M:%S').replace(tzinfo=ZoneInfo('Europe/Luxembourg'))
        if updated > captured or end >= updated.date():
            raise ValueError('invalid Comext update date')
        yield (_SECTORS[code], f'EU27_IMPORT_KR_{code}_M', end, row['OBS_VALUE'],
               'EUR', captured.isoformat(), 'Eurostat DS-045409')
    if not seen:
        raise ValueError('empty Comext data')


def _read(path: Path) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError('expected a regular trade file')
    with path.open('rb') as stream:
        data = stream.read(1024**2 + 1)
    if len(data) > 1024**2:
        raise ValueError('oversized trade snapshot')
    return data


def convert(raw: Path, inputs: Path, captured: datetime) -> dict:
    """Keep annual and monthly values separate, comparing only the same HS edition."""
    if captured.utcoffset() is None or captured > datetime.now(UTC):
        raise ValueError('expected an aware capture instant in the past')
    if any(not p.is_absolute() or p.is_symlink() or not p.is_dir() for p in (raw, inputs)):
        raise ValueError('expected private absolute directories')
    digests = {}
    levels: dict[tuple[str, str, int, int], Decimal] = {}
    for path in sorted(raw.glob('*.json')):
        data = _read(path)
        digests[path.name] = hashlib.sha256(data).hexdigest()
        levels.update(_exports(data, path.stem, captured.astimezone(UTC).date()))
    count = 2 * len(levels)

    with NamedTemporaryFile('w', dir=inputs, newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow('industry,series,observation_date,value,unit,known_at,source'.split(','))
        for (code, edition, year, month), value in sorted(levels.items()):
            freq = 'A' if month == 52 else 'M'
            series = f'KOR_X_{edition}_{code}_{freq}'
            end_month = 12 if freq == 'A' else month
            day = date(year, end_month, monthrange(year, end_month)[1])
            base = levels.get((code, edition, year - 1, month))
            growth = format((value / base - 1) * 100, '.6f') if base else ''
            for name, number, unit in ((series, format(value, 'f'), 'USD'),
                                       (series + '_YOY', growth, 'percent')):
                writer.writerow((_SECTORS[code], name, day, number, unit, captured.isoformat(), 'UN Comtrade'))
        mirror = raw / 'eurostat.csv'
        if mirror.is_symlink() or mirror.exists():
            data = _read(mirror)
            digests[mirror.name] = hashlib.sha256(data).hexdigest()
            for record in _eu_imports(data, captured):
                writer.writerow(record)
                count += 1
        if not count:
            raise ValueError('no trade observations')
        f.flush()
        try:
            os.link(f.name, inputs / 'industry.csv')
        except FileExistsError as exc:
            raise FileExistsError('industry.csv already exists, use a fresh output directory') from exc
    return {'rows': count, 'captured_at': captured.isoformat(), 'sha256': digests}


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--raw', required=True, type=Path)
    parser.add_argument('--input-dir', required=True, type=Path)
    parser.add_argument('--captured-at', required=True, type=datetime.fromisoformat)
    args = parser.parse_args()
    print(json.dumps(convert(args.raw, args.input_dir, args.captured_at)))

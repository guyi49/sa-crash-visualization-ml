import csv
import hashlib
import json
import math
import re
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from .schema import TABLES, create_schema


MONTHS = {month: number for number, month in enumerate(
    'january february march april may june july august september october november december'.split(), 1)}
TIME_PATTERN = re.compile(r'(\d{1,2}):([0-5]\d)(?:\s*([ap]m))?', re.IGNORECASE)


def sha256(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def parse_time(text):
    match = TIME_PATTERN.fullmatch(text)
    if not match:
        raise ValueError(f'invalid local time {text!r}')
    hour, minute, period = match.groups()
    hour = int(hour)
    if period:
        if not 1 <= hour <= 12:
            raise ValueError(f'invalid 12-hour time {text!r}')
        hour = hour % 12 + 12 * (period.lower() == 'pm')
    elif not 0 <= hour <= 23:
        raise ValueError(f'invalid 24-hour time {text!r}')
    return f'{hour:02d}:{minute}:00'


def value_for(field, raw):
    text = (raw or '').strip()
    if not text:
        if field.required:
            raise ValueError(f'{field.source} is required')
        return None
    if field.kind == 'KEY':
        if not re.fullmatch(r'[0-9]+', text):
            raise ValueError(f'invalid sequence in {field.source}: {text!r}')
        return str(int(text))
    if field.kind in {'INTEGER', 'MASKED_INT'}:
        if field.kind == 'MASKED_INT' and re.fullmatch(r'X+', text, re.IGNORECASE):
            return None
        if not re.fullmatch(r'[0-9]+', text):
            raise ValueError(f'invalid integer in {field.source}: {text!r}')
        return int(text)
    if field.kind == 'REAL':
        number = float(text)
        if not math.isfinite(number):
            raise ValueError(f'invalid coordinate in {field.source}: {text!r}')
        return number
    if field.kind == 'MONTH':
        if text.lower() not in MONTHS:
            raise ValueError(f'invalid month {text!r}')
        return MONTHS[text.lower()]
    if field.kind == 'TIME':
        return parse_time(text)
    if field.kind == 'DATETIME':
        return datetime.strptime(text, '%d/%m/%Y %H:%M:%S').isoformat(sep=' ')
    return text


def validate_header(headers, fields):
    headers = headers or []
    expected = {field.source for field in fields}
    required = {field.source for field in fields if not field.optional_header}
    missing, extra = required - set(headers), set(headers) - expected
    if missing or extra or len(headers) != len(set(headers)):
        raise ValueError(f'unexpected CSV header: missing={sorted(missing)}, extra={sorted(extra)}, '
                         f'duplicate_headers={len(headers) != len(set(headers))}')


def rows_from(path, table, fields, file_id):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream, strict=True)
        validate_header(reader.fieldnames, fields)
        for source_row, row in enumerate(reader, start=2):
            try:
                if None in row or any(value is None for value in row.values()):
                    raise ValueError('CSV row length differs from header')
                values = {field.name: value_for(field, row.get(field.source)) for field in fields}
                if table == 'crash':
                    clock, stamp = values['crash_time'], values['crash_datetime_local']
                    prefix = values['report_id'].split('-', 1)[0]
                    if prefix != str(values['crash_year']):
                        raise ValueError('REPORT_ID year differs from Year')
                    if stamp and (stamp[:4] != prefix or int(stamp[5:7]) != values['crash_month']
                                  or (clock and stamp[11:] != clock)):
                        raise ValueError('Crash Date Time differs from Year, Month or Time')
                    values['crash_hour'] = int(clock[:2]) if clock else None
                yield (*values.values(), file_id, source_row)
            except ValueError as error:
                raise ValueError(f'{path.name}:{source_row}: {error}') from error


@contextmanager
def staged_directory(destination):
    destination = destination.resolve()
    if destination.exists():
        raise ValueError(f'output already exists, choose a new snapshot path: {destination}')
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix='.stage-', dir=destination.parent) as temporary:
        stage = Path(temporary) / 'snapshot'
        stage.mkdir()
        yield stage
        stage.rename(destination)


def import_file(db, table, fields, path, relative, digest):
    file_id = db.execute('INSERT INTO source_file (relative_path, target_table, sha256, row_count) '
                         'VALUES (?, ?, ?, 0)', (relative, table, digest)).lastrowid
    width = len(fields) + 2 + (table == 'crash')
    statement = f'INSERT INTO {table} VALUES ({", ".join(["?"] * width)})'
    count = 0
    for values in rows_from(path, table, fields, file_id):
        try:
            db.execute(statement, values)
        except sqlite3.IntegrityError as error:
            raise ValueError(f'{relative}:{values[-1]}: {error}') from error
        count += 1
    if not count or sha256(path) != digest:
        raise ValueError(f'empty or modified during import: {relative}')
    db.execute('UPDATE source_file SET row_count = ? WHERE file_id = ?', (count, file_id))


def quality_report(db, expected_years):
    counts = {table: db.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0]
              for table, *_ in TABLES}
    by_year = dict(db.execute('SELECT crash_year, COUNT(*) FROM crash GROUP BY crash_year'))
    if expected_years is not None and set(by_year) != expected_years:
        raise ValueError(f'year coverage {sorted(by_year)} does not match {sorted(expected_years)}')
    for table, *_ in TABLES:
        overlapping = db.execute(f'''SELECT substr(report_id, 1, 4) AS report_year FROM {table}
            GROUP BY report_year HAVING COUNT(DISTINCT source_file_id) > 1''').fetchall()
        if overlapping:
            raise ValueError(f'{table} has overlapping release files for {[year for year, in overlapping]}')
    checks = {
        'unit_total_mismatches': '''SELECT COUNT(*) FROM crash WHERE total_units !=
            (SELECT COUNT(*) FROM unit WHERE unit.report_id = crash.report_id)''',
        'casualty_total_mismatches': '''SELECT COUNT(*) FROM crash WHERE total_casualties !=
            (SELECT COUNT(*) FROM casualty WHERE casualty.report_id = crash.report_id)''',
        'unit_casualty_total_mismatches': '''SELECT COUNT(*) FROM unit WHERE unit_casualties !=
            (SELECT COUNT(*) FROM casualty WHERE casualty.report_id = unit.report_id
             AND casualty.unit_number = unit.unit_number)''',
        'severity_total_mismatches': '''SELECT COUNT(*) FROM crash WHERE total_casualties !=
            total_fatalities + total_serious_injuries + total_minor_injuries''',
    }
    metrics = {key: db.execute(query).fetchone()[0] for key, query in checks.items()}
    if any(metrics.values()) or db.execute('PRAGMA foreign_key_check').fetchone():
        raise ValueError(f'cross-table quality checks failed: {metrics}')
    return {'rows': counts, 'crashes_by_year': by_year, 'checks': metrics,
            'crashes_missing_datetime': db.execute('SELECT COUNT(*) FROM crash '
                                                    'WHERE crash_datetime_local IS NULL').fetchone()[0],
            'crashes_by_day_night': dict(db.execute('SELECT day_night, COUNT(*) FROM crash '
                                                   'GROUP BY day_night').fetchall())}


def build(source, destination, expected_years=None):
    source, destination = source.resolve(), destination.resolve()
    if destination == source or source in destination.parents:
        raise ValueError('output must not be inside the raw input directory')
    inputs = []
    for table, folder, fields, *_ in TABLES:
        paths = sorted((source / folder).glob('*.csv'))
        if not paths:
            raise ValueError(f'no CSV files in {source / folder}')
        inputs.extend((table, fields, path, path.relative_to(source).as_posix(), sha256(path)) for path in paths)
    manifest_path = source / 'source_manifest.json'
    source_manifest = (json.loads(manifest_path.read_text(encoding='utf-8'))
                       if manifest_path.is_file() else None)
    if source_manifest is not None:
        recorded = {entry['path']: entry['sha256'] for entry in source_manifest['files']}
        if recorded != {relative: digest for _, _, _, relative, digest in inputs}:
            raise ValueError('source files do not match source_manifest.json')
    fingerprint = hashlib.sha256(json.dumps([(item[3], item[4]) for item in inputs],
                                             separators=(',', ':')).encode()).hexdigest()
    with staged_directory(destination) as stage:
        db = sqlite3.connect(stage / 'road_crashes.sqlite')
        try:
            db.execute('PRAGMA foreign_keys = ON')
            create_schema(db)
            with db:
                for table, fields, path, relative, digest in inputs:
                    import_file(db, table, fields, path, relative, digest)
                report = quality_report(db, expected_years)
            report.update(input_fingerprint=fingerprint, schema_version=1,
                          built_at_utc=datetime.now(timezone.utc).isoformat(),
                          input_files=[dict(zip(('path', 'table', 'sha256', 'rows'), record)) for record in
                                       db.execute('SELECT relative_path, target_table, sha256, row_count '
                                                  'FROM source_file ORDER BY file_id')])
            if source_manifest is not None:
                report['source_manifest'] = source_manifest
            cursor = db.execute('SELECT * FROM monthly_crashes ORDER BY crash_year, crash_month, '
                                'day_night, csef_severity')
            with (stage / 'monthly_crashes.csv').open('w', newline='', encoding='utf-8') as stream:
                writer = csv.writer(stream)
                writer.writerow(column[0] for column in cursor.description)
                writer.writerows(cursor)
            (stage / 'quality_report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n',
                                                      encoding='utf-8')
        finally:
            db.close()
    return report

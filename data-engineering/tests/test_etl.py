import csv
import io
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

from road_crashes.catalog import fetch
from road_crashes.etl import build, parse_time
from road_crashes.schema import TABLES


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / 'raw'
        self.output = self.root / 'snapshot'
        self.report_id = '2022-1-12/07/2023'
        self.crash = {'REPORT_ID': self.report_id, 'Total Units': '1', 'Total Cas': '1', 'Total Fats': '0',
                      'Total SI': '0', 'Total MI': '1', 'Year': '2022', 'Month': 'January',
                      'Time': '12:10 am', 'DayNight': 'Night', 'CSEF Severity': '2: MI'}
        self.unit = {'REPORT_ID': self.report_id, 'Unit No': '01', 'No Of Cas': '1', 'Age': 'XXX'}
        self.casualty = {'REPORT_ID': self.report_id, 'UND_UNIT_NUMBER': '1', 'CASUALTY_NUMBER': '01'}
        self.write('crash', self.crash)
        self.write('unit', self.unit)
        self.write('casualty', self.casualty)

    def write(self, table, *rows, filename='one.csv', extra_header=None):
        _, folder, fields, *_ = next(spec for spec in TABLES if spec[0] == table)
        path = self.source / folder / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        headers = [field.source for field in fields if not field.optional_header]
        if extra_header:
            headers.append(extra_header)
        with path.open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, fieldnames=headers)
            writer.writeheader()
            writer.writerows(rows)

    def test_full_build_preserves_grain_and_missingness(self):
        report = build(self.source, self.output, {2022})
        self.assertEqual(report['rows'], {'crash': 1, 'unit': 1, 'casualty': 1})
        self.assertEqual(report['crashes_missing_datetime'], 1)
        with sqlite3.connect(self.output / 'road_crashes.sqlite') as db:
            self.assertEqual(db.execute('SELECT crash_month, crash_hour, crash_datetime_local FROM crash')
                             .fetchone(), (1, 0, None))
            self.assertEqual(db.execute('SELECT unit_number, age FROM unit').fetchone(), ('1', None))
            self.assertEqual(db.execute('SELECT * FROM PRAGMA_FOREIGN_KEY_CHECK').fetchall(), [])
        with (self.output / 'monthly_crashes.csv').open(newline='') as stream:
            self.assertEqual(next(csv.DictReader(stream))['crash_count'], '1')
        with self.assertRaisesRegex(ValueError, 'already exists'):
            build(self.source, self.output, {2022})

    def test_duplicate_and_normalized_keys_are_rejected(self):
        self.write('unit', self.unit, {**self.unit, 'Unit No': '1'})
        with self.assertRaisesRegex(ValueError, 'UNIQUE constraint failed'):
            build(self.source, self.output, {2022})
        self.assertFalse(self.output.exists())

    def test_orphan_is_rejected(self):
        self.write('casualty', {**self.casualty, 'UND_UNIT_NUMBER': '2'})
        with self.assertRaisesRegex(ValueError, 'FOREIGN KEY constraint failed'):
            build(self.source, self.output, {2022})
        self.assertFalse(self.output.exists())

    def test_aggregate_disagreement_rejects_snapshot(self):
        self.write('crash', {**self.crash, 'Total Cas': '2'})
        with self.assertRaisesRegex(ValueError, 'cross-table quality checks failed'):
            build(self.source, self.output, {2022})
        self.assertFalse(self.output.exists())

    def test_unexpected_header_and_year_coverage_are_rejected(self):
        with self.assertRaisesRegex(ValueError, 'year coverage'):
            build(self.source, self.output, {2021, 2022})
        self.write('crash', self.crash, extra_header='New column')
        with self.assertRaisesRegex(ValueError, 'unexpected CSV header'):
            build(self.source, self.output, {2022})
        self.assertFalse(self.output.exists())

    def test_different_release_for_same_year_is_rejected(self):
        revised_id = '2022-1-12/07/2024'
        for table, row in (('crash', self.crash), ('unit', self.unit), ('casualty', self.casualty)):
            self.write(table, {**row, 'REPORT_ID': revised_id}, filename='two.csv')
        with self.assertRaisesRegex(ValueError, 'overlapping release files'):
            build(self.source, self.output, {2022})
        self.assertFalse(self.output.exists())

    def test_time_parser(self):
        self.assertEqual(parse_time('12:00 AM'), '00:00:00')
        self.assertEqual(parse_time('12:00 PM'), '12:00:00')
        self.assertEqual(parse_time('23:15'), '23:15:00')
        with self.assertRaises(ValueError):
            parse_time('15:89 PM')

    def test_api_download_uses_same_build_and_detects_tampering(self):
        api_base = 'https://publisher.example/api/3/action'
        resource_ids = {table: f'{table}-id' for table, *_ in TABLES}
        resources = [{'id': resource_id, 'format': 'CSV', 'url': f'https://publisher.example/{table}.csv'}
                     for table, resource_id in resource_ids.items()]
        payloads = {f'{api_base}/package_show?id=test': json.dumps({'success': True, 'result': {
            'id': 'test', 'resources': resources}}).encode()}
        for table, folder, *_ in TABLES:
            payloads[f'https://publisher.example/{table}.csv'] = (self.source / folder / 'one.csv').read_bytes()
        download = self.root / 'download'
        with patch('road_crashes.catalog.open_url', side_effect=lambda url, _: io.BytesIO(payloads[url])):
            manifest = fetch(api_base, 'test', resource_ids, download)
        self.assertEqual(len(manifest['files']), 3)
        self.assertEqual(build(download, self.output, {2022})['source_manifest']['package_id'], 'test')
        with (download / 'crash/crash.csv').open('ab') as stream:
            stream.write(b'\n')
        with self.assertRaisesRegex(ValueError, 'do not match source_manifest'):
            build(download, self.root / 'tampered', {2022})

    def test_ckan_zip_is_validated_and_preserved(self):
        archive = io.BytesIO()
        with ZipFile(archive, 'w') as zip_file:
            for folder, suffix in (('crash', 'Crash'), ('units', 'Units'), ('cas', 'Casualty')):
                zip_file.writestr(f'dataset/2022_DATA_SA_{suffix}.csv',
                                  (self.source / folder / 'one.csv').read_bytes())
        resource = {'id': 'zip-id', 'format': 'ZIP', 'url': 'https://publisher.example/data.zip'}
        catalog = json.dumps({'success': True, 'result': {'id': 'test', 'resources': [resource]}}).encode()
        with patch('road_crashes.catalog.open_url', side_effect=[io.BytesIO(catalog), io.BytesIO(archive.getvalue())]):
            download = self.root / 'download'
            result = fetch('https://publisher.example/api/3/action', 'test', {}, download, ['zip-id'])
        self.assertTrue((download / 'archives/resource-1.zip').is_file())
        self.assertEqual({item['resource']['id'] for item in result['files']}, {'zip-id'})
        self.assertEqual(build(download, self.output, {2022})['rows']['crash'], 1)


if __name__ == '__main__':
    unittest.main()

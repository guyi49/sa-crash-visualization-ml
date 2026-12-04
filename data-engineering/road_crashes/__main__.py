import argparse
import csv
import json
import sqlite3
import sys
from pathlib import Path
from zipfile import BadZipFile

from .catalog import fetch, read_catalog, unpack
from .etl import build


def years_range(text):
    try:
        start, end = map(int, text.split(':'))
        if not 1900 <= start <= end <= 2100:
            raise ValueError()
        return set(range(start, end + 1))
    except ValueError as error:
        raise argparse.ArgumentTypeError('use a year range like 2013:2022') from error


def main():
    parser = argparse.ArgumentParser(description='Build and verify South Australia road crash data snapshots.')
    commands = parser.add_subparsers(dest='command', required=True)
    build_command = commands.add_parser('build', help='Validate CSVs and build a new SQLite snapshot.')
    build_command.add_argument('--source', type=Path, required=True)
    build_command.add_argument('--output', type=Path, required=True)
    build_command.add_argument('--years', type=years_range, required=True)
    unpack_command = commands.add_parser('unpack', help='Prepare raw CSVs from local official ZIPs.')
    unpack_command.add_argument('--archive', type=Path, action='append', required=True)
    unpack_command.add_argument('--output', type=Path, required=True)
    catalog_command = commands.add_parser('catalog', help='List resources in an identified official CKAN package.')
    fetch_command = commands.add_parser('fetch', help='Download three explicitly selected CSV resources.')
    for command in (catalog_command, fetch_command):
        command.add_argument('--api-base', required=True, help='Official CKAN API base ending in /api/3/action')
        command.add_argument('--package', required=True, help='Publisher package ID or slug')
    for name in ('crash', 'unit', 'casualty'):
        fetch_command.add_argument(f'--{name}-resource')
    fetch_command.add_argument('--zip-resource', action='append', default=[])
    fetch_command.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == 'build':
            result = build(args.source, args.output, args.years)
            result.pop('input_files', None)
        elif args.command == 'catalog':
            result = read_catalog(args.api_base, args.package)
        elif args.command == 'unpack':
            result = unpack(args.archive, args.output)
        else:
            selected = {table: getattr(args, f'{table}_resource') for table in ('crash', 'unit', 'casualty')}
            result = fetch(args.api_base, args.package, {table: value for table, value in selected.items() if value},
                           args.output, args.zip_resource)
        print(json.dumps(result, ensure_ascii=False, indent=2))
    except (OSError, ValueError, KeyError, TypeError, csv.Error, sqlite3.Error, BadZipFile) as error:
        print(f'ETL failed: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())

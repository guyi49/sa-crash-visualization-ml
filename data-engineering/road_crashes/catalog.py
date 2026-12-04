import csv
import json
import re
from datetime import datetime, timezone
from pathlib import PurePosixPath
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from zipfile import ZipFile

from .etl import sha256, staged_directory, validate_header
from .schema import TABLES


MAX_FILE_BYTES = 256 * 1024 * 1024
ARCHIVE_SUFFIXES = {'crash': 'Crash', 'unit': 'Units', 'casualty': 'Casualty'}


def https_url(url):
    parsed = urlsplit(url)
    if parsed.scheme != 'https' or not parsed.hostname or parsed.username is not None:
        raise ValueError('supply an HTTPS URL without credentials')
    return url


class HTTPSRedirects(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return super().redirect_request(request, response, code, message, headers, https_url(new_url))


def open_url(url, accept):
    request = Request(https_url(url), headers={'Accept': accept, 'User-Agent': 'SA-Road-Crashes-ETL/1'})
    return build_opener(HTTPSRedirects()).open(request, timeout=30)


def read_catalog(api_base, package_id):
    endpoint = f'{https_url(api_base).rstrip("/")}/package_show?{urlencode({"id": package_id})}'
    with open_url(endpoint, 'application/json') as stream:
        response = json.load(stream)
    if response.get('success') is not True or not isinstance(response.get('result'), dict):
        raise ValueError('CKAN did not return an accessible package')
    package = response['result']
    return {'api_url': endpoint, 'package_id': package['id'], 'title': package.get('title'),
            'license_id': package.get('license_id'), 'license_url': package.get('license_url'),
            'metadata_modified': package.get('metadata_modified'), 'resources': [
                {key: resource.get(key) for key in ('id', 'name', 'format', 'url', 'last_modified')}
                for resource in package.get('resources', [])]}


def copy_bytes(source, target):
    written = 0
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open('xb') as stream:
        for chunk in iter(lambda: source.read(1024 * 1024), b''):
            written += len(chunk)
            if written > MAX_FILE_BYTES:
                raise ValueError(f'{target.name}: exceeds the 256 MiB file limit')
            stream.write(chunk)
    return written


def record_csv(stage, relative, table, fields, size, **metadata):
    target = stage / relative
    with target.open(encoding='utf-8-sig', newline='') as stream:
        validate_header(next(csv.reader(stream, strict=True), []), fields)
    return {'path': relative, 'table': table, 'sha256': sha256(target), 'bytes': size, **metadata}


def import_archive(stage, archive, **metadata):
    files = []
    digest = sha256(archive)
    with ZipFile(archive) as zip_file:
        for table, folder, fields, *_ in TABLES:
            pattern = rf'\d{{4}}(?:[-_]\d{{4}})?_DATA_SA_{ARCHIVE_SUFFIXES[table]}\.csv'
            matches = [(entry, PurePosixPath(entry.filename).name) for entry in zip_file.infolist()
                       if not entry.is_dir() and re.fullmatch(pattern, PurePosixPath(entry.filename).name,
                                                              flags=re.IGNORECASE)]
            if len(matches) != 1:
                raise ValueError(f'{archive.name}: expected one official {table} CSV, got {len(matches)}')
            entry, name = matches[0]
            if entry.file_size > MAX_FILE_BYTES:
                raise ValueError(f'{name}: exceeds the 256 MiB extracted file limit')
            relative = f'{folder}/{name}'
            with zip_file.open(entry) as stream:
                size = copy_bytes(stream, stage / relative)
            files.append(record_csv(stage, relative, table, fields, size, archive=archive.name,
                                    archive_sha256=digest, archive_member=entry.filename, **metadata))
    return files


def write_manifest(stage, details, files):
    manifest = {**details, 'prepared_at_utc': datetime.now(timezone.utc).isoformat(), 'files': files}
    (stage / 'source_manifest.json').write_text(json.dumps(manifest, indent=2) + '\n', encoding='utf-8')
    return manifest


def unpack(archives, destination):
    with staged_directory(destination) as stage:
        files = [entry for archive in archives for entry in import_archive(stage, archive)]
        return write_manifest(stage, {'mode': 'local_zip'}, files)


def fetch(api_base, package_id, selected_ids, destination, zip_ids=()):
    if zip_ids and selected_ids:
        raise ValueError('choose ZIP resources or CSV resources, not both')
    if zip_ids:
        if len(set(zip_ids)) != len(zip_ids):
            raise ValueError('choose unique ZIP resource IDs')
    elif (set(selected_ids) != set(ARCHIVE_SUFFIXES) or not all(selected_ids.values())
          or len(set(selected_ids.values())) != len(TABLES)):
        raise ValueError('select a different CSV resource ID for each table')
    catalog = read_catalog(api_base, package_id)
    by_id = {resource['id']: resource for resource in catalog.pop('resources')}

    def catalog_resource(resource_id, format_name):
        resource = by_id.get(resource_id)
        if not resource or (resource.get('format') or '').strip().upper() != format_name:
            raise ValueError(f'select a {format_name} resource ID returned by catalog: {resource_id}')
        return resource

    with staged_directory(destination) as stage:
        files = []
        if zip_ids:
            for number, resource_id in enumerate(zip_ids, 1):
                resource = catalog_resource(resource_id, 'ZIP')
                archive = stage / 'archives' / f'resource-{number}.zip'
                with open_url(resource['url'], 'application/zip, application/octet-stream') as response:
                    copy_bytes(response, archive)
                files.extend(import_archive(stage, archive, resource=resource))
        else:
            for table, folder, fields, *_ in TABLES:
                resource = catalog_resource(selected_ids[table], 'CSV')
                relative = f'{folder}/{table}.csv'
                with open_url(resource['url'], 'text/csv, application/octet-stream') as response:
                    size = copy_bytes(response, stage / relative)
                files.append(record_csv(stage, relative, table, fields, size, resource=resource))
        return write_manifest(stage, {**catalog, 'mode': 'ckan'}, files)

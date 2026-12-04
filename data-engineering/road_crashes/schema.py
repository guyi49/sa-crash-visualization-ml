from dataclasses import dataclass


@dataclass(frozen=True)
class Field:
    name: str
    source: str
    kind: str = 'TEXT'
    required: bool = False
    optional_header: bool = False


CRASH_FIELDS = (
    Field('report_id', 'REPORT_ID', required=True),
    Field('stats_area', 'Stats Area'), Field('suburb', 'Suburb'),
    Field('postcode', 'Postcode'), Field('lga_name', 'LGA Name'),
    Field('total_units', 'Total Units', 'INTEGER', True),
    Field('total_casualties', 'Total Cas', 'INTEGER', True),
    Field('total_fatalities', 'Total Fats', 'INTEGER', True),
    Field('total_serious_injuries', 'Total SI', 'INTEGER', True),
    Field('total_minor_injuries', 'Total MI', 'INTEGER', True),
    Field('crash_year', 'Year', 'INTEGER', True), Field('crash_month', 'Month', 'MONTH', True),
    Field('weekday', 'Day'), Field('crash_time', 'Time', 'TIME'),
    Field('area_speed', 'Area Speed', 'INTEGER'), Field('position_type', 'Position Type'),
    Field('horizontal_alignment', 'Horizontal Align'), Field('vertical_alignment', 'Vertical Align'),
    Field('other_feature', 'Other Feat'), Field('road_surface', 'Road Surface'),
    Field('moisture_condition', 'Moisture Cond'), Field('weather_condition', 'Weather Cond'),
    Field('day_night', 'DayNight'), Field('crash_type', 'Crash Type'),
    Field('unit_responsible', 'Unit Resp'), Field('entity_code', 'Entity Code'),
    Field('csef_severity', 'CSEF Severity'), Field('traffic_controls', 'Traffic Ctrls'),
    Field('dui_involved', 'DUI Involved'), Field('drugs_involved', 'Drugs Involved'),
    Field('location_x', 'ACCLOC_X', 'REAL'), Field('location_y', 'ACCLOC_Y', 'REAL'),
    Field('unique_location', 'UNIQUE_LOC'),
    Field('crash_datetime_local', 'Crash Date Time', 'DATETIME', optional_header=True),
)

UNIT_FIELDS = (
    Field('report_id', 'REPORT_ID', required=True), Field('unit_number', 'Unit No', 'KEY', True),
    Field('unit_casualties', 'No Of Cas', 'INTEGER', True),
    Field('vehicle_registration_state', 'Veh Reg State'), Field('unit_type', 'Unit Type'),
    Field('vehicle_year', 'Veh Year', 'MASKED_INT'), Field('direction_of_travel', 'Direction Of Travel'),
    Field('sex', 'Sex'), Field('age', 'Age', 'MASKED_INT'), Field('licence_state', 'Lic State'),
    Field('licence_class', 'Licence Class'), Field('licence_type', 'Licence Type'),
    Field('towing', 'Towing'), Field('unit_movement', 'Unit Movement'),
    Field('number_occupants', 'Number Occupants', 'MASKED_INT'), Field('postcode', 'Postcode'),
    Field('rollover', 'Rollover'), Field('fire', 'Fire'),
)

CASUALTY_FIELDS = (
    Field('report_id', 'REPORT_ID', required=True), Field('unit_number', 'UND_UNIT_NUMBER', 'KEY', True),
    Field('casualty_number', 'CASUALTY_NUMBER', 'KEY', True), Field('casualty_type', 'Casualty Type'),
    Field('sex', 'Sex'), Field('age', 'AGE', 'MASKED_INT'), Field('position_in_vehicle', 'Position In Veh'),
    Field('thrown_out', 'Thrown Out'), Field('injury_extent', 'Injury Extent'), Field('seat_belt', 'Seat Belt'),
    Field('helmet', 'Helmet'), Field('hospital', 'Hospital'),
)

TABLES = (
    ('crash', 'crash', CRASH_FIELDS, ('report_id',), ''),
    ('unit', 'units', UNIT_FIELDS, ('report_id', 'unit_number'),
     ', FOREIGN KEY (report_id) REFERENCES crash (report_id)'),
    ('casualty', 'cas', CASUALTY_FIELDS, ('report_id', 'unit_number', 'casualty_number'),
     ', FOREIGN KEY (report_id, unit_number) REFERENCES unit (report_id, unit_number)'),
)


def create_schema(db):
    db.execute('''CREATE TABLE source_file (
        file_id INTEGER PRIMARY KEY, relative_path TEXT NOT NULL UNIQUE,
        target_table TEXT NOT NULL, sha256 TEXT NOT NULL, row_count INTEGER NOT NULL
    ) STRICT''')
    types = {'MONTH': 'INTEGER', 'MASKED_INT': 'INTEGER', 'KEY': 'TEXT',
             'TIME': 'TEXT', 'DATETIME': 'TEXT'}
    for table, _, fields, key, foreign in TABLES:
        columns = [f'{field.name} {types.get(field.kind, field.kind)}'
                   + (' NOT NULL' if field.required else '') for field in fields]
        if table == 'crash':
            columns.append('crash_hour INTEGER CHECK (crash_hour BETWEEN 0 AND 23)')
        columns.extend(('source_file_id INTEGER NOT NULL REFERENCES source_file (file_id)',
                        'source_row INTEGER NOT NULL'))
        db.execute(f'CREATE TABLE {table} ({", ".join(columns)}, '
                   f'PRIMARY KEY ({", ".join(key)}){foreign}) STRICT')
    db.executescript('''
        CREATE INDEX crash_year_month ON crash (crash_year, crash_month);
        CREATE VIEW monthly_crashes AS
        SELECT crash_year, crash_month, day_night, csef_severity,
               COUNT(*) AS crash_count, SUM(total_casualties) AS casualty_count,
               SUM(total_fatalities) AS fatality_count, SUM(total_serious_injuries) AS serious_injury_count,
               SUM(total_minor_injuries) AS minor_injury_count
        FROM crash GROUP BY crash_year, crash_month, day_night, csef_severity;
    ''')

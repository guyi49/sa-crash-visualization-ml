# South Australia Road Crash Analytics

A reproducible road-safety data project, rebuilt from my University of Sydney INFO5060 coursework. It turns South Australian government road crash releases into a validated dataset for Tableau, analysis and future modelling. The research goal is to help identify where and when prevention efforts are worth investigating, not to infer causes from crash counts alone. A future regional adapter can apply the same methodology to a Chinese locality without assuming its definitions match South Australia's.

**Current scope: data engineering review.** The original project, Tableau workbook and existing models remain unchanged. This is not a live feed or a published dashboard. See the [Chinese review brief](docs/review.zh.md), [ingestion design](docs/ingestion.zh.md) and [field dictionary](docs/data-dictionary.zh.md).

## Run locally

Requires Python 3.11+ and SQLite 3.37+ (included with most Python distributions). No third-party Python dependencies. Run commands from this directory.

```bash
python3 -m unittest discover -s tests -v
python3 -m road_crashes build \
  --source /path/to/legacy/data_process \
  --output artifacts/sa-2013-2022 \
  --years 2013:2022
```

Put raw crash, unit and casualty CSVs into `crash/`, `units/` and `cas/` inside the source directory. Use one release file per entity per year; do not combine overlapping releases, including 2018–2022 and 2019–2023. Or run `python3 -m road_crashes unpack --archive /path/to/release.zip --output data/raw/release` before `build`. The archive option can be repeated for disjoint releases.

| Path | Purpose |
| --- | --- |
| `road_crashes/schema.py` | Field mapping and SQLite tables/views |
| `road_crashes/etl.py` | CSV validation, normalisation, database build and quality report |
| `road_crashes/catalog.py` | CKAN discovery, explicit download and local archive ingestion |
| `tests/` | Synthetic tests; no external network or local project files required |
| `docs/` | Review notes, architecture and data dictionary |
| `artifacts/<snapshot>/` | Generated SQLite, aggregate CSV and JSON lineage; not source-controlled |

Each build creates a new snapshot or fails without replacing an existing one. `monthly_crashes.csv` is the review-ready aggregate. `road_crashes.sqlite` contains detailed relations, and `quality_report.json` records the source checksums, record counts and data-quality checks. Do not commit source archives, detailed data or generated databases until the relevant release terms have been verified.

**Source:** [Data.SA Road Crash Data package](https://data.sa.gov.au/data/dataset/21386a53-56a1-4edf-bd0b-61ed15f10acf), identified from original download metadata. The baseline is the archived 2013–2022 coursework data, not a statement about current official coverage.

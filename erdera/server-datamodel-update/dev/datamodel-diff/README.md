# MOLGENIS Metadata Diff

Compares two MOLGENIS metadata CSV exports (e.g. from two model versions) and produces an Excel report showing added rows, removed rows, changed column attributes, and schema differences.

## What it does

Given two CSV files of metadata — one export per MOLGENIS version — the script:

1. Loads both CSVs (all values treated as strings; whitespace trimmed; empty cells normalized to `""`).
2. Identifies columns that exist only in one of the two files.
3. Builds a unique row key from `tableName` + `columnName` (table-level rows, where `columnName` is empty, remain unique per table).
4. Computes:
    - **Added rows** — keys present in the new file but not the old one.
    - **Removed rows** — keys present in the old file but not the new one.
    - **Changed attributes** — for rows present in both files, every shared column (except tableName/columnName) whose value differs, recorded as one row per attribute change with old and new values.
5. Prints a summary to the console and writes everything to an Excel workbook.

The script also defines a PROFILE (default `"PATIENT_REGISTRY"`) used only in the output filename.

## Configuration

Edit these constants at the top of the script:

| Variable    | Default          | Purpose                                    |
|-------------|------------------|--------------------------------------------|
| OLD_FILE    | molgenis195.csv  | Path to the older metadata export          |
| NEW_FILE    | molgenis243.csv  | Path to the newer metadata export          |
| OLD_VERSION | v9.0.0           | Label for the old version (used in report) |
| NEW_VERSION | v9.1.0           | Label for the new version (used in report) |
| PROFILE     | PATIENT_REGISTRY | Name used in the output filename           |

## Requirements

- Python ≥ 3.10
- `pandas` ≥ 2.3.3
- `openpyxl` ≥ 3.1.5 (Excel writer backend)

## Running the script

### Option 1: uv (recommended — installs dependencies automatically)

The script includes PEP 723 inline script metadata, so uv resolves the dependencies on first run:

```
uv run diff.py
```

Dependencies are cached, so subsequent runs start instantly.

### Option 2: plain Python with a virtual environment

```
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install "pandas>=2.3.3" "openpyxl>=3.1.5"
python diff.py
```

## Example

Say you exported the full metadata table from MOLGENIS 9.0.0 (build 195) and 9.1.0 (build 243):

```
.
├── diff.py
├── molgenis195.csv
└── molgenis243.csv
```

Run:

```
uv run diff.py
```

Console output:

```
Columns only in v9.0.0: []
Columns only in v9.1.0: ['allowedValues']
Added rows:   52
Removed rows: 19
Changed attributes: 29
```

Output file:

```
PATIENT_REGISTRY_diff_v9.0.0_to_v9.1.0.xlsx
```

## Output workbook contents

| Sheet	| Contents |
| ---- | ----|
| `schema_columns` |	Side-by-side list of columns only in the old file vs. only in the new file |
| `added` | Rows (tables/columns) that exist only in the new export |
| `removed` |	Rows (tables/columns) that exist only in the old export |
| `changed_attributes` |	One row per attribute change: `tableName`, `columnName`, `attribute`, `old`, `new` |

To compare a different pair of exports, update `OLD_FILE`, `NEW_FILE`, `OLD_VERSION`, `NEW_VERSION`, and `PROFILE` accordingly — the output filename follows the pattern `{PROFILE}_diff_{OLD_VERSION}_to_{NEW_VERSION}.xlsx`.

## Notes and assumptions

- `Row key`: uniqueness relies on the combination `tableName|columnName`. If the same column name appears twice within one table in an export, indexing will raise a `ValueError` about duplicate index labels.
- `String comparison`: all values are compared as stripped strings, so a change from `TRUE` to `true` (case-only) will be reported as a change. Empty CSV cells and `NaN` are both normalized to `""` and compare equal.
- `Column-level comparison`: only columns present in both files are compared; dropped or newly introduced columns appear in the `schema_columns` sheet instead.
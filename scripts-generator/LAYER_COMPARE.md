# Layer comparison (raw vs stage vs cnfz)

`layer_compare.py` (also provided as `layer_compare.ipynb`) is a Databricks notebook. For each "table" it takes the same sample of keys from every layer, saves each layer's sample to CSV, and saves one side-by-side comparison CSV. It runs entirely in Databricks and needs no local Python.

A "table" can be a plain table name or a full SQL query. Differences between layers do not fail the run; only real errors do (bad query, missing column, no write access).

## Inputs
Set these as notebook widgets, or as job parameters with the same names.

| Widget | Meaning |
|---|---|
| `name` | Label for the comparison; also the output folder name |
| `key_columns` | Key columns, comma separated. Same names in every layer (capitalisation does not matter) |
| `raw`, `stage`, `cnfz` | Each is a table name (`catalog.schema.table`) or a one-line SQL query |
| `compare_columns` | Optional, comma separated. Columns whose values must match across layers. Empty (or `[]` / `null` / left out of the JSON) compares **every column that all layers have** (matched by name, ignoring case), except the key columns |
| `sample_size` | Keys to sample (1 to 100000, default 100) |
| `output_path` | Folder to write to, for example `/Volumes/my_catalog/etl/validation/samples` |
| `config_path` | Optional `.json` file (see below). When set, all widgets above are ignored |

Long queries and many tables belong in the config file, because a widget holds one line.

## Config file (several tables)
See `layer_compare_config.example.json`. Put it where Python can open it, such as `/Workspace/...` or `/Volumes/...`.

- Top level: `sample_size`, `output_path`, `layers`, `tables`. Everything except `tables` is a default for every table.
- `layers` maps a layer name to a table name or SQL query. `{name}` is replaced by the table's `name`, so one line covers all tables that follow the same naming.
- Each entry in `tables` can set `name`, `key_columns`, `compare_columns`, `layers`, `sample_size`, `output_path`. A table's `layers` only needs the layers it changes; the others come from the defaults.
- Unknown keys (top level or in a table) are rejected, so a typo is an error instead of being silently ignored. Such config errors, and a bad `sample_size`, stop the run before any table is compared. Errors while comparing a table (bad query, missing column, no write access) only fail that table.
- To drop a default layer for one table, set it to `""` or `null` in that table's `layers`. Layer names may use only letters, digits and `_`.
- Layers are compared in the order listed. The first layer supplies the sample. Two or more layers are required; you are not limited to three.

## What it does
1. **Sample:** the first layer's keys, taken in order of a hash of the key. The same keys are picked on every run.
2. **Layer CSVs:** for each layer, the rows for those keys go to `<output_path>/<name>/<name>_<layer>.csv`, for example `table_03/table_03_raw.csv`.
3. **Comparison CSV:** `<output_path>/<name>/<name>_compare.csv` has one row per sampled key: `<layer>_rows` (0 = missing, more than 1 = duplicates) and `<a>_eq_<b>` flags for every pair of layers, true when the compared columns match. If a column you list in `compare_columns` is missing from a layer, that table fails with an error naming the column.

`<name>` is the table's `name` from the widget or config, so it may only contain letters, digits, `_`, `.` and `-`. Each file is a single CSV with a header, named after the table and layer. A re-run overwrites the same names. Struct, array and map columns are written as JSON text.

```
<output_path>/table_03/
    table_03_raw.csv
    table_03_stage.csv
    table_03_cnfz.csv
    table_03_compare.csv
```

## Outputs
- A summary table with one row per table: sampled keys, `columns_compared`, `columns_not_shared` (columns that exist in only some layers and so were not compared, only filled in when comparing all columns), missing and duplicate keys per layer, mismatches per layer pair, and `SAME` or `DIFFERENCES`.
- Up to 20 problem keys per table.
- A one-line result from `dbutils.notebook.exit`, for example `Layer comparison completed: 3 table(s) compared, 2 same, 1 with differences, 0 error(s)`.

When several tables are listed, the others still run if one fails, and the run is failed at the end with every error message.

## Notes
- The first layer is read to pick the sample, and each layer's query runs a couple more times (CSV and counts), so heavy queries cost that many runs.
- Values are compared as text, so a type difference such as `1` and `1.0` is a mismatch. When comparing all columns, columns that are expected to differ between layers (load timestamps, batch ids, transformed values) will show as mismatches; list the columns you want in `compare_columns` instead.
- `generate_compare.py` (the SQL generator) cannot see the table schemas, so it still compares only the columns listed in `compare_columns` and compares presence and row counts when the list is empty.
- A key that does not exist in the first layer is never sampled, so rows that exist only in later layers are not found.
- Rows with a null in any key column are never sampled (a null never matches in a join, so they would always look different). Use the primary key check notebook (`pk_check.py`) for nulls.
- Key columns should have the same type in every layer. If they differ (for example string and int), Spark converts them to join, which can fail for values that do not convert.
- Binary columns are written as hex text, and struct, array, map and variant columns as text (JSON where possible).
- The query output must not have duplicate column names.

# scripts-generator

Generates one Databricks SQL incremental-load script per table (control record, incremental MERGE, watermark, validation, close) from `config/tables.yaml` and Jinja templates.

```bash
pip install jinja2 pyyaml
python generate.py                  # all tables -> out/ (plus out/_setup.sql)
python generate.py --only table_03
```

- `config/tables.yaml`: one entry per table; names are placeholders. Defaults, step order, and variants are set here.
- `templates/steps/`: one file per step; `steps/<step>/<variant>.sql.j2` for variants.
- `templates/strategies/`: watermark strategies (`max_ts`, `max_id`).
- Per-table overrides: `steps:` (order), `variants:`, or inline `{sql: ...}` steps.

Generated SQL is untested on Databricks; requires a runtime with SQL scripting support. Run `out/_setup.sql` once first.

## "Table" can be a query

Put the real SQL in `queries/<table>/<name>.sql`; it is used in place of the plain table.

- `source.sql` -> the query feeding the incremental load (`generate.py`). Its output must include the key and watermark columns.
- `raw.sql`, `stage.sql`, `cnfz.sql` -> the query for each layer (`generate_compare.py`). Names match `compare.layers` in the config.
- No file means the generator falls back to `<catalog>.<schema>.<table>`.

## Layer comparison (raw vs stage vs cnfz)

```bash
python generate_compare.py                 # all tables -> out/compare/
python generate_compare.py --only table_03
```

Each script picks `compare.sample_size` keys (repeatable: ordered by key hash, so every run samples the same keys), then writes CSVs under `compare.output_path/<table>/`:
`raw/`, `stage/`, `cnfz/` (the sampled rows) and `_compare/` (one row per key: row counts per layer, plus `a_eq_b` flags when `compare_columns` is set). Spark writes a `part-*.csv` file inside each folder; re-running overwrites.
The key column names must be the same in every layer's query.

## No local Python? Use the notebook

`layer_compare.py` / `layer_compare.ipynb` does the layer comparison entirely inside Databricks (no generator step, nothing to install). See `LAYER_COMPARE.md` and `layer_compare_config.example.json`. Import it through a Databricks Git folder or upload the file.

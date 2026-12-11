# Databricks notebook source
# MAGIC %md
# MAGIC # Layer comparison: raw vs stage vs cnfz
# MAGIC For one or more "tables" (each can be a plain table or a full SQL query), take the same sample of keys from every layer, save each layer's sample to CSV, and save a side-by-side comparison CSV.
# MAGIC
# MAGIC Runs entirely in Databricks, with no local Python needed. A difference between layers does not fail the run. Only a real error does (bad query, missing column, no write access). Details: `LAYER_COMPARE.md`.

# COMMAND ----------

dbutils.widgets.text("name", "")              # label for this comparison, used as the output folder name
dbutils.widgets.text("key_columns", "")       # comma separated, e.g. order_id,line_no (same names in every layer)
dbutils.widgets.text("raw", "")               # table name (catalog.schema.table) or a one-line SQL query
dbutils.widgets.text("stage", "")
dbutils.widgets.text("cnfz", "")
dbutils.widgets.text("compare_columns", "")   # optional, comma separated; empty = compare every column the layers share
dbutils.widgets.text("sample_size", "100")    # number of keys to sample
dbutils.widgets.text("output_path", "")       # folder to write CSVs to, e.g. /Volumes/my_catalog/etl/validation/samples
dbutils.widgets.text("config_path", "")       # optional .json file for several tables / long queries; replaces the widgets above

NAME = dbutils.widgets.get("name").strip()
KEY_COLUMNS = dbutils.widgets.get("key_columns")
WIDGET_LAYERS = {l: dbutils.widgets.get(l) for l in ("raw", "stage", "cnfz")}
COMPARE_COLUMNS = dbutils.widgets.get("compare_columns")
SAMPLE_SIZE = dbutils.widgets.get("sample_size").strip()
OUTPUT_PATH = dbutils.widgets.get("output_path").strip()
CONFIG_PATH = dbutils.widgets.get("config_path").strip()

# COMMAND ----------

import itertools
import json
import re

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T

MAX_SAMPLE = 100000
TABLE_KEYS = {"name", "key_columns", "compare_columns", "layers", "sample_size", "output_path"}


def as_list(v):
    """Accept a list or a comma separated string; trim spaces and backticks."""
    items = v if isinstance(v, list) else str(v or "").split(",")
    return [str(i).strip().strip("`").strip() for i in items if str(i).strip().strip("`").strip()]


def build_targets():
    """Return a list of fully resolved comparison settings, one per table."""
    if CONFIG_PATH:
        with open(CONFIG_PATH, encoding="utf-8-sig") as f:
            cfg = json.load(f)
        if not isinstance(cfg, dict) or not cfg.get("tables"):
            raise ValueError('config_path must hold a JSON object with a non-empty "tables" list')
        defaults = {k: v for k, v in cfg.items() if k != "tables"}
        unknown = set(defaults) - TABLE_KEYS
        if unknown:
            raise ValueError(f"unknown top-level keys {sorted(unknown)}; allowed: {sorted(TABLE_KEYS | {'tables'})}")
        tables = cfg["tables"]
    else:
        defaults = {}
        tables = [{"name": NAME, "key_columns": KEY_COLUMNS, "compare_columns": COMPARE_COLUMNS,
                   "layers": {l: s for l, s in WIDGET_LAYERS.items() if s.strip()},
                   "sample_size": SAMPLE_SIZE, "output_path": OUTPUT_PATH}]
    targets = []
    for t in tables:
        unknown = set(t) - TABLE_KEYS
        if unknown:
            raise ValueError(f"table {t.get('name', '?')}: unknown keys {sorted(unknown)}; allowed: {sorted(TABLE_KEYS)}")
        m = {**defaults, **t}
        name = str(m.get("name", "")).strip()
        # A table lists only the layers it changes; the rest come from the defaults. {name} stands for the table name.
        merged = {**(defaults.get("layers") or {}), **(t.get("layers") or {})}
        # A blank or null layer drops that layer for this table
        layers = {l: str(s).replace("{name}", name) for l, s in merged.items() if s is not None and str(s).strip()}
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", name):
            raise ValueError(f"table name '{name}' is used in file names: use only letters, digits, _ . -")
        bad = [l for l in layers if not re.fullmatch(r"[A-Za-z0-9_]+", l)]
        if bad:
            raise ValueError(f"table '{name}': layer names {bad} may only use letters, digits and _")
        raw_n = m.get("sample_size")
        try:
            n = 100 if raw_n in (None, "") else int(raw_n)
        except (TypeError, ValueError):
            raise ValueError(f"table '{name}': sample_size must be a whole number, got {raw_n!r}")
        if not as_list(m.get("key_columns")) or len(layers) < 2 or not m.get("output_path"):
            raise ValueError(f"table '{name}': name, key_columns, output_path and at least 2 layers are required")
        if not 1 <= n <= MAX_SAMPLE:
            raise ValueError(f"table '{name}': sample_size must be between 1 and {MAX_SAMPLE}")
        targets.append({"name": name, "keys": as_list(m["key_columns"]), "compare": as_list(m.get("compare_columns")),
                        "layers": layers, "n": n, "out": str(m["output_path"]).rstrip("/")})
    names = [t["name"] for t in targets]
    if len(set(names)) != len(names):
        raise ValueError("duplicate table names in the config")
    return targets


def q(c):
    return f"`{c}`"


def read_layer(spec):
    """A bare name is read as a table; anything else is run as a query."""
    s = spec.strip().rstrip(";").strip()
    if not s:
        raise ValueError("empty table or query")
    return spark.table(s) if re.fullmatch(r"[\w.`-]+", s) else spark.sql(s)


def resolve(df, cols, layer):
    """Match column names without regard to case; list the real columns if one is missing."""
    real = {c.lower(): c for c in df.columns}
    missing = [c for c in cols if c.lower() not in real]
    if missing:
        raise ValueError(f"{layer}: column(s) {missing} not found; columns are {df.columns}")
    return [real[c.lower()] for c in cols]


def is_complex(dtype):
    return isinstance(dtype, (T.StructType, T.ArrayType, T.MapType))


def needs_text(dtype):
    """Types the CSV writer cannot take as they are."""
    return is_complex(dtype) or isinstance(dtype, T.BinaryType) or dtype.simpleString() == "variant"


def as_text(df, c):
    col, dtype = F.col(q(c)), df.schema[c].dataType
    if is_complex(dtype):
        return F.to_json(col)
    return F.hex(col) if isinstance(dtype, T.BinaryType) else col.cast("string")


def csv_safe(df):
    """CSV cannot hold struct/array/map/binary/variant columns, so write those as text (JSON or hex)."""
    return df.select([as_text(df, c).alias(c) if needs_text(df.schema[c].dataType) else F.col(q(c)) for c in df.columns])


def write_csv(df, folder, filename):
    """Write df as ONE csv named `filename` inside `folder` (Spark would call it part-0000-<id>.csv)."""
    tmp = f"{folder}/_tmp_{filename}"
    try:
        df.coalesce(1).write.mode("overwrite").option("header", "true").csv(tmp)
        parts = [f.path for f in dbutils.fs.ls(tmp) if f.name.startswith("part-") and f.name.endswith(".csv")]
        if len(parts) != 1:
            raise RuntimeError(f"expected one csv part file in {tmp}, found {len(parts)}")
        dbutils.fs.rm(f"{folder}/{filename}")
        dbutils.fs.mv(parts[0], f"{folder}/{filename}")
    finally:
        dbutils.fs.rm(tmp, True)


def compare_table(t):
    name, keys, n, out = t["name"], t["keys"], t["n"], t["out"]
    names = list(t["layers"])
    dfs = {l: read_layer(s) for l, s in t["layers"].items()}
    kcols = {l: resolve(df, keys, l) for l, df in dfs.items()}

    # Layers use the key names as typed in the config, whatever their own capitalisation
    for l in names:
        for actual, canon in zip(kcols[l], keys):
            if actual != canon:
                dfs[l] = dfs[l].withColumnRenamed(actual, canon)
    # Columns to compare. An explicit list is used as given. An empty list or null means every column that all
    # layers have (matched by name, ignoring case), except the keys. Resolved after the rename above.
    all_cols = {l: {c.lower() for c in df.columns} for l, df in dfs.items()}
    key_lower = {k.lower() for k in keys}
    if t["compare"]:
        cmp_names = t["compare"]
        not_compared = []
    else:
        shared = set.intersection(*all_cols.values()) - key_lower
        cmp_names = [c for c in dfs[names[0]].columns if c.lower() in shared]
        not_compared = sorted(set.union(*all_cols.values()) - set.intersection(*all_cols.values()) - key_lower)
    ccols = {l: resolve(df, cmp_names, l) for l, df in dfs.items()}

    # 1. Repeatable sample: keys of the first layer, in hash order. Pulled to the driver so every layer sees the same keys.
    first = dfs[names[0]]
    # Rows with a null key are left out: a null never matches in a join, so they would always look different
    key_df = first.select(*[F.col(q(k)) for k in keys]).dropna().distinct()
    rows = key_df.orderBy(F.xxhash64(*[F.col(q(k)) for k in keys]), *[F.col(q(k)) for k in keys]).limit(n).collect()
    if not rows:
        raise ValueError(f"{names[0]} returned no rows to sample from")
    sample = F.broadcast(spark.createDataFrame(rows, key_df.schema))

    # 2. Save each layer's sampled rows, and count rows and hash the compared columns per key
    cmp_df = sample
    for l in names:
        sampled = dfs[l].join(sample, keys, "left_semi")
        write_csv(csv_safe(sampled), f"{out}/{name}", f"{name}_{l}.csv")
        aggs = [F.count(F.lit(1)).alias(f"{l}_rows")]
        if cmp_names:
            hashed = [F.coalesce(as_text(sampled, c), F.lit("<NULL>")) for c in ccols[l]]
            aggs.append(F.max(F.xxhash64(*hashed)).alias(f"{l}_hash"))
        cmp_df = cmp_df.join(sampled.groupBy(*[F.col(q(k)) for k in keys]).agg(*aggs), keys, "left")

    # 3. Side-by-side comparison, one row per sampled key
    pairs = list(itertools.combinations(names, 2)) if cmp_names else []
    cmp_df = cmp_df.select(
        *[F.col(q(k)) for k in keys],
        *[F.coalesce(F.col(f"{l}_rows"), F.lit(0)).alias(f"{l}_rows") for l in names],
        *[F.coalesce(F.col(f"{a}_hash") == F.col(f"{b}_hash"), F.lit(False)).alias(f"{a}_eq_{b}") for a, b in pairs],
    ).orderBy(*[F.col(q(k)) for k in keys])
    # Collected as plain Python rows (not toPandas) so large ids and far-future dates keep their exact values in the CSV
    result_rows = cmp_df.collect()
    write_csv(spark.createDataFrame(result_rows, cmp_df.schema), f"{out}/{name}", f"{name}_compare.csv")
    pdf = pd.DataFrame([{**{k: str(r[k]) for k in keys}, **{c: r[c] for c in cmp_df.columns if c not in keys}}
                        for r in result_rows])

    summary = {"table": name, "sampled_keys": len(pdf), "columns_compared": len(cmp_names),
               "columns_not_shared": ", ".join(not_compared)}
    problem = pd.Series(False, index=pdf.index)
    for l in names:
        summary[f"{l}_missing"] = int((pdf[f"{l}_rows"] == 0).sum())
        summary[f"{l}_duplicate_keys"] = int((pdf[f"{l}_rows"] > 1).sum())
        problem |= (pdf[f"{l}_rows"] != 1)
    for a, b in pairs:
        both = (pdf[f"{a}_rows"] > 0) & (pdf[f"{b}_rows"] > 0)
        bad = both & ~pdf[f"{a}_eq_{b}"].astype(bool)
        summary[f"{a}_vs_{b}_mismatch"] = int(bad.sum())
        problem |= bad
    summary["result"] = "SAME" if not problem.any() else "DIFFERENCES"
    return summary, pdf[problem].head(20)

# COMMAND ----------

summaries, problems, errors = [], {}, []
for target in build_targets():
    try:
        s, p = compare_table(target)
        summaries.append(s)
        if len(p):
            problems[target["name"]] = p
    except Exception as e:  # keep going so one bad table does not hide the rest
        errors.append(f"{target['name']}: {e}")
        print(f"ERROR {target['name']}: {e}")

summary_df = pd.DataFrame(summaries)
if len(summary_df):
    display(summary_df)
for table_name, p in problems.items():
    print(f"Sampled keys with a problem in {table_name} (up to 20; 0 rows = missing, >1 = duplicates):")
    display(p)

done = (f"Layer comparison completed: {len(summaries)} table(s) compared, "
        f"{sum(s['result'] == 'SAME' for s in summaries)} same, "
        f"{sum(s['result'] != 'SAME' for s in summaries)} with differences, {len(errors)} error(s)")
if errors:
    raise RuntimeError(done + "\n" + "\n".join(errors))
dbutils.notebook.exit(done)

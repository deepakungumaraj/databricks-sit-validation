"""Render one Databricks SQL script per table that samples the same keys from each layer
(raw, stage, cnfz), dumps each layer's sample to CSV, and dumps a side-by-side comparison CSV.

Reads the same config/tables.yaml as generate.py (uses `defaults.compare` and each table's
`name`, `pk`, optional `compare_columns`, `layer_tables`, `compare`).

Usage: python generate_compare.py [--config config/tables.yaml] [--out out/compare] [--only table_01 ...]
"""
import argparse
import itertools
import pathlib
import re
import sys

import yaml
from jinja2 import Environment, FileSystemLoader, StrictUndefined

from generate import read_query

ROOT = pathlib.Path(__file__).parent
env = Environment(loader=FileSystemLoader(ROOT / "templates"), undefined=StrictUndefined,
                  trim_blocks=True, lstrip_blocks=True, keep_trailing_newline=True)


def build(defaults, t):
    ctx = {**defaults, **t}
    ctx["compare"] = {**defaults.get("compare", {}), **t.get("compare", {})}
    for k in ("pk", "compare_columns"):   # accept "a,b" as well as [a, b]
        if isinstance(ctx.get(k), str):
            ctx[k] = [c.strip() for c in ctx[k].split(",") if c.strip()]
    return ctx


def validate(ctx):
    errs = [f"missing '{k}'" for k in ("name", "pk") if not ctx.get(k)]
    cmp = ctx["compare"]
    for k in ("sample_size", "output_path", "layers"):
        if not cmp.get(k):
            errs.append(f"compare.{k} is required")
    layers = cmp.get("layers") or []
    if len(layers) < 2:
        errs.append("compare.layers needs at least 2 layers")
    names = [l.get("name") for l in layers]
    if len(set(names)) != len(names):
        errs.append("duplicate layer names")
    for l in layers:
        for k in ("name", "catalog", "schema"):
            if not l.get(k):
                errs.append(f"layer {l} missing '{k}'")
    unknown = set(ctx.get("layer_tables", {})) - set(names)
    if unknown:
        errs.append(f"layer_tables names unknown layers: {sorted(unknown)}")
    return errs


def derive(ctx):
    pk, cmp = ctx["pk"], ctx["compare"]
    # A layer's "table" may really be a query: queries/<table>/<layer>.sql overrides the plain table
    layers = [{"name": l["name"],
               "ref": read_query(ctx["name"], l["name"]) or
               f"{l['catalog']}.{l['schema']}.{ctx.get('layer_tables', {}).get(l['name'], ctx['name'])}"}
              for l in cmp["layers"]]
    cols = ctx.get("compare_columns")
    names = [l["name"] for l in layers]

    select = [f"k.{c}" for c in pk]
    select += [f"coalesce({n}.row_count, 0) AS {n}_rows" for n in names]
    if cols:
        select += [f"coalesce({a}.row_hash = {b}.row_hash, false) AS {a}_eq_{b}"
                   for a, b in itertools.combinations(names, 2)]
    hash_expr = ", max(xxhash64(" + ", ".join(
        f"coalesce(CAST({c} AS STRING), '<NULL>')" for c in cols) + ")) AS row_hash" if cols else ""
    pk_list = ", ".join(pk)
    pk_not_null = " AND ".join(f"{c} IS NOT NULL" for c in pk)   # null keys never match in a join

    def on_clause(alias):
        return " AND ".join(f"k.{c} = {alias}.{c}" for c in pk)

    joins = [f"  LEFT JOIN (\n    SELECT {pk_list}, count(*) AS row_count{hash_expr}\n"
             f"      FROM {l['ref']}\n     WHERE {pk_not_null}\n     GROUP BY {pk_list}\n  ) AS {l['name']}\n"
             f"    ON {on_clause(l['name'])}" for l in layers]

    ctx.update(layers=layers, pk_list=pk_list, pk_not_null=pk_not_null, sample_size=cmp["sample_size"],
               out_dir=f"{cmp['output_path'].rstrip('/')}/{ctx['name']}",
               keys_view="sample_keys_" + re.sub(r"\W", "_", ctx["name"]),
               keys_join=lambda a, b: " AND ".join(f"{a}.{c} = {b}.{c}" for c in pk),
               compare_select=",\n       ".join(select), compare_joins="\n".join(joins),
               has_hash=bool(cols))
    return ctx


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=ROOT / "config" / "tables.yaml")
    ap.add_argument("--out", default=ROOT / "out" / "compare")
    ap.add_argument("--only", nargs="*")
    a = ap.parse_args()

    cfg = yaml.safe_load(open(a.config, encoding="utf-8"))
    out = pathlib.Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    tpl = env.get_template("compare/main.sql.j2")

    failed = False
    for t in cfg["tables"]:
        if a.only and t.get("name") not in a.only:
            continue
        ctx = build(cfg["defaults"], t)
        errs = validate(ctx)
        if errs:
            failed = True
            print(f"ERROR {t.get('name', '?')}: " + "; ".join(errs), file=sys.stderr)
            continue
        ctx = derive(ctx)
        (out / f"{ctx['name']}.sql").write_text(tpl.render(**ctx), encoding="utf-8")
        print(f"generated compare/{ctx['name']}.sql")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()

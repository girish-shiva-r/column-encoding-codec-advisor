"""Advisor step 2, first version: which columns each query uses, and how many queries read each column.

    python3 query_columns.py <manifest.json> <out.json> <query file or glob> ... [--skip q72 ...]
Matches whole words of each query's SQL against the manifest's column names. TPC-DS and BigBench name every column
with its table's prefix (ss_, wcs_ ...), so a word that is a column name means that column; an ambiguous name stops
the script. A query's name is its file name without .sql.
Output: {"queries": {query: [table.column, ...]}, "reads": {table.column: number of queries}}.
Each query counts once (the workload runs each query once per round).
shortcut: reads count whole columns, not the row groups a filter skips; Person 2's plan-based model replaces this."""
import glob, json, os, re, sys

args, skip = sys.argv[3:], set()
if "--skip" in args:
    args, skip = args[:args.index("--skip")], set(args[args.index("--skip") + 1:])
M = json.load(open(os.path.expanduser(sys.argv[1])))["tables"]
owner = {}
for t, d in M.items():
    for c, _ in d["schema"]:
        assert c.lower() not in owner, f"column {c} is in {owner.get(c.lower())} and {t}"
        owner[c.lower()] = f"{t}.{c}"

files = sorted(f for a in args for f in glob.glob(os.path.expanduser(a)))
assert files, "no query files"
queries = {}
for f in files:
    q = os.path.basename(f)[:-4]
    if q in skip:
        continue
    sql = re.sub(r"--[^\n]*", " ", open(f).read().lower())  # comments may name columns
    queries[q] = sorted({owner[w] for w in re.findall(r"[a-z_][a-z0-9_]*", sql) if w in owner})
reads = {}
for cols in queries.values():
    for c in cols:
        reads[c] = reads.get(c, 0) + 1
with open(sys.argv[2], "w") as out:
    json.dump({"queries": queries, "reads": dict(sorted(reads.items()))}, out, indent=1)
print(f"{len(queries)} queries, {len(reads)} of {len(owner)} columns read; most read: "
      + ", ".join(f"{c} {n}" for c, n in sorted(reads.items(), key=lambda x: -x[1])[:5]))

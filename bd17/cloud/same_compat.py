"""Exit 0 if every option the PC's codec check allows also works on the cluster (advise.py plans from the PC's list;
the cluster may read more). The "detail" part is ignored:
    python3 same_compat.py <pc compat.json> <cluster compat.json>"""
import json, sys

pc, cl = (json.load(open(p)) for p in sys.argv[1:3])
missing = []
for fmt, opts in pc.items():
    if fmt == "detail":
        continue
    for k, v in opts.items():
        c = cl.get(fmt, {}).get(k)
        if isinstance(v, list):
            missing += [f"{fmt} {k} {x}" for x in v if x not in (c or [])]
        elif v and not c:
            missing.append(f"{fmt} {k}")
extra = {f: {k: v for k, v in o.items()} for f, o in cl.items() if f != "detail"}
print("PC:", {f: o for f, o in pc.items() if f != "detail"}, "\ncluster:", extra)
if missing:
    sys.exit("allowed on the PC but not on the cluster: " + ", ".join(missing))
print("every PC option works on the cluster")

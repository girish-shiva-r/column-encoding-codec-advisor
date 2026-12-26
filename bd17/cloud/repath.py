"""Point a layout's manifest at another copy of the same tables:  python3 repath.py <manifest> <new prefix> [output file]"""
import json, os, sys
src, dst, out = sys.argv[1], sys.argv[2].rstrip("/"), sys.argv[3] if len(sys.argv) > 3 else sys.argv[1]
m = json.load(open(src))
for t, d in m["tables"].items():
    assert os.path.basename(d["path"]) == t, d["path"]
    d["path"] = f"{dst}/{t}"
with open(out + ".tmp", "w") as f:
    json.dump(m, f, indent=1)
os.replace(out + ".tmp", out)

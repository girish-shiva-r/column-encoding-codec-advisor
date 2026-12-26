"""Exit 0 if two compat_check.py results allow the same options (the "detail" part may differ):
    python3 same_compat.py <pc compat.json> <cluster compat.json>"""
import json, sys

a, b = ({k: v for k, v in json.load(open(p)).items() if k != "detail"} for p in sys.argv[1:3])
if a != b:
    sys.exit(f"differ:\n  PC      {a}\n  cluster {b}")
print("same:", a)

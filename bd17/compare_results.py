"""Compare one query's result rows from two engines. Row order is ignored (ties in ORDER BY may differ);
decimals may differ by rounding, since Hive and Spark pick different scales for averages.
Whole numbers (IDs, counts) must match exactly.
Self-check:  python3 compare_results.py"""
import math, re

def num(v):
    try:
        x = float(v)
    except ValueError:
        return None
    return x if math.isfinite(x) else None  # a name such as "Nan" stays text

def cell(v):
    return "NULL" if v is None else str(v).lower() if isinstance(v, bool) else str(v).strip()

def same(a, b):
    x, y = num(a), num(b)
    if re.fullmatch(r"-?\d+", a) and re.fullmatch(r"-?\d+", b):
        return int(a) == int(b)
    return a == b or (x is not None and y is not None and math.isclose(x, y, rel_tol=1e-5, abs_tol=1e-5))

def key(row):
    """Rounded first, so rounding noise cannot reorder rows; exact values then separate close IDs."""
    return [(1, 0.0, v) if num(v) is None else (0, float(f"{num(v):.4g}"), "") for v in row], [(1, 0.0) if num(v) is None else (0, num(v)) for v in row]

def difference(left, right):
    """None if the results agree, else a short description of the first difference."""
    if len(left) != len(right):
        return f"{len(left)} vs {len(right)} rows"
    for a, b in zip(sorted(left, key=key), sorted(right, key=key)):
        if len(a) != len(b) or not all(map(same, a, b)):
            return f"{a} vs {b}"
    return None

if __name__ == "__main__":
    assert difference([["1", "a"], ["2", "b"]], [["2.0", "b"], ["1.00", "a"]]) is None
    assert difference([["3.333333"]], [["3.3333333333"]]) is None
    assert difference([["0E-6", "NULL"]], [["0.000000", "NULL"]]) is None
    assert difference([["Nan", ""]], [["Nan", ""]]) is None
    assert difference([["0"]], [["NULL"]]) and difference([["535740.84"]], [["535741.84"]]) is None  # 2e-6 apart
    assert difference([["535740.84"]], [["535840.84"]]) and difference([], [["1"]])
    assert difference([["719122"]], [["719123"]])  # close IDs are different
    assert difference([["10004", "a"], ["10001", "a"]], [["10001", "a"], ["10004", "a"]]) is None
    assert [cell(v) for v in (None, True, " x ")] == ["NULL", "true", "x"]
    print("ok")

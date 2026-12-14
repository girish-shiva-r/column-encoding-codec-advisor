"""Checks for the plan parser and the weight formula. No Spark needed:
    python test_workload_model.py"""
import workload_model as M

PLAN = """== Physical Plan ==
AdaptiveSparkPlan (8)

(1) Scan parquet spark_catalog.default.store_sales
Output [4]: [ss_item_sk#46, ss_store_sk#51, ss_ticket_number#53, ss_net_paid_inc_tax#64]
Batched: true
Location: InMemoryFileIndex [file:/tmp/ss.parquet]
PushedFilters: [IsNotNull(ss_ticket_number), LessThan(ss_ticket_number,300), IsNotNull(ss_item_sk)]
ReadSchema: struct<ss_item_sk:int,ss_store_sk:int,ss_ticket_number:int,ss_net_paid_inc_tax:decimal(7,2)>

(2) Scan parquet
Output [2]: [i_item_sk#1, i_category#2]
ReadSchema: struct<i_item_sk:int,i_category:string>
"""
NODES = [{"nodeName": "Scan parquet ", "metrics": [{"name": "number of output rows", "value": "180"}]},
         {"nodeName": "Scan parquet spark_catalog.default.store_sales",
          "metrics": [{"name": "number of output rows", "value": "4,000"}]}]

[s] = M.parse_scans(PLAN, NODES)
assert s["cols"] == ["ss_item_sk", "ss_store_sk", "ss_ticket_number", "ss_net_paid_inc_tax"], s
assert s["filter_cols"] == ["ss_item_sk", "ss_ticket_number"], s
assert s["rows"] == 4000, s

qs = [{"f": 2, "time_s": 0.5, "scans": [{"cols": ["a", "b"], "share": 0.25}]},
      {"f": 1, "time_s": 1.0, "scans": [{"cols": ["b"], "share": 1.0}]}]
assert M.weights(qs, ["a", "b", "c"]) == {"a": 0.25, "b": 1.25, "c": 0.0}
assert M.weights(qs, ["a", "b", "c"], False, False) == {"a": 2, "b": 3, "c": 0.0}

print("ok")

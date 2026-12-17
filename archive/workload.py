"""Query workload shared by the pilot and the experiments: 12 recurring templates on
store_sales (table name `ss`) and 3 unseen ones. Written to run unchanged on Spark SQL and HiveQL."""
import random

DMIN, DMAX = 2450816, 2450816 + 1822
TEMPLATES = {  # name: (frequency in recurring workload, columns, sql builder)
 "T1_store_sales":  (10, lambda r: (a := r.randint(DMIN, DMAX - 90)) and f"SELECT ss_store_sk, sum(ss_ext_sales_price), sum(ss_net_profit) FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+r.randint(30,90)} GROUP BY ss_store_sk"),
 "T2_top_items":    (10, lambda r: (a := r.randint(DMIN, DMAX - 90)) and f"SELECT ss_item_sk, sum(ss_ext_sales_price) s, sum(ss_quantity) q FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+r.randint(30,90)} GROUP BY ss_item_sk ORDER BY s DESC LIMIT 100"),
 "T3_cust_spend":   (5,  lambda r: (a := r.randint(DMIN, DMAX - 365)) and f"SELECT ss_customer_sk, sum(ss_net_paid) p FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+365} GROUP BY ss_customer_sk ORDER BY p DESC LIMIT 100"),
 "T4_promo":        (5,  lambda r: (a := r.randint(DMIN, DMAX - 180)) and f"SELECT ss_promo_sk, sum(ss_ext_sales_price), sum(ss_coupon_amt) FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+180} AND ss_promo_sk IS NOT NULL GROUP BY ss_promo_sk"),
 "T5_basket":       (10, lambda r: (a := r.randint(DMIN, DMAX - 60)) and f"SELECT ss_store_sk, avg(q) FROM (SELECT ss_ticket_number, ss_store_sk, sum(ss_quantity) q FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+60} GROUP BY ss_ticket_number, ss_store_sk) t GROUP BY ss_store_sk"),
 "T6_margin":       (5,  lambda r: f"SELECT ss_store_sk, sum(ss_net_profit)/sum(ss_ext_sales_price), sum(ss_ext_wholesale_cost) FROM ss WHERE ss_store_sk <= {r.randint(4,12)} GROUP BY ss_store_sk"),
 "T7_price":        (5,  lambda r: (i := r.randint(1, 17000)) and f"SELECT ss_item_sk, avg(ss_list_price), avg(ss_sales_price), sum(ss_quantity) FROM ss WHERE ss_item_sk BETWEEN {i} AND {i+800} AND ss_sold_date_sk > {r.randint(DMIN, DMAX-400)} GROUP BY ss_item_sk"),
 "T8_discount":     (3,  lambda r: (a := r.randint(DMIN, DMAX - 120)) and f"SELECT ss_store_sk, sum(ss_ext_discount_amt)/sum(ss_ext_list_price) FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+120} GROUP BY ss_store_sk"),
 "T9_demo":         (3,  lambda r: (a := r.randint(DMIN, DMAX - 120)) and f"SELECT ss_hdemo_sk % 20 b, count(DISTINCT ss_cdemo_sk), sum(ss_ext_sales_price) FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+120} GROUP BY ss_hdemo_sk % 20"),
 "T10_addr":        (3,  lambda r: (a := r.randint(DMIN, DMAX - 120)) and f"SELECT ss_addr_sk % 50 b, sum(ss_net_paid) FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+120} GROUP BY ss_addr_sk % 50"),
 "T11_tax":         (1,  lambda r: (a := r.randint(DMIN, DMAX - 365)) and f"SELECT ss_store_sk, sum(ss_ext_tax), sum(ss_net_paid_inc_tax) FROM ss WHERE ss_sold_date_sk BETWEEN {a} AND {a+365} GROUP BY ss_store_sk"),
 "T12_hourly":      (1,  lambda r: f"SELECT floor(ss_sold_time_sk/3600) h, sum(ss_ext_sales_price) FROM ss WHERE ss_store_sk = {r.randint(1,12)} GROUP BY floor(ss_sold_time_sk/3600)"),
}
UNSEEN = {  # never in training: tests robustness to workload drift
 "U1_audit":        (1, lambda r: f"SELECT count(*), count(DISTINCT ss_receipt_code) FROM ss WHERE ss_status = '{r.choice(['RETURNED','CANCELLED'])}' AND ss_note LIKE '%{r.choice(['damaged','refund','warranty'])}%'"),
 "U2_returns":      (1, lambda r: (a := r.randint(DMIN, DMAX - 180)) and f"SELECT ss_item_sk, sum(ss_quantity) FROM ss WHERE ss_status = 'RETURNED' AND ss_sold_date_sk BETWEEN {a} AND {a+180} GROUP BY ss_item_sk ORDER BY 2 DESC LIMIT 50"),
 "U3_wholesale":    (1, lambda r: f"SELECT ss_item_sk % 100 b, avg(ss_wholesale_cost), sum(ss_ext_wholesale_cost) FROM ss GROUP BY ss_item_sk % 100"),
}

def make_queries(templates, seed, k):
    r = random.Random(seed)
    return [(name, f, tpl(r)) for name, (f, tpl) in templates.items() for _ in range(k)]

"""TPC-DS-shaped store_sales fact table (own generator, modelled on dsdgen's store_sales).
Rows are generated in ticket order like dsdgen: one ticket = ~10 line items sharing
date, time, customer, store, promo. Prices follow the TPC-DS derivation chain.
Three extra string columns stand in for the audit/text columns a real wide table carries."""
import os, numpy as np, pyarrow as pa, pyarrow.feather as feather, sys

N = int(sys.argv[1]) if len(sys.argv) > 1 else 4_000_000
rng = np.random.default_rng(42)

# tickets
items_per_ticket = rng.integers(1, 21, size=N // 10 + 1000)
ticket_of_row = np.repeat(np.arange(1, len(items_per_ticket) + 1), items_per_ticket)[:N]
T = ticket_of_row[-1]
def per_ticket(arr): return arr[ticket_of_row - 1]

date_sk = per_ticket(rng.integers(2450816, 2450816 + 1823, T))
time_sk = per_ticket(rng.integers(28800, 75600, T))
cust = per_ticket(rng.integers(1, 100_001, T)).astype(float)
cust[rng.random(N) < 0.04] = np.nan
cdemo = per_ticket(rng.integers(1, 1_920_801, T))
hdemo = per_ticket(rng.integers(1, 7201, T))
addr = per_ticket(rng.integers(1, 50_001, T))
store = per_ticket(rng.choice(np.arange(1, 13), T))
promo = per_ticket(rng.integers(1, 301, T)).astype(float)
promo[rng.random(N) < 0.04] = np.nan

item = rng.integers(1, 18_001, N)
qty = rng.integers(1, 101, N)
wholesale = np.round(rng.uniform(1, 100, N), 2)
list_price = np.round(wholesale * (1 + rng.uniform(0, 1, N)), 2)
sales_price = np.round(list_price * (1 - rng.uniform(0, 1, N)), 2)
ext_disc = np.round(qty * (list_price - sales_price), 2)
ext_sales = np.round(qty * sales_price, 2)
ext_whole = np.round(qty * wholesale, 2)
ext_list = np.round(qty * list_price, 2)
ext_tax = np.round(ext_sales * rng.choice(np.arange(0, 10) / 100, N), 2)
coupon = np.where(rng.random(N) < 0.8, 0.0, np.round(ext_sales * rng.uniform(0, 1, N), 2))
net_paid = np.round(ext_sales - coupon, 2)
net_paid_tax = np.round(net_paid + ext_tax, 2)
net_profit = np.round(net_paid - ext_whole, 2)

status = rng.choice(np.array(["COMPLETED", "RETURNED", "PENDING", "CANCELLED", "ONHOLD"]), N,
                    p=[0.86, 0.07, 0.04, 0.02, 0.01])
receipt = np.array([f"{x:016x}" for x in rng.integers(0, 2**63, N)])
vocab = np.array("the customer asked about delivery item was damaged refund issued store manager approved "
                 "loyalty points added gift wrap requested price match applied coupon expired late pickup "
                 "exchange size colour warranty card payment cash split tender".split())
sentences = np.array([" ".join(rng.choice(vocab, rng.integers(5, 16))) for _ in range(5000)])
note = np.where(rng.random(N) < 0.6, "", sentences[rng.integers(0, 5000, N)])

import pyarrow.compute as pc
def money(x):  # decimal(7,2) like TPC-DS, built exactly from integer cents
    cents = np.round(x * 100).astype(np.int64)
    words = np.empty((len(cents), 2), dtype=np.int64)
    words[:, 0] = cents; words[:, 1] = np.where(cents < 0, -1, 0)
    return pa.Array.from_buffers(pa.decimal128(7, 2), len(cents), [None, pa.py_buffer(words.tobytes())])

def i32(x): return pa.array(x, pa.int32())
def i32n(x): return pa.array(np.where(np.isnan(x), 0, x).astype(np.int32), pa.int32(), mask=np.isnan(x))

tbl = pa.table({
    "ss_sold_date_sk": i32(date_sk), "ss_sold_time_sk": i32(time_sk), "ss_item_sk": i32(item),
    "ss_customer_sk": i32n(cust), "ss_cdemo_sk": i32(cdemo), "ss_hdemo_sk": i32(hdemo),
    "ss_addr_sk": i32(addr), "ss_store_sk": i32(store), "ss_promo_sk": i32n(promo),
    "ss_ticket_number": pa.array(ticket_of_row, pa.int64()), "ss_quantity": i32(qty),
    "ss_wholesale_cost": money(wholesale), "ss_list_price": money(list_price),
    "ss_sales_price": money(sales_price), "ss_ext_discount_amt": money(ext_disc),
    "ss_ext_sales_price": money(ext_sales), "ss_ext_wholesale_cost": money(ext_whole),
    "ss_ext_list_price": money(ext_list), "ss_ext_tax": money(ext_tax), "ss_coupon_amt": money(coupon),
    "ss_net_paid": money(net_paid), "ss_net_paid_inc_tax": money(net_paid_tax),
    "ss_net_profit": money(net_profit),
    "ss_status": pa.array(status), "ss_receipt_code": pa.array(receipt), "ss_note": pa.array(note),
})
feather.write_feather(tbl, os.environ.get("BD17_DIR", "/tmp/bd17exp") + "/store_sales.arrow", compression="uncompressed")
print(tbl.num_rows, "rows,", tbl.num_columns, "cols,", round(tbl.nbytes / 1e6), "MB in memory")

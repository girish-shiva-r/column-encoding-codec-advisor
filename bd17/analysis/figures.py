"""Report figures (PNG, light, 200 dpi). Run in the bd17-report container after tables.py."""
import os, sys; B = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path[:0] = [B, os.path.dirname(os.path.abspath(__file__))]; os.chdir(os.path.join(B, "../results/bigbench_sf30"))
import os, sys; os.environ["MPLCONFIGDIR"] = "/tmp"
import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, Patch
import tables as T, significance as sig
plt.rcParams.update({"font.family": "Liberation Sans", "font.size": 9.5, "text.color": "#191919", "axes.labelcolor": "#666666", "xtick.color": "#666666", "ytick.color": "#191919", "axes.edgecolor": "#d9d9d9"})
PAPER, OURS, ABL = "#257de0", "#f47230", "#00b894"
NAME = {"default": "default", "none": "no codec", "snappy": "Snappy", "advisor": "advisor", "stats": "statistics only"}
nice = lambda l: ("ORC " if l.startswith("orc") else "Parquet ") + NAME[l.split("_", 1)[1]]
col = lambda l: OURS if "advisor" in l else ABL if "stats" in l else PAPER
def clean(ax):
    for s in ("top", "right", "left"): ax.spines[s].set_visible(False)
    ax.tick_params(length=0); ax.set_axisbelow(True); ax.grid(axis="x", color="#ececec", lw=.8)
def legend(fig, y): fig.legend(handles=[Patch(color=PAPER, label="Base paper's layouts"), Patch(color=OURS, label="Our advisor"), Patch(color=ABL, label="Ablation: statistics only")], loc="lower center", ncol=3, frameon=False, bbox_to_anchor=(.5, y))
def bars(ax, items, fmt, title, unit):
    for i, (l, v) in enumerate(items): ax.barh(i, v, .62, color=col(l)); ax.text(v, i, " " + fmt(v), va="center", fontsize=8.5)
    ax.set_yticks(range(len(items)), [nice(l) for l, _ in items]); ax.invert_yaxis(); clean(ax); ax.set_title(title, loc="left", fontsize=10.5, fontweight="bold"); ax.set_xlabel(unit); ax.set_xlim(0, max(v for _, v in items) * 1.15)
fig, ax = plt.subplots(1, 2, figsize=(9.2, 4.1))
for a, (b, sf) in zip(ax, (("BigBench", 30), ("TPC-DS", 10))): bars(a, [(l, T.SIZE[b][l] / 1e9) for l in T.L], lambda v: f"{v:.1f}", f"{b}, scale factor {sf}", "Size of all tables, GB")
legend(fig, -.02); fig.tight_layout(rect=(0, .05, 1, 1)); fig.savefig("figures/storage.png", dpi=200); plt.close(fig)
for b in T.FILES:
    t = T.totals(b); fig, ax = plt.subplots(1, 2, figsize=(9.2, 4.1))
    for a, e in zip(ax, ("spark", "hive")): bars(a, [(l, t[e, l]["query"] / 60) for l in T.L if (e, l) in t], lambda v: f"{v:.1f}", {"spark": "Spark SQL", "hive": "Hive"}[e], "Query time of all queries, minutes")
    legend(fig, -.02); fig.tight_layout(rect=(0, .05, 1, 1)); fig.savefig(f"figures/time_{b.lower().replace('-', '')}.png", dpi=200); plt.close(fig)
fig, ax = plt.subplots(1, 2, figsize=(9.2, 3.9), sharex=True)
for a, b in zip(ax, T.FILES):
    r = {(x["engine"], x["advisor"], x["baseline"]): x for x in sig.tests(T.load(b), "query")}; y, ticks = 0, []
    for e in ("spark", "hive"):
        for f in ("orc", "parquet"):
            for c in ("default", "none", "snappy"):
                x = r[e, f + "_advisor", f"{f}_{c}"]; v = (x["median_speedup"] - 1) * 100; real = x["p_holm"] < .05
                a.barh(y, v, .62, color=(OURS if v > 0 else "#6a4ce2") if real else "#c9c9c9"); ticks.append((y, f"{e.capitalize()}: {'ORC' if f == 'orc' else 'Parquet'} vs {NAME[c]}")); y += 1
        y += .7
    a.set_yticks(*zip(*ticks)); a.invert_yaxis(); clean(a); a.axvline(0, color="#8a8a8a", lw=1); a.set_title(b, loc="left", fontsize=10.5, fontweight="bold"); a.set_xlabel("Typical query faster (+) or slower (−), %")
fig.legend(handles=[Patch(color=OURS, label="Advisor faster (significant)"), Patch(color="#6a4ce2", label="Advisor slower (significant)"), Patch(color="#c9c9c9", label="No significant difference")], loc="lower center", ncol=3, frameon=False, bbox_to_anchor=(.5, -.02))
fig.tight_layout(rect=(0, .06, 1, 1)); fig.savefig("figures/speed_significance.png", dpi=200); plt.close(fig)
# block diagram
fig, ax = plt.subplots(figsize=(9.2, 5.6)); ax.set_xlim(0, 100); ax.set_ylim(0, 62); ax.axis("off")
def box(x, y, w, h, head, body, c="#eef4fc", e="#257de0"):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0,rounding_size=1.2", fc=c, ec=e, lw=1.2)); ax.text(x + w / 2, y + h - 2.4, head, ha="center", va="center", fontsize=9.5, fontweight="bold"); ax.text(x + w / 2, (y + h - 4.4 + y) / 2, body, ha="center", va="center", fontsize=8.2, color="#444444", linespacing=1.25)
def arrow(x1, y1, x2, y2): ax.annotate("", (x2, y2), (x1, y1), arrowprops=dict(arrowstyle="-|>", color="#666666", lw=1.3, shrinkA=0, shrinkB=0))
box(36, 48, 28, 13, "Benchmark data", "BigBench SF30, TPC-DS SF10\ncopied to one Parquet base copy"); box(1, 48, 28, 13, "Benchmark queries", "30 BigBench queries\n102 TPC-DS queries"); box(71, 48, 28, 13, "Compatibility check", "options that both Hive 3.1.3\nand Spark 3.5.3 read correctly")
O = dict(c="#fef1ea", e="#f47230")
box(36, 29, 28, 13, "2. Column profiling", "distinct values, runs, order,\nentropy, dictionary size", **O); box(1, 29, 28, 13, "1. Workload model", "how many queries\nread each column", **O); box(71, 29, 28, 13, "3. Cost measurement", "size and decode time of each column\nunder every allowed option", **O)
box(22, 14.5, 56, 9.5, "4. Decision", "time = reads × (size ÷ disk speed + decode time); the fastest option wins", **O)
box(1, 0, 28, 10, "Base paper's 6 layouts", "ORC, Parquet: default,\nno codec, Snappy"); box(36, 0, 28, 10, "5. Advisor layouts", "Parquet: per column\nORC: per table and text column", **O); box(71, 0, 28, 10, "Evaluation", "size, query time, CPU time on\nHive and Spark; significance test")
arrow(15, 48, 15, 42); arrow(50, 48, 50, 42); arrow(85, 48, 85, 42); arrow(64, 35.5, 71, 35.5)
ax.plot([15, 15, 22], [29, 19.2, 19.2], color="#666666", lw=1.3); arrow(21, 19.2, 22, 19.2)
ax.plot([85, 85, 78], [29, 19.2, 19.2], color="#666666", lw=1.3); arrow(79, 19.2, 78, 19.2); arrow(50, 14.5, 50, 10); arrow(64, 5, 71, 5)
ax.plot([15, 15, 85], [0, -2.2, -2.2], color="#666666", lw=1.3); arrow(85, -2.2, 85, 0); ax.set_ylim(-3.5, 62)
fig.tight_layout(); fig.savefig("figures/block_diagram.png", dpi=200); plt.close(fig)

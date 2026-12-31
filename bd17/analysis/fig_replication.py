"""Figure: time ORC saves against Parquet, base paper beside our replication."""
import os, sys; B = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); sys.path[:0] = [B, os.path.dirname(os.path.abspath(__file__))]; os.chdir(os.path.join(B, "../results/bigbench_sf30"))
os.environ["MPLCONFIGDIR"]="/tmp"
import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt; from matplotlib.patches import Patch
import paper_compare as P, tables as T, significance as sig
plt.rcParams.update({"font.family":"Liberation Sans","font.size":9.5,"text.color":"#191919","axes.edgecolor":"#d9d9d9","xtick.color":"#191919","ytick.color":"#666666"})
m=sig.medians(T.load("BigBench"),"query"); qs=P.G["All 30"]; fig,ax=plt.subplots(1,2,figsize=(9.2,3.5),sharey=True)
for a,e in zip(ax,("hive","spark")):
    p=P.P[e]["All 30"]
    for i,c in enumerate(P.C):
        v=[(1-p[2*i]/p[2*i+1])*100,(1-sum(m[e,"orc_"+c,q] for q in qs)/sum(m[e,"parquet_"+c,q] for q in qs))*100]
        for j,(x,col) in enumerate(zip(v,("#257de0","#f47230"))):
            a.bar(i+(j-.5)*.36,x,.33,color=col); a.text(i+(j-.5)*.36,x+(.5 if x>=0 else -.5),f"{x:+.1f}",ha="center",va="bottom" if x>=0 else "top",fontsize=8.5)
    a.axhline(0,color="#8a8a8a",lw=1); a.set_xticks(range(3),["Default","No codec","Snappy"]); a.set_title({"hive":"Hive","spark":"Spark SQL"}[e],loc="left",fontsize=10.5,fontweight="bold")
    for s in ("top","right","left","bottom"): a.spines[s].set_visible(False)
    a.tick_params(length=0); a.set_axisbelow(True); a.grid(axis="y",color="#ececec",lw=.8); a.set_ylim(-9,26)
ax[0].set_ylabel("Time ORC saves against Parquet, %",color="#666666")
fig.legend(handles=[Patch(color="#257de0",label="Base paper"),Patch(color="#f47230",label="Our replication")],loc="lower center",ncol=2,frameon=False,bbox_to_anchor=(.5,-.02)); fig.tight_layout(rect=(0,.06,1,1)); fig.savefig("figures/replication.png",dpi=200)

# BD-17 plan, Person 1: BigBench

Updated 26 December 2026.

## The job

Person 1 repeats the paper's experiment on BigBench and tests our advisor against it, on their own Google Cloud account.

| Item | Plan |
| --- | --- |
| Data | BigBench, scale factor 30 (9.2 GB packed, already on the PC) |
| Layouts | 8: the paper's 6, plus our 2 (`orc_advisor`, `parquet_advisor`) |
| Queries | All 30, on Hive and on Spark |
| Rounds | 3, as in the paper |
| Timed runs | 30 × 2 × 8 × 3 = 1,440 |
| Measured | Storage size, query time, CPU time |
| Cluster | Dataproc 2.2.90, 1 master and 3 workers, `n2-standard-2`, 100 GB disk each |
| Tables stored in | HDFS, 2 copies: about 136 GB for all 8 layouts (estimate) |
| Brief objectives covered | Replication, profiling, advisor, evaluation |

## Day by day

The plan uses about 84 cluster hours and ₹4,200 of the ₹27,732 credit. Hours are estimates until the practice run.

| Date | Work | Cluster hours | Credit |
| --- | --- | --- | --- |
| 26 Dec | Account, cloud scripts, upload, small test | 6 | ₹300 |
| 27 Dec, until noon | Build 8 layouts, practice run, decide the size | 12 | ₹600 |
| 27 Dec, from noon | Round 1 starts | 12 | ₹600 |
| 28 Dec | Round 1 ends, round 2 | 24 | ₹1,205 |
| 29 Dec | Round 2 ends, round 3 | 24 | ₹1,205 |
| 30 Dec | Reruns until midday, save results, delete cluster, write report | 6 | ₹300 |
| 31 Dec | Final read and submission | 0 | ₹0 |

The timed window is 60 hours, so a run may take 2.5 minutes on average, including clearing the cache and restarting Hive.

A running cluster costs about ₹50 an hour: machines $0.39, Dataproc fee $0.08, disks $0.05, addresses $0.02. A stopped cluster costs about ₹122 a day for its disks.

## Steps in order

**26 Dec: get ready**

- [ ] Send the latest scripts to GitHub, so both people start from the same version
- [ ] Open the free trial, connect the PC to it, run `setup_gcp.sh`
- [ ] Confirm the BigBench licence allows a private copy on the holder's own cloud account
- [ ] Make the cloud version of `timed_run.py`: no Docker, HDFS paths, cache cleared on every machine, results saved to the bucket as it runs
- [ ] Upload the BigBench 30 base copy, queries and helper files to the private bucket
- [ ] Upload the TPC-DS files to Person 2's bucket
- [ ] Make BigBench 10 on the PC, ready as the fallback
- [ ] Start the cluster and check a few queries at scale factor 1

**27 Dec, morning: build and practise**

- [ ] Measure disk speed and column costs on the cluster, then make the advisor's plan
- [ ] Build all 8 layouts in HDFS and back them up to the bucket
- [ ] Check row counts, codecs and storage sizes
- [ ] Check answers on both engines, with extra care on q18 and q19
- [ ] Time a sample of queries at scale factor 30, then decide the size at noon

**27 Dec, noon, to 29 Dec: timed runs**

- [ ] Round 1
- [ ] Round 2
- [ ] Round 3

**30 to 31 Dec: finish**

- [ ] Rerun failures and report every attempt
- [ ] Copy results to the PC, then delete the cluster
- [ ] Write the replication and BigBench sections
- [ ] Join both halves of the report and submit

## Overlap with Person 2

No timed run is done twice: Person 1 runs only BigBench and Person 2 runs only TPC-DS. Both use the same 8 layout types, but on different data.

| Work | Who does it |
| --- | --- |
| Cloud version of `timed_run.py` | Done for TPC-DS by Person 2 (`BD17_CLUSTER=1`, branch `deepak-tpcds-run`); Person 1 adds the BigBench part |
| `cluster.sh` changes and the script that loads HDFS | Person 2, once, for both |
| Codec and encoding check on the cluster (`compat_check.py`) | Person 2, once; both clusters run the same software |
| Cluster setup, disk speed, column costs | Each person, because each needs their own; a few hours at most (estimate) |
| Timed runs and results | Each person, own benchmark only |

**Person 1 gives Person 2:** the TPC-DS 10 base copy (4 GB), its column profile, the scale factor 1 test copy, and the cloud `timed_run.py`.

**Person 1 gets from Person 2:** the finished cluster and HDFS scripts, the codec check result, and the TPC-DS results.

The buckets stay separate. Storage costs only a few rupees a day, and BigBench files must stay with the licence holder.

## Rules and fallbacks

| If this happens | Do this |
| --- | --- |
| Practice runs average over 2.5 minutes | Drop to scale factor 10 and keep 3 rounds |
| HDFS gets too full | Keep 1 copy instead of 2, for every layout |
| A Hive query fails | Restart Hive, run it again, keep both attempts |
| q18 or q19 fails at random | Restart Hive before each of them |
| The cluster breaks | Make a new one and reload the layouts from the bucket |

- Turn off the cluster's auto-delete before loading HDFS. Today it deletes itself after 1 idle hour or 8 hours in total.
- Leave the cluster on while testing, stop it for long breaks, and delete it only after the results are saved.
- Clear the cache on every machine before each timed query.
- Keep the same settings for a query on every layout.
- Never press "Upgrade" on the trial account.
- Keep the BigBench kit, queries, profiles, costs and result files out of GitHub and Person 2's bucket. The generator stays on the PC.

The report must say: "Our workloads are derived from TPC-DS and TPCx-BB. The results are not comparable to published TPC Benchmark Results, as they do not follow the full TPC specifications."

## Learned on the TPC-DS cluster (26 Dec), for BigBench too

Scripts are on branch `deepak-tpcds-run`. Each line is something we hit or decided; adapt the TPC-DS names to BigBench.

**Cluster**
- Dataproc 2.2 gives internal addresses only, so no GitHub or PyPI: `cluster.sh` now adds `--public-ip-address`.
- Trial quotas: SSD 250 GB (pd-balanced counts as SSD, so 40 + 3 × 70 GB), 4 public addresses, 12 CPUs in all regions.
- The master's Python lacks `python3-venv`; `build_layouts.sh` now installs it before the PyArrow 17 environment.
- **Stop, never delete, between sessions**: HDFS and layouts stay, start takes about 3 minutes. A stopped cluster costs only its disks, about ₹3 an hour (₹70–80 a day). Delete only after results are saved; rebuilding from the bucket takes 30–45 minutes once layouts exist, or hours if they are not backed up.
- Use Cloud Shell (browser terminal, free) when the laptop's WSL is not at hand. Its login drops after a while: reload it and click Authorize.

**Running unattended**
- Long jobs run on the master detached (`nohup setsid … &`), so closing the laptop does not stop them.
- `build_all.sh` chains the build, the answer checks and a stop. `after_build.sh` adds a timed sample. Both copy logs to `<bucket>/logs/` first, then wait 10 minutes before stopping, so a person can keep it running with `touch ~/keep_running`.
- Phone alerts through the free ntfy app: set `NTFY_TOPIC` to a private topic; each step sends one line, and a failure sends its reason.
- The cluster stops itself only after giving its service account `roles/dataproc.editor`.

**Checks**
- Correctness is checked again on the cluster (`first_checks.sh`): Tez on YARN, map joins and builds differ from the PC. TPC-DS at scale factor 1: 102/103 same with map joins on; q72 timed out, as on the PC.
- Codec check on the cluster (`compat_check.py`, cluster mode): it reads more than the PC (zstd and LZ4 Parquet). The gate (`same_compat.py`) builds when every option the PC allows works on the cluster.
- Answer check on both engines for the 2 advisor layouts only, at the timed scale factor: the other 6 come from the standard writers, and the timed run compares answers across layouts.
- Hive takes 50–80 s per query even at scale factor 1, mostly starting a Tez session per query on YARN. Budget for it when deciding the size.

**Timed runs**
- `ssh_workers.sh`, once per cluster: lets the master empty the workers' file cache, which holds the HDFS blocks.
- A timed sample (6 queries, all layouts, 1 round) gives the hours a full round takes (`sample_hours.py`), for the noon decision.

**Brief items not in this plan before** (the brief asks for an ablation study and significance tests)
- [ ] Ablation: statistics-only advisor layouts (ORC, Parquet), built with the others; timed at the end together with the full advisor layouts again, mixed order, same session. If time is short: Spark only
- [ ] Significance: paired Wilcoxon signed-rank test per query, advisor against each baseline. With 30 queries it has less power than TPC-DS's 101, so report the effect sizes too

## Price sources

Prices were read on 25 December 2026, at ₹92.44 to the dollar (₹27,732 for $300): [machines](https://gcloud-compute.com/us-central1/n2-standard-2.html) (not a Google page), [disks](https://cloud.google.com/compute/disks-image-pricing), [Dataproc](https://cloud.google.com/dataproc/pricing), [addresses](https://cloud.google.com/vpc/network-pricing), [storage](https://cloud.google.com/storage/pricing).

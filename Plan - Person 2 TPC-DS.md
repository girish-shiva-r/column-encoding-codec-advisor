# BD-17 plan, Person 2: TPC-DS

Updated 26 December 2026.

## Progress (26 December)

| Work | State |
| --- | --- |
| Google Cloud project, services and private bucket | Ready, on the free trial |
| TPC-DS 10 and TPC-DS 1 base copies in the bucket | Done: 91 and 56 files, counts and bytes match the PC |
| Reference answers, column profiles and advisor inputs in the bucket | Done |
| `cluster.sh`: 2 HDFS copies, no idle auto-delete, stop and start | Written, not yet run on a real cluster |
| `load_hdfs.sh`: bucket to HDFS | Written, not yet run on a real cluster |
| `build_layouts.sh`: all 8 layouts, column costs, plan, backup | Written; its changed `make_layout.py` gives the same bytes as before on the PC; not yet run on a cluster |
| Cloud version of the timed run script | Person 1's job, not on this branch yet |
| Practice run and timed runs | Not started |

## The job

Person 2 tests whether our advisor also works on a second benchmark, TPC-DS, on their own Google Cloud account.

| Item | Plan |
| --- | --- |
| Data | TPC-DS, scale factor 10 (4 GB packed, already on Person 1's PC) |
| Layouts | 8: the paper's 6 as the comparison, plus our 2 (`orc_advisor`, `parquet_advisor`) |
| Queries | 102 of 103 files, on Hive and on Spark; q72 is left out because it did not finish |
| Rounds | 1 full round first, then up to 3 if time allows |
| Timed runs | 102 × 2 × 8 = 1,632 per round |
| Measured | Storage size, query time, CPU time |
| Cluster | Dataproc 2.2.90, 1 master and 3 workers, `n2-standard-2`; disks 40 GB + 3 × 70 GB, the account's 250 GB limit |
| Tables stored in | HDFS, 2 copies: about 57 GB for all 8 layouts (estimate) |
| Brief objectives covered | Profiling, advisor, evaluation; the replication is on BigBench |

## Day by day

The plan uses about 84 cluster hours and ₹4,200 of the ₹27,732 credit. Hours are estimates until the practice run.

| Date | Work | Cluster hours | Credit |
| --- | --- | --- | --- |
| 26 Dec | Account, cluster scripts, receive data, small test | 6 | ₹300 |
| 27 Dec, until noon | Build 8 layouts, practice run, decide 8 or 4 layouts | 12 | ₹600 |
| 27 Dec, from noon | Round 1 starts | 12 | ₹600 |
| 28 Dec | Round 1 continues | 24 | ₹1,205 |
| 29 Dec | Round 1 ends; more rounds if time allows | 24 | ₹1,205 |
| 30 Dec | Reruns until midday, save results, delete cluster, write report | 6 | ₹300 |
| 31 Dec | Final read and submission | 0 | ₹0 |

The timed window is 60 hours. One round fits if a run takes 2.2 minutes on average; three rounds need about 44 seconds. Both include clearing the cache and restarting Hive.

A running cluster costs about ₹50 an hour: machines $0.39, Dataproc fee $0.08, disks $0.05, addresses $0.02. A stopped cluster costs about ₹122 a day for its disks.

## Steps in order

**26 Dec: get ready**

- [ ] Open the free trial in your own name and run `setup_gcp.sh`
- [ ] Give Person 1's Google account permission to upload to your bucket
- [ ] Get the latest scripts from GitHub (branch `main`)
- [ ] Change `cluster.sh`: 2 HDFS copies, longer time limits so it cannot delete itself mid-test, and a stop and start option
- [ ] Make the script that loads layouts from the bucket into HDFS
- [ ] Start the cluster and run the TPC-DS check at scale factor 1 (`pilot.sh`)
- [ ] Run the codec and encoding check on the cluster and send the result to Person 1

**27 Dec, morning: build and practise**

- [ ] Measure disk speed and column costs on the cluster, then make the advisor's plan
- [ ] Build all 8 layouts in HDFS and back them up to the bucket
- [ ] Check row counts, codecs and storage sizes
- [ ] Check answers on both engines
- [ ] Time a sample of queries at scale factor 10, then decide 8 or 4 layouts at noon

**27 Dec, noon, to 29 Dec: timed runs**

- [ ] Round 1, complete on both engines before any second round
- [ ] Rounds 2 and 3, if time allows

**30 to 31 Dec: finish**

- [ ] Rerun failures and report every attempt
- [ ] Send results to Person 1, then delete the cluster
- [ ] Write the TPC-DS, advisor method and limits sections

## Overlap with Person 1

No timed run is done twice: Person 2 runs only TPC-DS and Person 1 runs only BigBench. Both use the same 8 layout types, but on different data.

| Work | Who does it |
| --- | --- |
| `cluster.sh` changes and the script that loads HDFS | Person 2, once, for both |
| Codec and encoding check on the cluster (`compat_check.py`) | Person 2, once; both clusters run the same software |
| Cloud version of `timed_run.py` | Person 1, once, for both |
| Cluster setup, disk speed, column costs | Each person, because each needs their own; a few hours at most (estimate) |
| Timed runs and results | Each person, own benchmark only |

**Person 2 gets from Person 1:** the TPC-DS 10 base copy (4 GB), its column profile, the scale factor 1 test copy, and the cloud `timed_run.py`.

**Person 2 gives Person 1:** the finished cluster and HDFS scripts, the codec check result, and the TPC-DS results.

The buckets stay separate. Storage costs only a few rupees a day, and BigBench files must stay with the licence holder.

## Rules and fallbacks

| If this happens | Do this |
| --- | --- |
| Practice runs average over 2.2 minutes | Use 4 layouts: `orc_default`, `parquet_snappy` and our 2 (816 runs a round) |
| A second or third round does not finish | Report only the complete rounds, and say how many |
| A Hive query fails | Restart Hive, run it again, keep both attempts |
| q33, q45 or q56 hangs on Hive | Turn map joins off for every query and layout, as on the PC |
| The cluster breaks | Make a new one and reload the layouts from the bucket |

- Turn off the cluster's auto-delete before loading HDFS. Today it deletes itself after 1 idle hour or 8 hours in total.
- Leave the cluster on while testing, stop it for long breaks, and delete it only after the results are saved.
- Clear the cache on every machine before each timed query.
- Keep the same settings for a query on every layout. On Hive, q2 also needs `hive.optimize.shared.work=false`.
- Never press "Upgrade" on the trial account.

The report must say: "Our workloads are derived from TPC-DS and TPCx-BB. The results are not comparable to published TPC Benchmark Results, as they do not follow the full TPC specifications."

## Price sources

Prices were read on 25 December 2026, at ₹92.44 to the dollar (₹27,732 for $300): [machines](https://gcloud-compute.com/us-central1/n2-standard-2.html) (not a Google page), [disks](https://cloud.google.com/compute/disks-image-pricing), [Dataproc](https://cloud.google.com/dataproc/pricing), [addresses](https://cloud.google.com/vpc/network-pricing), [storage](https://cloud.google.com/storage/pricing).

### BigBench size

| Layout | GB | Against the smallest of the paper's 3 |
|---|---|---|
| orc_default | 5.49 | +0.0% |
| orc_none | 7.13 | +30.0% |
| orc_snappy | 6.65 | +21.1% |
| orc_advisor | 6.94 | +26.4% |
| orc_stats | 6.68 | +21.7% |
| parquet_default | 14.49 | +50.6% |
| parquet_none | 14.81 | +54.0% |
| parquet_snappy | 9.62 | +0.0% |
| parquet_advisor | 5.85 | -39.2% |
| parquet_stats | 6.22 | -35.4% |
| parquet_codec_only | 7.05 | -26.7% |

### BigBench time spark

| Layout | Query time, s | Wall time, s | CPU time, s |
|---|---|---|---|
| orc_default | 1,466 | 1,900 | 6,643 |
| orc_none | 1,399 | 1,833 | 6,535 |
| orc_snappy | 1,478 | 1,913 | 6,738 |
| orc_advisor | 1,409 | 1,843 | 6,546 |
| orc_stats | 1,425 | 1,859 | 6,580 |
| parquet_default | 1,430 | 1,864 | 6,485 |
| parquet_none | 1,453 | 1,888 | 6,579 |
| parquet_snappy | 1,447 | 1,882 | 6,550 |
| parquet_advisor | 1,389 | 1,824 | 6,249 |
| parquet_stats | 1,391 | 1,825 | 6,303 |

### BigBench time hive

| Layout | Query time, s | Wall time, s | CPU time, s |
|---|---|---|---|
| orc_default | 3,563 | 3,682 | 38,983 |
| orc_none | 3,547 | 3,666 | 39,005 |
| orc_snappy | 3,508 | 3,627 | 38,878 |
| orc_advisor | 3,560 | 3,678 | 38,907 |
| orc_stats | 3,547 | 3,665 | 38,881 |
| parquet_default | 4,280 | 4,399 | 28,512 |
| parquet_none | 4,379 | 4,497 | 28,847 |
| parquet_snappy | 4,439 | 4,557 | 28,984 |
| parquet_advisor | 4,406 | 4,524 | 28,618 |
| parquet_stats | 4,455 | 4,574 | 28,843 |

### BigBench significance query

| Engine | Advisor | Against | Queries | Typical query faster by | Total saved | Queries won | Effect r | p (Holm) | Real? |
|---|---|---|---|---|---|---|---|---|---|
| hive | orc_advisor | orc_stats | 30 | -1.2% | -0.4% | 13 | -0.22 | 1 | no |
| hive | orc_advisor | orc_snappy | 30 | -0.6% | -1.5% | 11 | -0.21 | 1 | no |
| hive | parquet_advisor | parquet_none | 30 | -0.8% | -0.6% | 12 | -0.20 | 1 | no |
| hive | parquet_advisor | parquet_default | 30 | -0.4% | -2.9% | 14 | -0.18 | 1 | no |
| hive | parquet_advisor | parquet_snappy | 30 | -0.2% | +0.7% | 14 | +0.08 | 1 | no |
| hive | orc_advisor | orc_default | 30 | -0.3% | +0.1% | 12 | -0.02 | 1 | no |
| hive | orc_advisor | orc_none | 30 | -0.4% | -0.4% | 13 | -0.02 | 1 | no |
| hive | parquet_advisor | parquet_stats | 30 | -0.9% | +1.1% | 12 | -0.01 | 1 | no |
| spark | orc_advisor | orc_snappy | 30 | +4.2% | +4.7% | 24 | +0.78 | 0.00056 | yes |
| spark | orc_advisor | orc_default | 30 | +3.7% | +3.9% | 23 | +0.67 | 0.0061 | yes |
| spark | parquet_advisor | parquet_snappy | 30 | +4.1% | +4.0% | 22 | +0.66 | 0.0061 | yes |
| spark | parquet_advisor | parquet_none | 30 | +3.1% | +4.4% | 20 | +0.58 | 0.022 | yes |
| spark | parquet_advisor | parquet_default | 30 | +0.6% | +2.8% | 18 | +0.34 | 0.44 | no |
| spark | orc_advisor | orc_stats | 30 | -0.0% | +1.1% | 15 | +0.21 | 0.99 | no |
| spark | orc_advisor | orc_none | 30 | -1.0% | -0.7% | 13 | -0.15 | 0.99 | no |
| spark | parquet_advisor | parquet_stats | 30 | +0.4% | +0.1% | 16 | -0.00 | 1 | no |

### BigBench significance cpu

| Engine | Advisor | Against | Queries | Typical query faster by | Total saved | Queries won | Effect r | p (Holm) | Real? |
|---|---|---|---|---|---|---|---|---|---|
| hive | parquet_advisor | parquet_snappy | 30 | -0.0% | +1.3% | 15 | +0.28 | 1 | no |
| hive | orc_advisor | orc_default | 30 | +0.6% | +0.2% | 19 | +0.25 | 1 | no |
| hive | orc_advisor | orc_none | 30 | +0.2% | +0.3% | 16 | +0.10 | 1 | no |
| hive | orc_advisor | orc_snappy | 30 | -0.0% | -0.1% | 14 | -0.08 | 1 | no |
| hive | parquet_advisor | parquet_none | 30 | -0.5% | +0.8% | 11 | -0.08 | 1 | no |
| hive | orc_advisor | orc_stats | 30 | -0.1% | -0.1% | 13 | -0.06 | 1 | no |
| hive | parquet_advisor | parquet_default | 30 | -0.6% | -0.4% | 12 | -0.04 | 1 | no |
| hive | parquet_advisor | parquet_stats | 30 | -0.6% | +0.8% | 11 | -0.02 | 1 | no |
| spark | parquet_advisor | parquet_none | 30 | +5.9% | +5.0% | 25 | +0.75 | 0.0011 | yes |
| spark | orc_advisor | orc_snappy | 30 | +3.0% | +2.9% | 23 | +0.66 | 0.0067 | yes |
| spark | parquet_advisor | parquet_snappy | 30 | +5.4% | +4.6% | 23 | +0.61 | 0.017 | yes |
| spark | orc_advisor | orc_default | 30 | +3.2% | +1.4% | 22 | +0.55 | 0.038 | yes |
| spark | parquet_advisor | parquet_default | 30 | +4.3% | +3.6% | 21 | +0.54 | 0.038 | yes |
| spark | orc_advisor | orc_stats | 30 | +2.7% | +0.5% | 21 | +0.26 | 0.64 | no |
| spark | orc_advisor | orc_none | 30 | -0.4% | -0.2% | 14 | -0.16 | 0.93 | no |
| spark | parquet_advisor | parquet_stats | 30 | +0.5% | +0.8% | 17 | +0.11 | 0.93 | no |

### BigBench ORC against Parquet

| Engine | Configuration | ORC, s | Parquet, s | ORC saves | Queries ORC won | Queries | p |
|---|---|---|---|---|---|---|---|
| hive | default | 3,563 | 4,280 | +16.8% | 16 | 30 | 0.2 |
| hive | none | 3,547 | 4,379 | +19.0% | 15 | 30 | 0.21 |
| hive | snappy | 3,508 | 4,439 | +21.0% | 18 | 30 | 0.1 |
| spark | default | 1,466 | 1,430 | -2.5% | 9 | 30 | 0.05 |
| spark | none | 1,399 | 1,453 | +3.7% | 19 | 30 | 0.017 |
| spark | snappy | 1,478 | 1,447 | -2.1% | 13 | 30 | 0.05 |

### BigBench codec against none

| Engine | Format | Codec setting | Time saved against none | Queries faster | Queries | p |
|---|---|---|---|---|---|---|
| hive | orc | default | -0.5% | 13 | 30 | 0.58 |
| hive | orc | snappy | +1.1% | 16 | 30 | 0.27 |
| hive | parquet | snappy | -1.4% | 11 | 30 | 0.31 |
| spark | orc | default | -4.7% | 7 | 30 | 0.00055 |
| spark | orc | snappy | -5.7% | 6 | 30 | 1.8e-05 |
| spark | parquet | snappy | +0.4% | 15 | 30 | 0.38 |

### TPC-DS size

| Layout | GB | Against the smallest of the paper's 3 |
|---|---|---|
| orc_default | 2.58 | +0.0% |
| orc_none | 3.40 | +31.6% |
| orc_snappy | 3.03 | +17.5% |
| orc_advisor | 3.20 | +24.1% |
| orc_stats | 3.07 | +18.9% |
| parquet_default | 4.57 | +8.2% |
| parquet_none | 4.57 | +8.2% |
| parquet_snappy | 4.22 | +0.0% |
| parquet_advisor | 2.95 | -30.2% |
| parquet_stats | 3.07 | -27.3% |

### TPC-DS time spark

| Layout | Query time, s | Wall time, s | CPU time, s |
|---|---|---|---|
| orc_default | 5,338 | 7,558 | 6,264 |
| orc_none | 4,899 | 7,120 | 5,994 |
| orc_snappy | 5,071 | 7,291 | 6,064 |
| orc_advisor | 5,031 | 7,251 | 6,047 |
| orc_stats | 5,193 | 7,413 | 6,211 |
| parquet_default | 5,017 | 7,237 | 5,760 |
| parquet_none | 4,849 | 7,069 | 5,631 |
| parquet_snappy | 4,960 | 7,180 | 5,743 |
| parquet_advisor | 4,883 | 7,103 | 5,442 |
| parquet_stats | 5,085 | 7,305 | 5,481 |

### TPC-DS time hive

| Layout | Query time, s | Wall time, s | CPU time, s |
|---|---|---|---|
| orc_default | 16,876 | 17,549 | 59,772 |
| orc_none | 16,390 | 17,062 | 58,422 |
| orc_snappy | 16,581 | 17,254 | 59,119 |
| orc_advisor | 16,606 | 17,279 | 59,051 |
| parquet_default | 13,432 | 14,105 | 40,693 |
| parquet_none | 13,459 | 14,131 | 40,710 |
| parquet_snappy | 13,247 | 13,920 | 40,393 |
| parquet_advisor | 13,568 | 14,241 | 40,890 |

### TPC-DS significance query

| Engine | Advisor | Against | Queries | Typical query faster by | Total saved | Queries won | Effect r | p (Holm) | Real? |
|---|---|---|---|---|---|---|---|---|---|
| hive | orc_advisor | orc_default | 102 | +1.8% | +1.6% | 74 | +0.60 | 9.3e-07 | yes |
| hive | orc_advisor | orc_none | 102 | -1.2% | -1.3% | 37 | -0.44 | 0.00063 | yes |
| hive | parquet_advisor | parquet_snappy | 102 | -2.0% | -2.4% | 39 | -0.29 | 0.046 | yes |
| hive | parquet_advisor | parquet_default | 102 | -1.7% | -1.0% | 45 | -0.17 | 0.44 | no |
| hive | parquet_advisor | parquet_none | 102 | -0.1% | -0.8% | 50 | -0.06 | 1 | no |
| hive | orc_advisor | orc_snappy | 102 | +0.2% | -0.2% | 52 | +0.04 | 1 | no |
| spark | orc_advisor | orc_default | 102 | +6.4% | +5.8% | 72 | +0.57 | 5e-06 | yes |
| spark | orc_advisor | orc_stats | 102 | +3.5% | +3.1% | 76 | +0.51 | 5e-05 | yes |
| spark | parquet_advisor | parquet_stats | 102 | +4.9% | +4.0% | 71 | +0.51 | 5e-05 | yes |
| spark | orc_advisor | orc_none | 102 | -2.6% | -2.7% | 32 | -0.44 | 0.00067 | yes |
| spark | parquet_advisor | parquet_default | 102 | +0.8% | +2.7% | 59 | +0.24 | 0.14 | no |
| spark | orc_advisor | orc_snappy | 102 | +1.7% | +0.8% | 60 | +0.13 | 0.79 | no |
| spark | parquet_advisor | parquet_snappy | 102 | +0.1% | +1.5% | 51 | +0.12 | 0.79 | no |
| spark | parquet_advisor | parquet_none | 102 | -0.6% | -0.7% | 47 | -0.11 | 0.79 | no |

### TPC-DS significance cpu

| Engine | Advisor | Against | Queries | Typical query faster by | Total saved | Queries won | Effect r | p (Holm) | Real? |
|---|---|---|---|---|---|---|---|---|---|
| hive | orc_advisor | orc_default | 102 | +1.4% | +1.2% | 79 | +0.59 | 1.5e-06 | yes |
| hive | orc_advisor | orc_none | 102 | -1.0% | -1.1% | 39 | -0.44 | 0.00057 | yes |
| hive | parquet_advisor | parquet_snappy | 102 | -1.5% | -1.2% | 42 | -0.32 | 0.018 | yes |
| hive | parquet_advisor | parquet_default | 102 | -0.7% | -0.5% | 46 | -0.18 | 0.37 | no |
| hive | orc_advisor | orc_snappy | 102 | +0.8% | +0.1% | 58 | +0.15 | 0.37 | no |
| hive | parquet_advisor | parquet_none | 102 | -0.6% | -0.4% | 47 | -0.12 | 0.37 | no |
| spark | orc_advisor | orc_none | 102 | -2.5% | -0.9% | 24 | -0.58 | 2.6e-06 | yes |
| spark | orc_advisor | orc_stats | 102 | +2.3% | +2.6% | 71 | +0.56 | 7.2e-06 | yes |
| spark | orc_advisor | orc_default | 102 | +5.9% | +3.5% | 79 | +0.55 | 8.8e-06 | yes |
| spark | parquet_advisor | parquet_snappy | 102 | +3.1% | +5.2% | 64 | +0.30 | 0.045 | yes |
| spark | parquet_advisor | parquet_none | 102 | -3.6% | +3.3% | 33 | -0.23 | 0.17 | no |
| spark | parquet_advisor | parquet_stats | 102 | +0.6% | +0.7% | 55 | +0.10 | 1 | no |
| spark | orc_advisor | orc_snappy | 102 | +0.3% | +0.3% | 54 | +0.05 | 1 | no |
| spark | parquet_advisor | parquet_default | 102 | -0.8% | +5.5% | 45 | -0.01 | 1 | no |

### TPC-DS ORC against Parquet

| Engine | Configuration | ORC, s | Parquet, s | ORC saves | Queries ORC won | Queries | p |
|---|---|---|---|---|---|---|---|
| hive | default | 16,876 | 13,432 | -25.6% | 19 | 102 | 5.8e-13 |
| hive | none | 16,390 | 13,459 | -21.8% | 28 | 102 | 1e-09 |
| hive | snappy | 16,581 | 13,247 | -25.2% | 18 | 102 | 2.2e-12 |
| spark | default | 5,338 | 5,017 | -6.4% | 29 | 102 | 1e-05 |
| spark | none | 4,899 | 4,849 | -1.0% | 43 | 102 | 0.065 |
| spark | snappy | 5,071 | 4,960 | -2.2% | 42 | 102 | 0.034 |

### TPC-DS codec against none

| Engine | Format | Codec setting | Time saved against none | Queries faster | Queries | p |
|---|---|---|---|---|---|---|
| hive | orc | default | -3.0% | 20 | 102 | 6.2e-12 |
| hive | orc | snappy | -1.2% | 31 | 102 | 2e-05 |
| hive | parquet | snappy | +1.6% | 63 | 102 | 0.026 |
| spark | orc | default | -8.9% | 19 | 102 | 1.6e-10 |
| spark | orc | snappy | -3.5% | 29 | 102 | 8.7e-05 |
| spark | parquet | snappy | -2.3% | 38 | 102 | 0.0083 |

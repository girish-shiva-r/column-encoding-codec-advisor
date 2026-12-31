### BigBench by query type

| Engine | Type | Queries | ORC saves against Parquet, default | none | Snappy | Snappy saves on ORC | Snappy saves on Parquet | ORC advisor against default | Parquet advisor against Snappy |
|---|---|---|---|---|---|---|---|---|---|
| hive | SQL only | 14 | +5.0% | +6.9% | +5.8% | +0.7% | +1.9% | +0.3% | -0.7% |
| hive | SQL + Python | 7 | +34.1% | +36.1% | +40.4% | +1.6% | -5.5% | +0.4% | +0.8% |
| hive | SQL + text (OpenNLP) | 4 | -1.7% | -2.6% | +2.3% | -1.1% | -6.1% | -0.6% | +3.3% |
| hive | SQL + machine learning | 5 | +5.1% | +9.8% | +7.5% | +2.1% | +4.6% | -0.4% | +2.0% |
| spark | SQL only | 14 | -0.2% | +5.6% | -3.3% | -8.8% | +0.6% | +3.4% | +9.6% |
| spark | SQL + Python | 7 | -2.7% | +5.8% | -2.3% | -5.8% | +2.6% | +5.3% | +2.3% |
| spark | SQL + text (OpenNLP) | 4 | -10.3% | -0.8% | +1.3% | -8.7% | -11.1% | +2.3% | +6.0% |
| spark | SQL + machine learning | 5 | -0.7% | +1.0% | -2.6% | -1.7% | +1.9% | +2.8% | +1.0% |

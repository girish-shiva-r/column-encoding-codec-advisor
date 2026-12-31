### Time ORC saves against Parquet (query time)

| Engine | Query type | default, paper | default, ours | none, paper | none, ours | snappy, paper | snappy, ours |
|---|---|---|---|---|---|---|---|
| hive | SQL only | +14.8% | +5.0% | +9.5% | +6.9% | +7.8% | +5.8% |
| hive | SQL + Python | +8.4% | +34.1% | +6.9% | +36.1% | +5.1% | +40.4% |
| hive | SQL + text analysis | -32.9% | -1.7% | -5.2% | -2.6% | +2.1% | +2.3% |
| hive | SQL + machine learning | +8.0% | +5.1% | +5.0% | +9.8% | +5.1% | +7.5% |
| hive | All 30 | +7.9% | +16.8% | +6.6% | +19.0% | +5.5% | +21.0% |
| spark | SQL only | -8.7% | -0.2% | -27.4% | +5.6% | -32.5% | -3.3% |
| spark | SQL + Python | +28.1% | -2.7% | -2.2% | +5.8% | +0.0% | -2.3% |
| spark | SQL + text analysis | -48.4% | -10.3% | -12.0% | -0.8% | +13.8% | +1.3% |
| spark | SQL + machine learning | +36.9% | -0.7% | +1.6% | +1.0% | -4.9% | -2.6% |
| spark | All 30 | +21.4% | -2.5% | -4.6% | +3.7% | -0.6% | -2.1% |

### Time a codec saves against no codec (query time)

| Engine | Query type | ORC zlib, paper | ORC zlib, ours | ORC Snappy, paper | ORC Snappy, ours | Parquet Snappy, paper | Parquet Snappy, ours |
|---|---|---|---|---|---|---|---|
| hive | SQL only | +6.0% | -0.1% | +3.6% | +0.7% | +5.4% | +1.9% |
| hive | SQL + Python | +1.6% | -1.2% | +1.2% | +1.6% | +3.1% | -5.5% |
| hive | SQL + text analysis | -19.8% | -2.0% | -13.6% | -1.1% | -22.1% | -6.1% |
| hive | SQL + machine learning | +3.5% | +0.9% | +2.4% | +2.1% | +2.3% | +4.6% |
| hive | All 30 | +1.8% | -0.5% | +1.2% | +1.1% | +2.2% | -1.4% |
| spark | SQL only | +17.0% | -3.9% | +1.4% | -8.8% | +5.2% | +0.6% |
| spark | SQL + Python | +17.1% | -6.5% | +0.1% | -5.8% | -2.1% | +2.6% |
| spark | SQL + text analysis | +0.4% | -9.2% | -3.6% | -8.7% | -34.6% | -11.1% |
| spark | SQL + machine learning | +37.6% | -1.0% | +0.4% | -1.7% | +6.5% | +1.9% |
| spark | All 30 | +16.6% | -4.7% | -0.1% | -5.7% | -4.1% | +0.4% |

### Time ORC saves against Parquet (wall time)

| Engine | Query type | default, paper | default, ours | none, paper | none, ours | snappy, paper | snappy, ours |
|---|---|---|---|---|---|---|---|
| hive | SQL only | +14.8% | +4.8% | +9.5% | +6.6% | +7.8% | +5.6% |
| hive | SQL + Python | +8.4% | +33.6% | +6.9% | +35.6% | +5.1% | +39.9% |
| hive | SQL + text analysis | -32.9% | -1.6% | -5.2% | -2.5% | +2.1% | +2.2% |
| hive | SQL + machine learning | +8.0% | +5.0% | +5.0% | +9.6% | +5.1% | +7.3% |
| hive | All 30 | +7.9% | +16.3% | +6.6% | +18.5% | +5.5% | +20.4% |
| spark | SQL only | -8.7% | -0.1% | -27.4% | +3.4% | -32.5% | -2.0% |
| spark | SQL + Python | +28.1% | -2.3% | -2.2% | +4.9% | +0.0% | -2.0% |
| spark | SQL + text analysis | -48.4% | -7.6% | -12.0% | -0.6% | +13.8% | +1.0% |
| spark | SQL + machine learning | +36.9% | -0.6% | +1.6% | +0.9% | -4.9% | -2.2% |
| spark | All 30 | +21.4% | -1.9% | -4.6% | +2.9% | -0.6% | -1.6% |

### Time a codec saves against no codec (wall time)

| Engine | Query type | ORC zlib, paper | ORC zlib, ours | ORC Snappy, paper | ORC Snappy, ours | Parquet Snappy, paper | Parquet Snappy, ours |
|---|---|---|---|---|---|---|---|
| hive | SQL only | +6.0% | -0.1% | +3.6% | +0.7% | +5.4% | +1.8% |
| hive | SQL + Python | +1.6% | -1.1% | +1.2% | +1.5% | +3.1% | -5.5% |
| hive | SQL + text analysis | -19.8% | -2.0% | -13.6% | -1.0% | -22.1% | -5.8% |
| hive | SQL + machine learning | +3.5% | +0.9% | +2.4% | +2.1% | +2.3% | +4.5% |
| hive | All 30 | +1.8% | -0.4% | +1.2% | +1.1% | +2.2% | -1.3% |
| spark | SQL only | +17.0% | -2.3% | +1.4% | -5.2% | +5.2% | +0.3% |
| spark | SQL + Python | +17.1% | -5.4% | +0.1% | -4.9% | -2.1% | +2.2% |
| spark | SQL + text analysis | +0.4% | -6.8% | -3.6% | -6.5% | -34.6% | -8.2% |
| spark | SQL + machine learning | +37.6% | -0.9% | +0.4% | -1.4% | +6.5% | +1.6% |
| spark | All 30 | +16.6% | -3.6% | -0.1% | -4.3% | -4.1% | +0.3% |

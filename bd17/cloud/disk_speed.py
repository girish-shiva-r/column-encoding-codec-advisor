"""MB/s of one worker's disk for the advisor:  spark-submit disk_speed.py
Writes 2 GB on a worker's disk and reads it back 3 times past the file cache (direct I/O); prints the median."""
import re, statistics, subprocess
from pyspark.sql import SparkSession

def measure(_):
    f = "/tmp/bd17_disk_test"
    dd = lambda *a: subprocess.run(["dd", "bs=8M", *a], capture_output=True, text=True, check=True).stderr
    try:
        dd("if=/dev/zero", f"of={f}", "count=256", "oflag=direct")
        out = [dd(f"if={f}", "of=/dev/null", "iflag=direct") for _ in range(3)]
    finally:
        subprocess.run(["rm", "-f", f])
    # "2147483648 bytes (2.1 GB, 2.0 GiB) copied, 8.94 s, 240 MB/s": computed from bytes and seconds, never the rounded rate
    return [int(re.search(r"^(\d+) bytes", o, re.M)[1]) / float(re.search(r"copied, ([\d.e-]+) s", o)[1]) / 1e6 for o in out]

if __name__ == "__main__":
    sc = SparkSession.builder.getOrCreate().sparkContext; sc.setLogLevel("ERROR")
    r = sc.parallelize([0], 1).map(measure).collect()[0]
    print("DISK_MBPS", round(statistics.median(r)), [round(x) for x in r])

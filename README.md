# Spark 3.4.2 hands-on lab • Ubuntu

Use Spark's bundled PySpark and Java 17. No Python packages are needed for the exercises. The optional build.py uses NumPy and PyArrow to recreate the supplied files. Run commands in the extracted spark_lab directory, in a path without spaces. Use a single VM with shared local paths for driver and worker. For multiple hosts, adapt the file URIs to shared storage first.

## First run

    nproc
    free -h
    df -h . /tmp
    spark-submit --version
    bash run.sh hash
    bash run.sh round
    bash run.sh salt
    python3 metrics.py

Default local[2] uses two threads in one JVM. No master required. The driver heap controls this mode. For a standalone worker on the same VM, copy the spark:// URL from the master UI on port 8080 and export MASTER as shown below. The web UI URL is printed in the log. Use HOLD=60 bash run.sh hash to keep it open for another minute. Logs go into logs/ and event files into events/. Run metrics.py here after completion. It summarizes successful tasks in each stage attempt, including any successful retries. Times are task runtime in milliseconds. Max read is the largest individual task's shuffle read. GC is summed across tasks and can overlap.

## 1 • Find the hot key

Inspect RESULT in the three runs. With P=16 the average is 62,500 rows per partition. Hash partitioning by customer puts at least 600,000 in a single bucket. Empty buckets do not appear. Round-robin balances rows but another customer join can reshuffle them. Salting distributes the hot key across up to 16 salt values, with possible hash collisions. To use this technique in a join, replicate only the matching dimension row across those salts and join on both columns. For aggregation, merge partial results by the original key.

## 2 • Compare join strategies

    bash run.sh balanced
    bash run.sh skewed
    bash run.sh broadcast
    bash run.sh aqe

Look for SortMergeJoin, BroadcastHashJoin and the final adaptive plan in logs. Compare the join stage's max and median task time and shuffle bytes. The last three runs must produce identical region totals. Balanced has a different region distribution. All four should total 1,000,000 transactions and 25,007,288,312 cents. The one-row-per-customer dimension has 50,000 rows. Broadcasting it avoids shuffling the large input for the join and uses memory on each executor. Automatic broadcast is disabled for this experiment. AQE uses low thresholds for this small input. Look for skewed partition reads in the final plan. Splitting depends on actual shuffle sizes and map boundaries. Small jobs can be dominated by startup overhead.

## 3 • Make a sort spill, then tune it

    DRIVER=768m P=2 bash run.sh spill
    DRIVER=768m P=32 bash run.sh spill
    python3 metrics.py

A generated 256-character payload increases memory demand without a large download. The noop sink consumes the sorted rows without writing a result dataset. Check the sort stage for disk spill. Memory spill estimates the in-memory size of spilled data. Disk spill measures the serialized bytes written. Ordinary shuffle disk writes are separate. If both show zero, try SCALE=2 on both runs, with ample temporary disk space. Each scale unit adds a million rows and roughly 256 MB of payload before overhead. Increase gradually and monitor /tmp or SPARK_LOCAL_DIRS. For 32 partitions, each task should sort fewer rows. Excessive partitions can increase scheduling overhead. In standalone mode use MEM for executor heap.

## 4 • Size a standalone worker

    export MASTER=spark://localhost:7077
    TOTAL=2 CORES=2 MEM=1g P=16 bash run.sh spill
    TOTAL=2 CORES=1 MEM=512m P=16 bash run.sh spill
    TOTAL=2 CORES=1 MEM=1g P=16 bash run.sh spill

Substitute the real master address. Run one at a time. Allow at least two free worker cores and 2 GiB worker memory for this series plus separate physical headroom for driver, OS, Python and JVM overhead. Skip configurations that do not fit. Check actual allocations in Executors. TOTAL caps application cores and CORES sets cores per executor. With sufficient resources these target 1 × 2 cores, 2 × 1 core and 2 × 1 core. The first two hold total heap constant while changing JVM count. The third doubles total heap. More JVMs duplicate overhead. More concurrent tasks per JVM share execution memory. Repeat each three times and compare median SECONDS, GC and spill. Use the smallest stable allocation meeting your time goal. These are trial settings.

    unset MASTER

## 5 • Diagnose driver pressure safely

    bash run.sh guard
    bash run.sh safe

The first command is expected to fail. Search logs for maxResultSize. A bounded collect of 100,000 hashes exceeds a deliberately low 1 MiB serialized result limit. This is a controlled Spark exception, not a heap crash. The second computes the distinct count on executors and returns one count plus a five-row preview. Python objects can take much more memory than serialized results. Keep large outputs distributed with DataFrameWriter. Extra executor memory cannot fix an oversized driver result.

## 6 • Compact small files

    bash run.sh tiny
    bash run.sh compact
    bash run.sh packed

The compact case replaces only data/packed inside this lab. Compare tiny and packed FILES, SCAN TASKS and sum (3,131,622,456 cents). Spark can combine small files in a scan task. Coalesce reduces partitions without a full balancing shuffle and cannot increase their count. Try replacing coalesce(2) with repartition(2) in lab.py and inspect the new Exchange in SQL UI. Separate compaction cost from repeated read savings.

## Record each experiment

Record case, P, SCALE, executor count, cores, heap, SECONDS, max/median task time, max shuffle read, disk spill and result checksum. Compare the same stage operation across runs using the SQL plan. Stage IDs may change. Change one variable at a time and keep other workloads off the VM.

import os, sys, time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

case = sys.argv[1]
p = int(os.getenv("P", "16"))
spark = SparkSession.builder.appName("Lab-" + case).getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", p)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
spark.conf.set("spark.sql.adaptive.enabled", str(case == "aqe").lower())
if case == "aqe":
    for key, value in [("coalescePartitions.enabled","false"),
                       ("skewJoin.enabled","true"),
                       ("skewJoin.skewedPartitionFactor","2"),
                       ("skewJoin.skewedPartitionThresholdInBytes","1MB"),
                       ("advisoryPartitionSizeInBytes","1MB")]:
        spark.conf.set("spark.sql.adaptive." + key, value)

root = Path.cwd()
def read(name):
    return spark.read.parquet((root / "data" / name).as_uri())

def measure(q):
    q.explain()
    start = time.perf_counter()
    rows = q.collect()  # Only bounded summaries
    print("RESULT", rows, "SECONDS", round(time.perf_counter()-start,3), flush=True)
    if case == "aqe":
        q.explain()

try:
    print("UI", spark.sparkContext.uiWebUrl, "CASE", case, "P", p, flush=True)
    if case in ("tiny","compact","packed"):
        if case == "compact":
            read("tiny").coalesce(2).write.mode("overwrite").parquet((root/"data/packed").as_uri())
        q = read("packed" if case=="packed" else "tiny")
        print("FILES",len(q.inputFiles()),"SCAN TASKS",q.rdd.getNumPartitions())
        measure(q.agg(F.sum("amount_cents")))
    elif case in ("hash","round","salt"):
        q = read("skewed")
        if case=="hash":
            q = q.repartition(p,"customer_id")
        elif case=="round":
            q = q.repartition(p)
        else:
            q = q.withColumn("salt", F.when(F.col("customer_id")==1,
                F.pmod(F.xxhash64("txn_id"),F.lit(16))).otherwise(0))
            q = q.repartition(p,"customer_id","salt")
        measure(q.groupBy(F.spark_partition_id().alias("pid")).count().orderBy("pid").limit(100))
    elif case in ("balanced","skewed","broadcast","aqe"):
        d = read("customers.parquet")
        if case=="broadcast":
            d = F.broadcast(d)
        q = read("balanced" if case=="balanced" else "skewed").join(d,"customer_id")
        measure(q.groupBy("region").agg(F.count("*").alias("n"), F.sum("amount_cents").alias("cents")).orderBy("region"))
    elif case=="spill":
        scale = int(os.getenv("SCALE","1"))
        assert 1 <= scale <= 10
        q = read("balanced").crossJoin(F.broadcast(spark.range(scale)))
        q = q.withColumn("payload",F.repeat(F.sha2(F.concat_ws("-", "txn_id","id"),256),4))
        q = q.repartition(p,"customer_id").sortWithinPartitions("payload","txn_id")
        # Consume the sorted records without collecting them
        start = time.perf_counter()
        q.explain()
        q.write.format("noop").mode("overwrite").save()
        print("SECONDS", round(time.perf_counter()-start,3))
    elif case in ("guard","safe"):
        q = read("balanced").select("txn_id", F.sha2(F.col("txn_id").cast("string"),256).alias("digest"))
        if case=="guard":
            assert spark.sparkContext.getConf().get("spark.driver.maxResultSize")=="1m"
            print(len(q.limit(100000).collect()))
        else:
            measure(q.agg(F.countDistinct("digest")))
            q.show(5)
    else:
        raise ValueError(case)
finally:
    time.sleep(int(os.getenv("HOLD","0")))
    spark.stop()

# part 2: csv -> parquet, compare the two, try compression codecs
import time, shutil
from pyspark.sql import functions as F
from common import *

spark = spark_session("01-csv-parquet"); log = Log("01_csv_parquet")
log.title("Explicit schema")
log(RAW_SCHEMA.simpleString())
csv = read_raw_csv(spark)
n = csv.count(); log.metrics["raw_rows"] = n
log("rows read from CSV:", n)
r = csv.agg(F.min("inspection_date"), F.max("inspection_date"),
            F.sum(F.col("inspection_id").isNull().cast("int")),
            F.sum(F.col("inspection_date").isNull().cast("int"))).first()
log(f"date range: {r[0]} to {r[1]} | null ids: {r[2]} | null/unparsed dates: {r[3]} | download date: {CFG['download_date']}")
log.metrics.update(date_min=str(r[0]), date_max=str(r[1]))

withy = csv.withColumn("inspection_year", F.year("inspection_date"))
t = time.perf_counter()
(withy.repartition("inspection_year").write.mode("overwrite").partitionBy("inspection_year")
 .option("compression", "snappy").parquet(p("parquet")))
log.metrics["parquet_write_s"] = round(time.perf_counter() - t, 2)
csv_mb = round(Path(RAW).stat().st_size / 1e6, 2)
pq_mb = dir_size_mb(p("parquet"))
log.title("Storage")
log(f"CSV: {csv_mb} MB | Parquet (snappy, partitioned by inspection_year): {pq_mb} MB | ratio {csv_mb/pq_mb:.1f}x")
log.metrics.update(csv_mb=csv_mb, parquet_mb=pq_mb)

pq = spark.read.parquet(p("parquet"))
assert pq.count() == n, "row count mismatch after conversion"
csv_q = withy
QUERIES = {
    "Q1 results per year": lambda d: d.groupBy("inspection_year", "results").count(),
    "Q2 top facility types by fail rate": lambda d: (d.groupBy("facility_type")
        .agg(F.count("*").alias("inspections"), F.round(F.avg((F.col("results") == "Fail").cast("int")), 4).alias("fail_rate"))
        .where("inspections >= 500").orderBy(F.desc("fail_rate")).limit(10)),
    "Q3 monthly outcomes in 2025": lambda d: (d.where(F.col("inspection_year") == 2025)
        .groupBy(F.month("inspection_date").alias("month"), "results").count()),
}
log.title("Query timings (median seconds)")
log.metrics["queries"] = {}
for name, q in QUERIES.items():
    tc = timed(lambda: q(csv_q).collect()); tp = timed(lambda: q(pq).collect())
    a = sorted(map(tuple, q(csv_q).collect()), key=str); b = sorted(map(tuple, q(pq).collect()), key=str)
    assert a == b, f"{name}: CSV and Parquet disagree"
    log(f"{name}: CSV {tc}s | Parquet {tp}s | speed-up {tc/tp:.1f}x | identical results: True")
    log.metrics["queries"][name] = {"csv_s": tc, "parquet_s": tp}
    log.show(q(pq).orderBy(*q(pq).columns[:2]) if not name.startswith("Q2") else q(pq), 12)
log.title("Physical plan: Q3 on CSV");     log.plan(QUERIES["Q3 monthly outcomes in 2025"](csv_q))
log.title("Physical plan: Q3 on Parquet"); log.plan(QUERIES["Q3 monthly outcomes in 2025"](pq))

log.title("Compression options")
cached = withy.cache(); cached.count()
log.metrics["compression"] = {}
for codec in ["uncompressed", "snappy", "gzip", "zstd"]:
    path = p(f"compression/{codec}")
    wt = timed(lambda: cached.write.mode("overwrite").option("compression", codec).parquet(path), warmup=0)
    d = spark.read.parquet(path)
    qt = timed(lambda: QUERIES["Q1 results per year"](d).collect())
    full = timed(lambda: run(d))
    mb = dir_size_mb(path)
    log(f"{codec:13s} size {mb:8.2f} MB | write {wt:6.2f}s | Q1 {qt:6.3f}s | full scan {full:6.3f}s")
    log.metrics["compression"][codec] = {"mb": mb, "write_s": wt, "q1_s": qt, "scan_s": full}
cached.unpersist()
shutil.rmtree(p("compression"))
log.close(); spark.stop()

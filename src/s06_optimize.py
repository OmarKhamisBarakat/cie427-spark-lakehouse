# before/after for each optimization
import shutil
from pyspark.sql import functions as F
from common import *

spark = spark_session("06-optimize"); log = Log("06_optimize")
spark.conf.set("spark.sql.adaptive.enabled", "false")   # keep plans comparable
silver_path = p("silver")
silver = spark.read.format("delta").load(silver_path)
viol = spark.read.format("delta").load(p("silver_violations"))
N = 5; res = {}
def compare(title, before_label, before, after_label, after, show_plans=True):
    # pass functions so every run builds a new df, otherwise spark reuses the shuffle files
    log.title(title)
    assert sorted(map(str, before().collect())) == sorted(map(str, after().collect())), title + ": results differ"
    tb, ta = timed(lambda: before().collect(), N, 2), timed(lambda: after().collect(), N, 2)
    log(f"before ({before_label}): {tb}s | after ({after_label}): {ta}s | ratio {tb/ta:.2f}x | identical results: True")
    res[title] = dict(before=before_label, before_s=tb, after=after_label, after_s=ta)
    if show_plans:
        log(f"\n--- plan BEFORE: {before_label}"); log.plan(before())
        log(f"\n--- plan AFTER: {after_label}"); log.plan(after())
    return res[title]

# 1. partition pruning
flat = p("silver_unpartitioned"); shutil.rmtree(flat, ignore_errors=True)
silver.write.format("delta").save(flat)
unpart = spark.read.format("delta").load(flat)
agg = lambda d: d.where("inspection_year = 2025").groupBy("results").count()
r = compare("Partition pruning", "unpartitioned table", lambda: agg(unpart), "partitioned by inspection_year", lambda: agg(silver))
files = lambda d: len(d.inputFiles())
r["files_before"], r["files_after"] = files(agg(unpart)), files(agg(silver))
r["total_before"], r["total_after"] = files(unpart), files(silver)
log(f"files scanned: unpartitioned {r['files_before']} of {r['total_before']} | partitioned {r['files_after']} of {r['total_after']}")

# 2. broadcast join (turn auto broadcast off first so we get sort merge)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
dim = viol.groupBy("code_era", "code").agg(F.first("title").alias("title")).coalesce(1)
dim_path = p("dim_violation"); dim.write.format("delta").mode("overwrite").save(dim_path)
dim = spark.read.format("delta").load(dim_path)
joined = lambda d: viol.join(d, ["code_era", "code"]).groupBy("results").count()
compare("Broadcast join", "sort-merge join", lambda: joined(dim), "broadcast hash join", lambda: joined(F.broadcast(dim)))
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))

# 3. caching
base = silver.where("results IN ('Pass','Fail','Pass w/ Conditions')").select("facility_type", "risk", "results", "zip", "inspection_year")
def three(d):
    return [d.groupBy(c, "results").count() for c in ("facility_type", "risk", "zip")]
def all3(d):
    for x in three(d): x.collect()
log.title("Caching (three aggregations over the same filtered data)")
before_s = timed(lambda: all3(base), N, 2)
log("--- plan BEFORE: no cache"); log.plan(three(base)[0])
cached = base.cache(); log("materialised rows:", cached.count())
after_s = timed(lambda: all3(cached), N, 2)
log("\n--- plan AFTER: cached"); log.plan(three(cached)[0])
log(f"before (no cache): {before_s}s | after (cached): {after_s}s | ratio {before_s/after_s:.2f}x")
res["Caching"] = dict(before="no cache", before_s=before_s, after="cached DataFrame", after_s=after_s)
cached.unpersist()

# 4. shuffle partitions, 200 is way too many for this size
lic = silver.where("license_no IS NOT NULL").groupBy("license_no").agg(F.count("*").alias("n")).groupBy("n").count()
def with_parts(n):
    def f():
        spark.conf.set("spark.sql.shuffle.partitions", str(n)); return lic.select("*").collect()
    return f
log.title("Shuffle partitioning")
t200 = timed(with_parts(200), N, 2); spark.conf.set("spark.sql.shuffle.partitions", "200"); log("--- plan BEFORE: 200 partitions (default)"); log.plan(lic.select("*"))
t8 = timed(with_parts(8), N, 2); spark.conf.set("spark.sql.shuffle.partitions", "8"); log("\n--- plan AFTER: 8 partitions"); log.plan(lic.select("*"))
log(f"before (200 shuffle partitions): {t200}s | after (8): {t8}s | ratio {t200/t8:.2f}x")
res["Shuffle partitions"] = dict(before="200 partitions", before_s=t200, after="8 partitions", after_s=t8)

shutil.rmtree(flat); shutil.rmtree(dim_path)
log.metrics = res; log.close(); spark.stop()

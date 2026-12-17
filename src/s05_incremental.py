# 3 batches by date, merge so reruns don't duplicate anything
import shutil, time
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from common import *
from transforms import clean, split_valid

spark = spark_session("05-incremental"); log = Log("05_incremental")
path = p("silver_incremental"); shutil.rmtree(path, ignore_errors=True)
bronze = spark.read.format("delta").load(p("bronze"))
b1, b2 = CFG["batch_boundaries"]
BATCHES = {"batch1": f"inspection_date < '{b1}'",
           "batch2": f"inspection_date >= '{b1}' AND inspection_date < '{b2}'",
           "batch3": f"inspection_date >= '{b2}'"}
DATA_COLS = ["dba_name", "aka_name", "license_no", "facility_type", "risk", "address", "city", "state", "zip",
             "inspection_date", "inspection_type", "results", "violations", "latitude", "longitude"]

def prepare(cond):
    # row_hash so the merge only touches rows that really changed
    silver, _ = split_valid(clean(bronze.where(cond)))
    return silver.withColumn("row_hash", F.sha2(F.to_json(F.struct(*DATA_COLS)), 256))

def load(name):
    src = prepare(BATCHES[name]); t = time.perf_counter()
    if not DeltaTable.isDeltaTable(spark, path):
        src.write.format("delta").partitionBy("inspection_year").save(path)
    else:
        (DeltaTable.forPath(spark, path).alias("t")
         .merge(src.alias("s"), "t.inspection_id = s.inspection_id")
         .whenMatchedUpdateAll(condition="t.row_hash <> s.row_hash")
         .whenNotMatchedInsertAll().execute())
    secs = round(time.perf_counter() - t, 2)
    h = DeltaTable.forPath(spark, path).history(1).first(); m = h["operationMetrics"]
    ins = int(m.get("numTargetRowsInserted", m.get("numOutputRows", 0))); upd = int(m.get("numTargetRowsUpdated", 0))
    d = spark.read.format("delta").load(path)
    total, distinct = d.count(), d.select("inspection_id").distinct().count()
    return dict(source=src.count(), inserted=ins, updated=upd, total=total, duplicates=total - distinct, seconds=secs, version=h["version"])

log.title("Batches")
for n, c in BATCHES.items(): log(n, ":", c)
runs = []
for label, name in [("initial load", "batch1"), ("incremental", "batch2"), ("incremental", "batch3"), ("RERUN", "batch2"), ("RERUN", "batch3")]:
    r = load(name); r.update(run=label, batch=name); runs.append(r)
    log(f"{label:12s} {name}: source {r['source']} | inserted {r['inserted']} | updated {r['updated']} | table rows {r['total']} | duplicate ids {r['duplicates']} | {r['seconds']}s | delta v{r['version']}")
    assert r["duplicates"] == 0
    if label == "RERUN": assert r["inserted"] == 0 and r["updated"] == 0
full = spark.read.format("delta").load(p("silver")).count()
log(f"\nincremental table rows {runs[-1]['total']} vs full-rebuild silver rows {full}: equal = {runs[-1]['total'] == full}")
log.metrics.update(runs=runs, full_silver=full)
log.close(); spark.stop()

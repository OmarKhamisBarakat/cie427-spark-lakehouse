# delta features, done on a copy so silver stays as it is
import shutil
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from common import *

spark = spark_session("03-delta-ops"); log = Log("03_delta_ops")
path = p("delta_ops_demo"); shutil.rmtree(path, ignore_errors=True)
silver = spark.read.format("delta").load(p("silver"))
read = lambda **o: spark.read.format("delta").options(**o).load(path)

log.title("Version 0: initial load (inspections before 2026-10-01)")
silver.where("inspection_date < '2026-10-01'").write.format("delta").partitionBy("inspection_year").save(path)
log("rows:", read().count())

log.title("Version 1: APPEND (October 2026)")
octo = silver.where("inspection_date >= '2026-10-01' AND inspection_date < '2026-11-01'")
log("rows to append:", octo.count()); octo.write.format("delta").mode("append").save(path); log("rows:", read().count())

log.title("Version 2: MERGE (new records plus corrections to existing ones)")
new = silver.where("inspection_date >= '2026-11-01'")
fixes = (read().where("inspection_date >= '2026-10-01' AND results = 'Fail'").orderBy("inspection_id").limit(25)
         .withColumn("results", F.lit("Pass w/ Conditions")))
updates = new.unionByName(fixes)
ids = [r[0] for r in fixes.select("inspection_id").collect()]
log(f"source rows: {updates.count()} ({new.count()} new, {len(ids)} corrections)")
(DeltaTable.forPath(spark, path).alias("t").merge(updates.alias("s"), "t.inspection_id = s.inspection_id")
 .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
m = DeltaTable.forPath(spark, path).history(1).first()["operationMetrics"]
log("updated:", m["numTargetRowsUpdated"], "| inserted:", m["numTargetRowsInserted"], "| rows:", read().count())

log.title("Time travel")
for v in (0, 1, 2):
    d = read(versionAsOf=v)
    log(f"version {v}: {d.count()} rows | Fail among the 25 corrected ids: {d.where(F.col('inspection_id').isin(ids) & (F.col('results') == 'Fail')).count()}")
ts = DeltaTable.forPath(spark, path).history().where("version = 1").first()["timestamp"]
log(f"timestampAsOf {ts}: {read(timestampAsOf=str(ts)).count()} rows")
log("SQL syntax:"); log.show(spark.sql(f"SELECT COUNT(*) AS rows_v0 FROM delta.`{path}` VERSION AS OF 0"))

log.title("Schema evolution (version 3)")
extra = (read().orderBy(F.desc("inspection_id")).limit(100)
         .withColumn("inspection_id", F.col("inspection_id") + 10_000_000)
         .withColumn("data_source", F.lit("synthetic_schema_demo")))
try:
    extra.write.format("delta").mode("append").save(path)
    log("unexpected: write accepted")
except Exception as e:
    log("append without mergeSchema rejected:", str(e).split("\n")[0][:160])
extra.write.format("delta").mode("append").option("mergeSchema", "true").save(path)
log("append with mergeSchema=true accepted. New column present:", "data_source" in read().columns)
log.show(read().groupBy("data_source").count())

log.title("Constraints")
spark.sql(f"ALTER TABLE delta.`{path}` ADD CONSTRAINT valid_result CHECK (results IN ('Pass','Fail','Pass w/ Conditions','Out of Business','No Entry','Not Ready','Business Not Located'))")
spark.sql(f"ALTER TABLE delta.`{path}` ADD CONSTRAINT id_present CHECK (inspection_id IS NOT NULL)")
before = read().count()
for label, col, val in [("CHECK valid_result", "results", F.lit("Maybe")), ("CHECK id_present", "inspection_id", F.lit(None).cast("long"))]:
    try:
        read().limit(1).withColumn(col, val).write.format("delta").mode("append").save(path)
        log(label, "-> NOT enforced")
    except Exception as e:
        msg = [l for l in str(e).split("\n") if "violat" in l.lower() or "constraint" in l.lower()]
        log(label, "-> bad row rejected:", (msg[0] if msg else str(e).split("\n")[0])[:220])
log("row count unchanged:", read().count() == before)

log.title("Table history")
h = DeltaTable.forPath(spark, path).history().select("version", "timestamp", "operation", "operationParameters", "operationMetrics").orderBy("version")
for r in h.collect():
    met = {k: v for k, v in (r["operationMetrics"] or {}).items() if k in ("numOutputRows", "numTargetRowsInserted", "numTargetRowsUpdated", "numFiles")}
    log(f"v{r['version']} | {r['timestamp']} | {r['operation']:<24} | {met}")
log.close(); spark.stop()

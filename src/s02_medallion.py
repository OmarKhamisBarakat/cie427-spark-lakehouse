# part 3: bronze -> silver -> gold + data quality checks
import shutil, time
from pyspark.sql import functions as F
from common import *
from transforms import *

spark = spark_session("02-medallion"); log = Log("02_medallion")
for d in ["bronze", "silver", "silver_violations", "quarantine", "dq_results", "gold"]:
    shutil.rmtree(p(d), ignore_errors=True)

log.title("Bronze: raw values plus ingestion metadata")
bronze = (spark.read.parquet(p("parquet")).drop("inspection_year")
          .withColumn("_ingest_ts", F.current_timestamp())
          .withColumn("_source", F.lit(f"chicago food inspections CSV downloaded {CFG['download_date']}")))
bronze.write.format("delta").mode("overwrite").save(p("bronze"))
bronze = spark.read.format("delta").load(p("bronze"))
nb = bronze.count(); log("bronze rows:", nb)

log.title("Silver: cleaned, typed, deduplicated")
silver, quarantine = split_valid(clean(bronze))
silver.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(p("silver"))
quarantine.write.format("delta").mode("overwrite").save(p("quarantine"))
silver = spark.read.format("delta").load(p("silver")); quarantine = spark.read.format("delta").load(p("quarantine"))
ns, nq = silver.count(), quarantine.count()
log(f"silver rows: {ns} | quarantined rows: {nq} | bronze = silver + quarantine: {nb == ns + nq}")
assert nb == ns + nq
log.metrics.update(bronze_rows=nb, silver_rows=ns, quarantine_rows=nq)
log("Silver schema:"); log(silver.schema.simpleString())
log.title("Quarantine reasons")
reasons = quarantine.select(F.explode("dq_errors").alias("reason")).groupBy("reason").count().orderBy(F.desc("count"))
log.show(reasons, truncate=False)
log.metrics["quarantine_reasons"] = {r["reason"]: r["count"] for r in reasons.collect()}
log.title("Sample quarantined records")
log.show(quarantine.select("inspection_id", "dba_name", "city", "state", "inspection_date", "dq_errors"), 5, 30)

log.title("Missing values before (bronze) and after (silver)")
cols = ["aka_name", "license_no", "facility_type", "risk", "city", "state", "zip", "inspection_type", "violations", "latitude"]
def nulls(df): return df.select([F.sum((F.col(c).isNull()).cast("int")).alias(c) for c in cols]).first().asDict()
a, b = nulls(bronze), nulls(silver)
log.show(spark.createDataFrame([(c, int(a[c]), int(b[c])) for c in cols], "column string, bronze_nulls long, silver_nulls long"))
log.title("City spelling before and after")
log(f"distinct city values: bronze {bronze.select('city').distinct().count()} -> silver {silver.select('city').distinct().count()}")

viol = explode_violations(silver)
viol.write.format("delta").mode("overwrite").save(p("silver_violations"))
viol = spark.read.format("delta").load(p("silver_violations"))
log.title("Parsed violations")
log("violation rows:", viol.count(), "| unparsed codes:", viol.where("code IS NULL").count())
log.metrics["violation_rows"] = viol.count()
log.show(viol.select("inspection_id", "code", "title", "comment", "code_era"), 5, 45)

log.title("Data-quality checks on Silver")
checks = {
    "inspection_id is unique": silver.groupBy("inspection_id").count().where("count > 1").count(),
    "inspection_id not null": silver.where("inspection_id IS NULL").count(),
    "results in allowed set": silver.where(~F.col("results").isin(VALID_RESULTS)).count(),
    "risk_level null or 1-3": silver.where("risk_level IS NOT NULL AND risk_level NOT IN (1,2,3)").count(),
    "inspection_date within range": silver.where("inspection_date < '2010-01-01' OR inspection_date > current_date()").count(),
    "zip null or 5 digits": silver.where("zip IS NOT NULL AND NOT zip RLIKE '^[0-9]{5}$'").count(),
    "violation rows reference an inspection": viol.join(silver, "inspection_id", "left_anti").count(),
    "Fail with no recorded violations (warning only)": silver.where("results = 'Fail' AND violations IS NULL").count(),
}
rows = [(k, int(v), "WARN" if "warning" in k and v else ("PASS" if v == 0 else "FAIL")) for k, v in checks.items()]
dq = spark.createDataFrame(rows, "check string, failing_rows long, status string").withColumn("run_ts", F.current_timestamp())
dq.write.format("delta").mode("overwrite").save(p("dq_results"))
log.show(dq.drop("run_ts"), truncate=False)
log.metrics["dq"] = [dict(check=r[0], failing=r[1], status=r[2]) for r in rows]
assert not [r for r in rows if r[2] == "FAIL"]

log.title("Gold tables")
evaluated = F.col("results").isin("Pass", "Fail", "Pass w/ Conditions")
passed = F.col("results").isin("Pass", "Pass w/ Conditions")
def outcome_aggs():
    return [F.count("*").alias("inspections"), F.sum(evaluated.cast("int")).alias("evaluated"),
            F.sum((F.col("results") == "Pass").cast("int")).alias("pass"),
            F.sum((F.col("results") == "Pass w/ Conditions").cast("int")).alias("pass_with_conditions"),
            F.sum((F.col("results") == "Fail").cast("int")).alias("fail"),
            F.round(F.sum((F.col("results") == "Fail").cast("int")) / F.sum(evaluated.cast("int")), 4).alias("fail_rate")]
gold = {
    "yearly_kpis": silver.groupBy("inspection_year").agg(*outcome_aggs(),
        F.round(F.sum(passed.cast("int")) / F.sum(evaluated.cast("int")), 4).alias("pass_rate"),
        F.round(F.avg(F.when(evaluated, F.col("violation_count"))), 2).alias("avg_violations")),
    "outcomes_by_risk": silver.groupBy("risk").agg(*outcome_aggs()),
    "outcomes_by_facility": silver.groupBy("facility_type").agg(*outcome_aggs()).where("evaluated >= 500"),
    "outcomes_by_zip": silver.where("zip IS NOT NULL").groupBy("zip").agg(*outcome_aggs()).where("evaluated >= 500"),
    "outcomes_by_month": silver.groupBy(F.month("inspection_date").alias("month")).agg(*outcome_aggs()),
    "violation_patterns": (viol.groupBy("code_era", "code", "title")
        .agg(F.count("*").alias("times_cited"), F.sum((F.col("results") == "Fail").cast("int")).alias("in_failed"),
             F.round(F.avg((F.col("results") == "Fail").cast("int")), 4).alias("fail_share"))),
}
for name, df in gold.items():
    df.write.format("delta").mode("overwrite").save(p(f"gold/{name}"))
    log(f"gold/{name}: {spark.read.format('delta').load(p('gold/' + name)).count()} rows")
spark.sql(f"CREATE OR REPLACE TEMP VIEW gold_yearly AS SELECT * FROM delta.`{p('gold/yearly_kpis')}`")
log.show(spark.sql("SELECT * FROM gold_yearly ORDER BY inspection_year"), 20)
log.close(); spark.stop()

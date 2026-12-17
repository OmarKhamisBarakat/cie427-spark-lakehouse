# cleaning rules, used by both the full run and the incremental one
from pyspark.sql import functions as F, Window

VALID_RESULTS = ["Pass", "Fail", "Pass w/ Conditions", "Out of Business", "No Entry", "Not Ready", "Business Not Located"]
BUSINESS_KEY = ["license_no", "dba_name", "address", "inspection_date", "inspection_type", "results", "violations"]
CHICAGO_TYPOS = r"^(C+HICAGO+\.?|CHICAGOCHICAGO|CHCICAGO|CHICAG|CHICAGOI|CHIACGO|CHCHICAGO)$"

def _txt(c):
    # trim, fix spaces, uppercase, empty -> null
    v = F.upper(F.trim(F.regexp_replace(F.col(c), r"\s+", " ")))
    return F.when(v == "", None).otherwise(v)

def clean(bronze):
    # nothing gets dropped here, bad rows are just tagged in dq_errors
    city = _txt("city")
    d = (bronze
         .withColumn("dba_name", _txt("dba_name"))
         .withColumn("aka_name", F.coalesce(_txt("aka_name"), _txt("dba_name")))
         .withColumn("facility_type", F.coalesce(_txt("facility_type"), F.lit("UNKNOWN")))
         .withColumn("address", _txt("address"))
         .withColumn("city", F.when(city.rlike(CHICAGO_TYPOS), "CHICAGO").otherwise(city))
         .withColumn("state", _txt("state"))
         .withColumn("state", F.when(F.col("state").isNull() & (F.col("city") == "CHICAGO"), "IL").otherwise(F.col("state")))
         .withColumn("zip", F.when(F.col("zip").rlike(r"^\d{5}"), F.substring("zip", 1, 5)))
         .withColumn("license_no", F.when(F.col("license_no") > 0, F.col("license_no")))
         .withColumn("risk_level", F.when(F.col("risk").rlike("^Risk [123]"), F.regexp_extract("risk", r"Risk (\d)", 1).cast("int")))
         .withColumn("risk", F.coalesce(F.col("risk"), F.lit("Unknown")))
         .withColumn("inspection_type", F.coalesce(_txt("inspection_type"), F.lit("UNKNOWN")))
         .withColumn("results", F.trim("results"))
         .withColumn("violations", F.when(F.trim("violations") == "", None).otherwise(F.col("violations")))
         .withColumn("violation_count", F.when(F.col("violations").isNull(), 0).otherwise(F.size(F.split("violations", r" \| "))))
         .withColumn("has_geo", F.col("latitude").isNotNull() & F.col("longitude").isNotNull())
         .drop("location"))
    # anything in here goes to quarantine
    errors = F.array_compact(F.array(
        F.when(F.col("inspection_id").isNull(), "missing_inspection_id"),
        F.when(F.col("dba_name").isNull(), "missing_business_name"),
        F.when(F.col("inspection_date").isNull(), "missing_date"),
        F.when((F.col("inspection_date") < F.lit("2010-01-01").cast("date")) | (F.col("inspection_date") > F.col("_ingest_ts").cast("date")), "date_out_of_range"),
        F.when(F.col("results").isNull() | ~F.col("results").isin(VALID_RESULTS), "invalid_result"),
        F.when(F.col("state") != "IL", "non_illinois_address"),
        F.when(F.col("has_geo") & (~F.col("latitude").between(41.6, 42.1) | ~F.col("longitude").between(-87.95, -87.5)), "coordinates_outside_chicago")))
    return d.withColumn("dq_errors", errors).withColumn("inspection_year", F.year("inspection_date"))

def split_valid(cleaned):
    # for duplicates keep the smallest id
    bad = cleaned.where(F.size("dq_errors") > 0)
    ok = cleaned.where(F.size("dq_errors") == 0)
    by_id = Window.partitionBy("inspection_id").orderBy(F.col("_ingest_ts").desc())
    by_key = Window.partitionBy(*BUSINESS_KEY).orderBy("inspection_id")
    ranked = ok.withColumn("rn_id", F.row_number().over(by_id))
    dup_id = ranked.where("rn_id > 1").drop("rn_id").withColumn("dq_errors", F.array(F.lit("duplicate_inspection_id")))
    ranked = ranked.where("rn_id = 1").drop("rn_id").withColumn("rn_key", F.row_number().over(by_key))
    dup_key = ranked.where("rn_key > 1").drop("rn_key").withColumn("dq_errors", F.array(F.lit("duplicate_record")))
    silver = ranked.where("rn_key = 1").drop("rn_key", "dq_errors")
    return silver, bad.unionByName(dup_id).unionByName(dup_key)

def explode_violations(silver):
    # violations is one long string split by |, make it one row each
    v = (silver.where("violations IS NOT NULL")
         .select("inspection_id", "inspection_date", "inspection_year", "results", "facility_type", "risk_level",
                 F.explode(F.split("violations", r" \| ")).alias("item")))
    return (v.withColumn("code", F.regexp_extract("item", r"^\s*(\d+)\.", 1).cast("int"))
             .withColumn("title", F.trim(F.regexp_extract("item", r"^\s*\d+\.\s*(.*?)(\s+-\s+Comments:|$)", 1)))
             .withColumn("comment", F.regexp_extract("item", r"(?s)- Comments:\s*(.*)$", 1))
             # city changed the violation codes in July 2018, same number means something else
             .withColumn("code_era", F.when(F.col("inspection_date") < F.lit("2018-07-01").cast("date"), "pre-2018-07").otherwise("post-2018-07"))
             .drop("item"))

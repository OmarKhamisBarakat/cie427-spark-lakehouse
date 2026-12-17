# stuff all the scripts use: spark session, paths, schema, logging, timing
import json, os, statistics, sys, time, io, contextlib
from pathlib import Path
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parents[1]
CFG = json.loads((ROOT / "config" / "pipeline.conf.json").read_text())
RAW = str(ROOT / CFG["raw_csv"])
OUT = ROOT / CFG["output_dir"]
RES = ROOT / CFG["results_dir"]
RES.mkdir(exist_ok=True); OUT.mkdir(exist_ok=True)

def p(name):
    return str(OUT / name)

RAW_SCHEMA = T.StructType([T.StructField(n, t, True) for n, t in [
    ("inspection_id", T.LongType()), ("dba_name", T.StringType()), ("aka_name", T.StringType()),
    ("license_no", T.LongType()), ("facility_type", T.StringType()), ("risk", T.StringType()),
    ("address", T.StringType()), ("city", T.StringType()), ("state", T.StringType()),
    ("zip", T.StringType()), ("inspection_date", T.DateType()), ("inspection_type", T.StringType()),
    ("results", T.StringType()), ("violations", T.StringType()), ("latitude", T.DoubleType()),
    ("longitude", T.DoubleType()), ("location", T.StringType())]])

def spark_session(app):
    b = (SparkSession.builder.appName(app).master(CFG["spark_master"])
         .config("spark.driver.memory", CFG["driver_memory"])
         .config("spark.sql.shuffle.partitions", CFG["shuffle_partitions"])
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    s = configure_spark_with_delta_pip(b).getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    return s

def read_raw_csv(spark):
    # comments have quotes and newlines inside them, hence multiLine + escape
    return (spark.read.schema(RAW_SCHEMA)
            .option("header", True).option("multiLine", True).option("quote", '"').option("escape", '"')
            .option("dateFormat", "MM/dd/yyyy").option("mode", "PERMISSIVE")
            .csv(RAW))

class Log:
    # prints and also saves to results/, I use these files in the report
    def __init__(self, name):
        self.f = open(RES / f"{name}.txt", "w")
        self.metrics = {}; self.name = name
    def __call__(self, *a):
        s = " ".join(str(x) for x in a); print(s); self.f.write(s + "\n"); self.f.flush()
    def title(self, t):
        self("\n=== " + t + " ===")
    def show(self, df, n=20, truncate=40):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            df.show(n, truncate=truncate)
        self(buf.getvalue().rstrip())
    def plan(self, df):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            df.explain("formatted")
        self(buf.getvalue().rstrip())
    def close(self):
        (RES / f"{self.name}.json").write_text(json.dumps(self.metrics, indent=2, default=str))
        self.f.close()

def timed(fn, runs=None, warmup=1):
    # run it once to warm up, then take the median
    for _ in range(warmup): fn()
    ts = []
    for _ in range(runs or CFG["timing_runs"]):
        t = time.perf_counter(); fn(); ts.append(time.perf_counter() - t)
    return round(statistics.median(ts), 3)

def dir_size_mb(path, suffix=".parquet"):
    return round(sum(f.stat().st_size for f in Path(path).rglob("*" + suffix)) / 1e6, 2)

def run(df):
    # noop write = run the whole thing without collecting it
    df.write.format("noop").mode("overwrite").save()

# part 4: kpis, outcomes, violations, plots
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import functions as F, Window
from common import *

spark = spark_session("04-analysis"); log = Log("04_analysis")
FIG = RES / "figures"; FIG.mkdir(exist_ok=True)
silver = spark.read.format("delta").load(p("silver")).cache()
viol = spark.read.format("delta").load(p("silver_violations"))
silver.createOrReplaceTempView("inspections"); viol.createOrReplaceTempView("violations")
def q(sql, n=30, t=45):
    d = spark.sql(sql); log.show(d, n, t); return d.toPandas()

log.title("KPI definitions")
log("""KPI1 Pass rate = (Pass + Pass w/ Conditions) / (Pass + Pass w/ Conditions + Fail)
KPI2 Conditional-pass share = Pass w/ Conditions / evaluated
KPI3 Average violations per evaluated inspection
KPI4 Re-inspection recovery rate = passed re-inspections / evaluated re-inspections
KPI5 Fail-to-pass recovery = share of failed inspections whose next evaluated visit (same licence) passed, and median days""")
EV = "results IN ('Pass','Fail','Pass w/ Conditions')"
log.title("KPI1-3 overall")
k = q(f"""SELECT COUNT(*) evaluated, ROUND(AVG(IF(results!='Fail',1,0)),4) pass_rate,
  ROUND(AVG(IF(results='Pass w/ Conditions',1,0)),4) conditional_share, ROUND(AVG(violation_count),2) avg_violations
  FROM inspections WHERE {EV}""")
log.title("KPI4 re-inspections")
k4 = q(f"""SELECT IF(inspection_type LIKE '%RE-INSPECTION%','re-inspection','first/other') visit, COUNT(*) evaluated,
  ROUND(AVG(IF(results!='Fail',1,0)),4) pass_rate FROM inspections WHERE {EV} GROUP BY 1 ORDER BY 1""")
log.title("KPI5 fail-to-pass recovery")
k5 = q(f"""WITH x AS (SELECT license_no, inspection_date, results,
    LEAD(results) OVER w next_result, LEAD(inspection_date) OVER w next_date
  FROM inspections WHERE {EV} AND license_no IS NOT NULL WINDOW w AS (PARTITION BY license_no ORDER BY inspection_date, inspection_id))
  SELECT COUNT(*) failed_visits, COUNT(next_result) with_follow_up,
    ROUND(AVG(IF(next_result IS NULL, NULL, IF(next_result!='Fail',1,0))),4) recovered_share,
    PERCENTILE_APPROX(IF(next_result!='Fail', DATEDIFF(next_date, inspection_date), NULL), 0.5) median_days_to_pass
  FROM x WHERE results='Fail'""")

log.title("Outcomes by year")
year = q(f"""SELECT inspection_year, SUM(IF(results='Pass',1,0)) pass, SUM(IF(results='Pass w/ Conditions',1,0)) pass_cond,
  SUM(IF(results='Fail',1,0)) fail, ROUND(AVG(IF(results='Fail',1,0)),4) fail_rate FROM inspections WHERE {EV} GROUP BY 1 ORDER BY 1""")
log.title("Outcomes by risk")
risk = q(f"""SELECT risk, COUNT(*) evaluated, ROUND(AVG(IF(results='Pass',1,0)),4) pass_share,
  ROUND(AVG(IF(results='Pass w/ Conditions',1,0)),4) cond_share, ROUND(AVG(IF(results='Fail',1,0)),4) fail_rate
  FROM inspections WHERE {EV} GROUP BY 1 HAVING COUNT(*)>100 ORDER BY 1""")
log.title("Outcomes by facility type (at least 1000 evaluated)")
fac = q(f"""SELECT facility_type, COUNT(*) evaluated, ROUND(AVG(IF(results='Fail',1,0)),4) fail_rate FROM inspections
  WHERE {EV} GROUP BY 1 HAVING COUNT(*)>=1000 ORDER BY fail_rate DESC""")
log.title("Highest and lowest fail-rate ZIP codes (at least 1000 evaluated)")
zips = q(f"""WITH z AS (SELECT zip, COUNT(*) evaluated, ROUND(AVG(IF(results='Fail',1,0)),4) fail_rate FROM inspections
  WHERE {EV} AND zip IS NOT NULL GROUP BY 1 HAVING COUNT(*)>=1000)
  (SELECT * FROM z ORDER BY fail_rate DESC LIMIT 5) UNION ALL (SELECT * FROM z ORDER BY fail_rate LIMIT 5) ORDER BY fail_rate DESC""")
log.title("Outcomes by month")
month = q(f"""SELECT MONTH(inspection_date) month, COUNT(*) evaluated, ROUND(AVG(IF(results='Fail',1,0)),4) fail_rate
  FROM inspections WHERE {EV} GROUP BY 1 ORDER BY 1""")

for era in ["pre-2018-07", "post-2018-07"]:
    log.title(f"Most common violations in FAILED inspections, {era}")
    top = q(f"""WITH f AS (SELECT COUNT(*) n FROM inspections WHERE results='Fail' AND inspection_date {'<' if era.startswith('pre') else '>='} '2018-07-01')
      SELECT code, FIRST(title) title, COUNT(DISTINCT inspection_id) failed_inspections,
      ROUND(COUNT(DISTINCT inspection_id)/(SELECT n FROM f),4) share_of_fails
      FROM violations WHERE results='Fail' AND code_era='{era}' GROUP BY code ORDER BY failed_inspections DESC LIMIT 10""", 10, 70)
    if era.startswith("post"): top_post = top
log.title("Violations most associated with failure, post-2018-07 (cited at least 1000 times)")
assoc = q("""SELECT code, FIRST(title) title, COUNT(*) cited, ROUND(AVG(IF(results='Fail',1,0)),4) fail_share FROM violations
  WHERE code_era='post-2018-07' AND results IN ('Pass','Fail','Pass w/ Conditions') GROUP BY code HAVING COUNT(*)>=1000
  ORDER BY fail_share DESC LIMIT 10""", 10, 70)

plt.rcParams.update({"figure.dpi": 160, "font.size": 9, "axes.spines.top": False, "axes.spines.right": False})
def save(name):
    plt.tight_layout(); plt.savefig(FIG / f"{name}.png"); plt.close()
ax = year.set_index("inspection_year")[["pass", "pass_cond", "fail"]].div(year.set_index("inspection_year")[["pass", "pass_cond", "fail"]].sum(axis=1), axis=0).plot.bar(stacked=True, figsize=(7, 3.3), color=["#2a9d8f", "#e9c46a", "#e76f51"])
ax.set_ylabel("share of evaluated inspections"); ax.set_xlabel(""); ax.legend(["Pass", "Pass w/ Conditions", "Fail"], ncol=3, loc="lower center", bbox_to_anchor=(.5, 1), frameon=False); save("outcomes_by_year")
fac.sort_values("fail_rate").plot.barh(x="facility_type", y="fail_rate", figsize=(7, 3.8), legend=False, color="#e76f51"); plt.xlabel("fail rate"); plt.ylabel(""); save("fail_rate_by_facility")
tp = top_post.iloc[::-1]; plt.figure(figsize=(7, 3.6)); plt.barh([f"{int(c)}. {t[:45]}" for c, t in zip(tp.code, tp.title)], tp.share_of_fails, color="#457b9d"); plt.xlabel("share of failed inspections citing it (post July 2018)"); save("top_violations")
month.plot.line(x="month", y="fail_rate", marker="o", figsize=(7, 2.8), legend=False, color="#e76f51"); plt.ylabel("fail rate"); plt.xticks(range(1, 13)); save("fail_rate_by_month")
log.metrics = {n: d.to_dict("records") for n, d in dict(overall=k, reinspect=k4, recovery=k5, year=year, risk=risk, facility=fac, zips=zips, month=month, top_post=top_post, assoc=assoc).items()}
log.close(); spark.stop()

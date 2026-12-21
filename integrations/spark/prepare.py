"""Run with spark-submit; source must be JSON Lines with consistent typed columns."""
import argparse,json
from pathlib import Path
def main():
    from pyspark.sql import SparkSession,functions as F
    p=argparse.ArgumentParser();p.add_argument("--input",required=True);p.add_argument("--output",required=True);p.add_argument("--contract",required=True);p.add_argument("--partitions",type=int,default=4);a=p.parse_args()
    contract=json.loads(Path(a.contract).read_text())
    spark=SparkSession.builder.appName("AISX DataFlowIQ distributed preparation").getOrCreate()
    try:
        df=spark.read.option("mode","FAILFAST").json(a.input)
        # Preserve invalid values for the API quality gate; no deduplication or row dropping.
        missing=set(contract["columns"])-set(df.columns)
        for k in sorted(missing): df=df.withColumn(k,F.lit(None))
        for k,c in contract["columns"].items():
            if c["kind"]=="string" and dict(df.dtypes).get(k)=="string": df=df.withColumn(k,F.trim(F.col(k)))
        df=df.select(*contract["columns"]).repartition(a.partitions,F.col(contract["primary_key"]))
        df.write.mode("errorifexists").option("maxRecordsPerFile",1000).option("ignoreNullFields","false").json(a.output)
    finally: spark.stop()
if __name__=="__main__":main()

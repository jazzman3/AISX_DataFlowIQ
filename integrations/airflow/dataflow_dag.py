"""Airflow 3 DAG. Mount a curated dataset and contract read-only at worker paths."""
import os
from datetime import datetime,timedelta,timezone
from airflow.sdk import dag,task
@dag(dag_id="aisx_dataflow_batch",schedule=None,start_date=datetime(2026,1,1,tzinfo=timezone.utc),catchup=False,max_active_runs=1,default_args={"retries":2,"retry_delay":timedelta(seconds=30)})
def pipeline():
    @task
    def ingest():
        import json
        from pathlib import Path
        from dataflowiq.cli import api_ingest,load_records,csv_types
        from dataflowiq.pipeline import digest
        path=Path(os.environ["DATAFLOW_INPUT_FILE"])
        contract=json.loads(Path(os.environ["DATAFLOW_CONTRACT_FILE"]).read_text())
        rows=load_records(path)
        if path.suffix==".csv": rows=csv_types(rows,contract)
        body={"dataset":os.environ["DATAFLOW_DATASET"],"source":path.name,"contract":contract,"records":rows}
        body["request_id"]=digest(body)
        result=api_ingest(body)
        return {"status":result["status"],"version_id":result["version_id"],"request_id":result["request_id"]}
    @task
    def quality_gate(result):
        if result["status"]!="published" or not result["version_id"]: raise ValueError("DataFlowIQ gate blocked publication")
        return result["version_id"]
    quality_gate(ingest())
pipeline()

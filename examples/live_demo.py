"""Run against a running API using synthetic data only."""
import os,json,uuid,urllib.request
from pathlib import Path
from dataflowiq.cli import api_ingest
from dataflowiq.pipeline import canonical
ROOT=Path(__file__).parent
contract=json.loads((ROOT/"contract.json").read_text());rows=json.loads((ROOT/"documents.json").read_text())
tag=uuid.uuid4().hex
body={"dataset":"docs","request_id":"demo-"+tag,"source":"synthetic","contract":contract,"records":rows}
def call(path,payload=None):
    req=urllib.request.Request(os.environ.get("DATAFLOW_API","http://127.0.0.1:8000")+path,data=None if payload is None else canonical(payload).encode(),headers={"Authorization":"Bearer "+os.environ["DATAFLOW_READ_KEY"],"Content-Type":"application/json"})
    with urllib.request.urlopen(req,timeout=10) as r: return r.read().decode()
a=api_ingest(body); replay=api_ingest(body); assert a==replay
vid=a["version_id"]; assert a["accepted_count"]==2 and a["rejected_count"]==1
v=json.loads(call("/api/versions/"+vid)); assert "email" not in v["records"][0]
b=api_ingest({**body,"dataset":"derived","request_id":"child-"+tag,"upstream_version":vid})
strict={**contract,"quality_threshold":1}
blocked=api_ingest({**body,"request_id":"blocked-"+tag,"contract":strict});assert blocked["status"]=="blocked"
stream=api_ingest({**body,"request_id":"stream-"+tag,"mode":"stream","records":[rows[0]]})
rag=[json.loads(x) for x in call("/api/export/"+vid,{"kind":"rag","text_fields":["content"]}).splitlines()]
sft=[json.loads(x) for x in call("/api/export/"+vid,{"kind":"sft","prompt_field":"question","response_field":"answer"}).splitlines()]
result={"batch":a,"replay_identical":a==replay,"version":v,"lineage":json.loads(call("/api/lineage/"+b["version_id"])),"blocked":blocked,"stream":stream,"rag":rag,"sft":sft,"analytics":json.loads(call("/api/analytics"))}
print(json.dumps(result,indent=2))

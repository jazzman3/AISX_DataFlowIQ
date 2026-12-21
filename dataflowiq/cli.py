import argparse,csv,json,os,hashlib
from pathlib import Path
import urllib.request
from .models import Batch
from .pipeline import canonical,digest
def api_ingest(payload):
    data=canonical(payload).encode()
    req=urllib.request.Request(os.environ.get("DATAFLOW_API","http://127.0.0.1:8000").rstrip("/")+"/api/ingest",data=data,headers={"Content-Type":"application/json","Authorization":"Bearer "+os.environ["DATAFLOW_WRITE_KEY"]})
    with urllib.request.urlopen(req,timeout=30) as r: return json.load(r)
def load_records(path):
    p=Path(path)
    if p.stat().st_size>2_000_000: raise ValueError("file exceeds 2 MB; split first")
    if p.suffix==".csv":
        with p.open(encoding="utf-8-sig",newline="") as f: return list(csv.DictReader(f))
    if p.suffix==".jsonl": return [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.strip()]
    return json.loads(p.read_text(encoding="utf-8"))
def csv_types(rows,contract):
    for row in rows:
        for k,c in contract["columns"].items():
            v=row.get(k)
            if v is None or v=="": row[k]=None; continue
            try:
                if c["kind"]=="integer": row[k]=int(v)
                elif c["kind"]=="number": row[k]=float(v)
                elif c["kind"]=="boolean" and v.lower() in ("true","false"): row[k]=v.lower()=="true"
            except (ValueError,TypeError): pass
    return rows
def main():
    p=argparse.ArgumentParser(); sub=p.add_subparsers(dest="cmd",required=True)
    serve=sub.add_parser("serve"); serve.add_argument("--host",default="127.0.0.1"); serve.add_argument("--port",type=int,default=8000)
    ingest=sub.add_parser("ingest"); ingest.add_argument("file"); ingest.add_argument("--contract",required=True); ingest.add_argument("--dataset",required=True); ingest.add_argument("--request-id"); ingest.add_argument("--upstream-version"); ingest.add_argument("--engine",choices=["python","polars"],default="python")
    args=p.parse_args()
    if args.cmd=="serve":
        import uvicorn
        uvicorn.run("dataflowiq.api:create_app",factory=True,host=args.host,port=args.port)
    else:
        contract=json.loads(Path(args.contract).read_text())
        rows=load_records(args.file)
        if Path(args.file).suffix==".csv": rows=csv_types(rows,contract)
        payload={"dataset":args.dataset,"source":Path(args.file).name,"contract":contract,"records":rows,"engine":args.engine,"upstream_version":args.upstream_version}
        payload["request_id"]=args.request_id or digest(payload)
        payload=Batch.model_validate(payload).model_dump(mode="json")
        print(json.dumps(api_ingest(payload),indent=2))
if __name__=="__main__": main()

import unittest,tempfile,json,sys
from pathlib import Path
from copy import deepcopy
from unittest.mock import Mock
from fastapi.testclient import TestClient
from dataflowiq.store import Store,Conflict,Missing
from dataflowiq.models import Batch,Export,Contract
from dataflowiq.api import create_app
from dataflowiq.pipeline import transform,digest
from integrations.kafka_worker import process,payload_for
BASE=Path(__file__).resolve().parents[1]
CONTRACT=json.loads((BASE/"examples/contract.json").read_text())
RECORDS=json.loads((BASE/"examples/documents.json").read_text())
def batch(**kw):
    x={"dataset":"docs","request_id":"one","source":"fixture","contract":deepcopy(CONTRACT),"records":deepcopy(RECORDS)};x.update(kw);return Batch.model_validate(x)
class Core(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.db=Store("sqlite:///"+self.tmp.name+"/test.db");self.db.init()
    def tearDown(self):self.tmp.cleanup()
    def test_publish(self):
        x=self.db.ingest(batch());self.assertEqual(x["status"],"published");self.assertEqual(x["accepted_count"],2);self.assertEqual(x["rejected_count"],1)
    def test_feature(self):
        r,_=transform(batch());self.assertAlmostEqual(r[0]["click_rate"],.12);self.assertEqual(r[0]["content_length"],len(RECORDS[0]["content"]))
    def test_projection(self):
        r,_=transform(batch());self.assertNotIn("email",r[0])
    def test_rejection_no_raw(self):
        r=self.db.ingest(batch());self.assertEqual(r["details"]["rejected"],[{"row":2,"errors":["views:minimum"]}])
    def test_block(self):
        c=deepcopy(CONTRACT);c["quality_threshold"]=1;x=self.db.ingest(batch(contract=c));self.assertEqual(x["status"],"blocked");self.assertIsNone(x["version_id"]);self.assertEqual(self.db.versions(),[])
    def test_idempotence(self):
        a=self.db.ingest(batch());b=self.db.ingest(batch());self.assertEqual(a,b);self.assertEqual(self.db.analytics()["runs"],1)
    def test_conflict(self):
        self.db.ingest(batch());self.assertRaises(Conflict,self.db.ingest,batch(source="changed"))
    def test_content_addressing(self):
        a=self.db.ingest(batch());b=self.db.ingest(batch(request_id="two",records=list(reversed(RECORDS))));self.assertEqual(a["version_id"],b["version_id"]);self.assertEqual(len(self.db.versions()),1)
    def test_lineage(self):
        a=self.db.ingest(batch());b=self.db.ingest(batch(request_id="child",dataset="derived",upstream_version=a["version_id"]));l=self.db.lineage(b["version_id"]);self.assertEqual(l["edges"][0]["from"],a["version_id"])
    def test_missing_parent(self):
        self.assertRaises(Missing,self.db.ingest,batch(upstream_version="f"*64))
        self.assertEqual(self.db.runs(),[])
    def test_duplicate(self):
        r,e=transform(batch(records=[RECORDS[0],RECORDS[0]]));self.assertEqual(len(r),1);self.assertIn("id:duplicate",e[0]["errors"])
    def test_zero_ratio(self):
        a=deepcopy(RECORDS[0]);a["views"]=0;r,e=transform(batch(records=[a]));self.assertIsNone(r[0]["click_rate"])
    def test_boolean_not_number(self):
        a=deepcopy(RECORDS[0]);a["views"]=True;r,e=transform(batch(records=[a]));self.assertEqual(r,[])
    def test_optional(self):
        r,e=transform(batch(records=[RECORDS[1]]));self.assertEqual(len(r),1)
    def test_bad_contract(self):
        c=deepcopy(CONTRACT);c["output_fields"].remove("id");self.assertRaises(ValueError,Contract.model_validate,c)
    def test_rag(self):
        x=self.db.ingest(batch());r=self.db.export(x["version_id"],Export(kind="rag",text_fields=["content"]));self.assertEqual(len(r),2);self.assertEqual(r[0]["metadata"]["version"],x["version_id"])
    def test_sft(self):
        x=self.db.ingest(batch());r=self.db.export(x["version_id"],Export(kind="sft",prompt_field="question",response_field="answer"));self.assertEqual(r[0]["messages"][1]["content"],RECORDS[0]["answer"])
    def test_export_excluded(self):
        x=self.db.ingest(batch());self.assertRaises(ValueError,self.db.export,x["version_id"],Export(kind="rag",text_fields=["email"]))
    def test_analytics(self):
        self.db.ingest(batch(mode="stream"));a=self.db.analytics();self.assertEqual(a["stream_hours"][0]["records"],3);self.assertEqual(a["rejected"],1)
    def test_all_invalid(self):
        x=self.db.ingest(batch(records=[RECORDS[2]]));self.assertEqual(x["status"],"blocked")
    def test_auth_api(self):
        k={"writer":"w"*32,"reader":"r"*32}
        with TestClient(create_app(self.db,k)) as c:
            self.assertEqual(c.get("/health").status_code,200);self.assertEqual(c.get("/api/runs").status_code,401)
            rd={"Authorization":"Bearer "+k["reader"]};wr={"Authorization":"Bearer "+k["writer"]}
            self.assertEqual(c.post("/api/ingest",json=batch().model_dump(mode="json"),headers=rd).status_code,401)
            a=c.post("/api/ingest",json=batch().model_dump(mode="json"),headers=wr);self.assertEqual(a.status_code,200)
            self.assertEqual(c.get("/api/versions",headers=rd).status_code,200)
    def test_api_errors(self):
        with TestClient(create_app(self.db,{"writer":"w"*32,"reader":"r"*32})) as c:
            wr={"Authorization":"Bearer "+"w"*32}
            self.assertEqual(c.post("/api/ingest",json={"secret":"private"},headers=wr).json(),{"detail":"request validation failed"})
            self.assertEqual(c.get("/api/versions/"+"f"*64,headers=wr).status_code,404)
    def test_body_limit(self):
        with TestClient(create_app(self.db,{"writer":"w"*32,"reader":"r"*32})) as c:
            a=c.post("/api/ingest",content=b"x"*2500001,headers={"Authorization":"Bearer "+"w"*32})
            self.assertEqual(a.status_code,413)
    def test_persistence(self):
        a=self.db.ingest(batch()); another=Store(self.db.url);another.init()
        self.assertEqual(another.version(a["version_id"])["row_count"],2)
    def test_kafka_commit(self):
        m=Mock();m.value.return_value=json.dumps(RECORDS[0]).encode();m.topic.return_value="docs";m.partition.return_value=0;m.offset.return_value=42
        consumer=Mock();send=Mock(return_value={"status":"published"})
        process(m,consumer,"cluster","docs",CONTRACT,send);consumer.commit.assert_called_once_with(message=m,asynchronous=False)
        self.assertEqual(payload_for(m,"cluster","docs",CONTRACT)["request_id"],payload_for(m,"cluster","docs",CONTRACT)["request_id"])
    def test_kafka_failure_no_commit(self):
        m=Mock();m.value.return_value=b'{}';m.topic.return_value="docs";m.partition.return_value=0;m.offset.return_value=0
        c=Mock();self.assertRaises(OSError,process,m,c,"cluster","docs",CONTRACT,Mock(side_effect=OSError));c.commit.assert_not_called()
    def test_polars_if_installed(self):
        try: import polars
        except ImportError: self.skipTest("Polars not installed")
        r,_=transform(batch(engine="polars"));p,_=transform(batch());self.assertEqual(r,p)
if __name__=="__main__": unittest.main()

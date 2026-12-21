from contextlib import contextmanager
from datetime import datetime,timezone
from pathlib import Path
import sqlite3,json,os
from .pipeline import canonical,digest,transform,export_rows

SCHEMA=[
"""CREATE TABLE IF NOT EXISTS runs (request_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, dataset TEXT NOT NULL, source TEXT NOT NULL, mode TEXT NOT NULL, created_at TEXT NOT NULL, status TEXT NOT NULL, input_count INTEGER NOT NULL, accepted_count INTEGER NOT NULL, rejected_count INTEGER NOT NULL, version_id TEXT, details TEXT NOT NULL)""",
"""CREATE TABLE IF NOT EXISTS versions (id TEXT PRIMARY KEY, dataset TEXT NOT NULL, created_at TEXT NOT NULL, upstream_version TEXT, contract TEXT NOT NULL, records TEXT NOT NULL, row_count INTEGER NOT NULL)""",
"""CREATE INDEX IF NOT EXISTS runs_created ON runs(created_at)""",
"""CREATE INDEX IF NOT EXISTS runs_dataset ON runs(dataset)""",
"""CREATE INDEX IF NOT EXISTS versions_dataset ON versions(dataset)"""]
def now(): return datetime.now(timezone.utc).isoformat()
class Conflict(Exception): pass
class Missing(Exception): pass
class Store:
    def __init__(self,url=None):
        self.url=url or os.environ.get("DATAFLOW_DB","sqlite:///state/dataflow.db")
        self.pg=self.url.startswith(("postgresql://","postgres://"))
        if not self.pg:
            if not self.url.startswith("sqlite:///"): raise ValueError("unsupported DB URL")
            self.path=self.url[len("sqlite:///"):]
            Path(self.path).parent.mkdir(parents=True,exist_ok=True)
    @contextmanager
    def connection(self,write=False):
        if self.pg:
            import psycopg
            from psycopg.rows import dict_row
            conn=psycopg.connect(self.url,row_factory=dict_row,connect_timeout=10)
        else:
            conn=sqlite3.connect(self.path,timeout=15); conn.row_factory=sqlite3.Row
        try:
            if write:
                if self.pg: conn.execute("SELECT pg_advisory_xact_lock(839460122)")
                else: conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except BaseException: conn.rollback(); raise
        finally: conn.close()
    def q(self,c,sql,params=()): return c.execute(sql.replace("?","%s") if self.pg else sql,params)
    def init(self):
        with self.connection(write=True) as c:
            for stmt in SCHEMA: self.q(c,stmt)
    def ingest(self,batch):
        body=batch.model_dump(mode="json")
        if len(canonical(body).encode())>2_000_000: raise ValueError("batch exceeds 2 MB canonical JSON")
        fp=digest(body)
        # Compute outside write transaction, no side effects.
        rows,rejected=transform(batch)
        count=len(batch.records); accepted=len(rows); score=accepted/count
        status="published" if accepted and score>=batch.contract.quality_threshold else "blocked"
        contract=batch.contract.model_dump(mode="json")
        vid=digest({"dataset":batch.dataset,"parent":batch.upstream_version,"contract":contract,"records":rows}) if status=="published" else None
        with self.connection(write=True) as c:
            previous=self.q(c,"SELECT * FROM runs WHERE request_id=?",(batch.request_id,)).fetchone()
            if previous:
                if previous["fingerprint"]!=fp: raise Conflict("request ID reused with different input")
                return self.decode(previous)
            if batch.upstream_version and not self.q(c,"SELECT id FROM versions WHERE id=?",(batch.upstream_version,)).fetchone(): raise Missing("upstream version not found")
            created=now()
            if vid:
                self.q(c,"INSERT INTO versions VALUES (?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING",(vid,batch.dataset,created,batch.upstream_version,canonical(contract),canonical(rows),accepted))
            details={"quality_score":score,"rejected":rejected,"engine":batch.engine,"upstream_version":batch.upstream_version}
            self.q(c,"INSERT INTO runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",(batch.request_id,fp,batch.dataset,batch.source,batch.mode,created,status,count,accepted,len(rejected),vid,canonical(details)))
            return self.decode(self.q(c,"SELECT * FROM runs WHERE request_id=?",(batch.request_id,)).fetchone())
    @staticmethod
    def decode(row):
        d=dict(row)
        for k in ("details","contract","records"):
            if k in d: d[k]=json.loads(d[k])
        d.pop("fingerprint",None)
        return d
    def runs(self,limit=50):
        with self.connection() as c: return [self.decode(r) for r in self.q(c,"SELECT * FROM runs ORDER BY created_at DESC,request_id LIMIT ?",(limit,))]
    def versions(self,limit=50):
        with self.connection() as c: return [dict(r) for r in self.q(c,"SELECT id,dataset,created_at,upstream_version,row_count FROM versions ORDER BY created_at DESC,id LIMIT ?",(limit,))]
    def version(self,vid):
        with self.connection() as c:
            row=self.q(c,"SELECT * FROM versions WHERE id=?",(vid,)).fetchone()
            if not row: raise Missing("version not found")
            return self.decode(row)
    def lineage(self,vid):
        nodes=[]; edges=[]; seen=set()
        with self.connection() as c:
            while vid:
                if vid in seen: raise Conflict("lineage cycle")
                seen.add(vid)
                r=self.q(c,"SELECT id,dataset,created_at,upstream_version,row_count FROM versions WHERE id=?",(vid,)).fetchone()
                if not r: raise Missing("version not found")
                node=dict(r)
                node["runs"]=[dict(x) for x in self.q(c,"SELECT request_id,source,mode,created_at FROM runs WHERE version_id=? ORDER BY created_at",(vid,))]
                nodes.append(node)
                parent=r["upstream_version"]
                if parent: edges.append({"from":parent,"to":vid})
                vid=parent
        return {"nodes":nodes,"edges":edges}
    def analytics(self):
        with self.connection() as c:
            x=self.q(c,"SELECT COUNT(*) AS runs,COALESCE(SUM(input_count),0) AS records,COALESCE(SUM(rejected_count),0) AS rejected,COALESCE(SUM(CASE WHEN status='blocked' THEN 1 ELSE 0 END),0) AS blocked FROM runs").fetchone()
            by=[dict(r) for r in self.q(c,"SELECT SUBSTR(created_at,1,13) AS hour,COUNT(*) AS runs,SUM(input_count) AS records,SUM(rejected_count) AS rejected FROM runs WHERE mode='stream' GROUP BY SUBSTR(created_at,1,13) ORDER BY hour DESC LIMIT 24")]
            n=self.q(c,"SELECT COUNT(*) AS n FROM versions").fetchone()["n"]
            return {**dict(x),"versions":n,"stream_hours":by}
    def export(self,vid,cfg):
        v=self.version(vid)
        return export_rows(v["records"],vid,cfg,v["contract"]["primary_key"])

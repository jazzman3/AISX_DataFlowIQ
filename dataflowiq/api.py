import os,secrets,json
from contextlib import asynccontextmanager
from pathlib import Path
from fastapi import FastAPI,HTTPException,Depends,Header,Query,Request
from fastapi.responses import FileResponse,Response
from fastapi.staticfiles import StaticFiles
from fastapi.exceptions import RequestValidationError
from .models import Batch,Export
from .store import Store,Conflict,Missing
from .pipeline import canonical
class BodyLimit:
    def __init__(self,app,limit=2_500_000):
        self.app=app;self.limit=limit
    async def __call__(self,scope,receive,send):
        if scope["type"]!="http" or scope["method"]!="POST": return await self.app(scope,receive,send)
        chunks=[]; size=0
        while True:
            msg=await receive()
            if msg["type"]=="http.disconnect": return
            chunk=msg.get("body",b""); size+=len(chunk)
            if size>self.limit:
                return await Response('{"detail":"request too large"}',413,media_type="application/json")(scope,receive,send)
            chunks.append(chunk)
            if not msg.get("more_body"): break
        sent=False
        async def replay():
            nonlocal sent
            if not sent:
                sent=True
                return {"type":"http.request","body":b"".join(chunks),"more_body":False}
            return await receive()
        await self.app(scope,replay,send)

def create_app(store=None,keys=None):
    db=store or Store()
    keys=keys or {"writer":os.environ.get("DATAFLOW_WRITE_KEY",""),"reader":os.environ.get("DATAFLOW_READ_KEY","")}
    @asynccontextmanager
    async def lifespan(app):
        if any(len(v)<24 for v in keys.values()) or len(set(keys.values()))!=len(keys): raise RuntimeError("configure distinct keys of at least 24 characters")
        db.init()
        yield
    app=FastAPI(title="AISX DataFlowIQ",version="1.0.0",lifespan=lifespan)
    app.add_middleware(BodyLimit)
    def auth(write=False):
        def verify(authorization:str=Header(default="")):
            token=authorization.removeprefix("Bearer ") if authorization.startswith("Bearer ") else ""
            if token and secrets.compare_digest(token,keys["writer"]): return
            if not write and token and secrets.compare_digest(token,keys["reader"]): return
            raise HTTPException(401,"authentication required",headers={"WWW-Authenticate":"Bearer"})
        return verify
    read=auth(); write=auth(True)
    @app.exception_handler(RequestValidationError)
    def invalid(req,exc): return Response(canonical({"detail":"request validation failed"}),422,media_type="application/json")
    @app.exception_handler(Conflict)
    def conflict(req,exc): return Response(canonical({"detail":str(exc)}),409,media_type="application/json")
    @app.exception_handler(Missing)
    def missing(req,exc): return Response(canonical({"detail":str(exc)}),404,media_type="application/json")
    @app.exception_handler(ValueError)
    def bad(req,exc): return Response(canonical({"detail":"invalid data or export configuration"}),422,media_type="application/json")
    @app.get("/health")
    def health():
        with db.connection() as c: db.q(c,"SELECT 1").fetchone()
        return {"status":"ok"}
    @app.post("/api/ingest",dependencies=[Depends(write)])
    def ingest(batch:Batch):
        try: return db.ingest(batch)
        except ImportError: raise HTTPException(503,"selected engine is not installed")
    @app.get("/api/runs",dependencies=[Depends(read)])
    def runs(limit:int=Query(50,ge=1,le=200)): return db.runs(limit)
    @app.get("/api/versions",dependencies=[Depends(read)])
    def versions(limit:int=Query(50,ge=1,le=200)): return db.versions(limit)
    @app.get("/api/versions/{vid}",dependencies=[Depends(read)])
    def version(vid:str): return db.version(vid)
    @app.get("/api/lineage/{vid}",dependencies=[Depends(read)])
    def lineage(vid:str): return db.lineage(vid)
    @app.get("/api/analytics",dependencies=[Depends(read)])
    def analytics(): return db.analytics()
    @app.post("/api/export/{vid}",dependencies=[Depends(read)])
    def export(vid:str,config:Export):
        rows=db.export(vid,config)
        body="".join(canonical(x)+"\n" for x in rows)
        if len(body.encode())>20_000_000: raise HTTPException(413,"export exceeds 20 MB")
        return Response(body,media_type="application/x-ndjson",headers={"Content-Disposition":'attachment; filename="dataset.jsonl"'})
    static=Path(__file__).parent/"static"
    app.mount("/static",StaticFiles(directory=static),name="static")
    @app.get("/",include_in_schema=False)
    def dashboard(): return FileResponse(static/"index.html")
    return app

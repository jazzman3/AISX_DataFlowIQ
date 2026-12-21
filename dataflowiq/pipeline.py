import hashlib,json,math
from .models import Batch,Export

def canonical(obj):
    return json.dumps(obj,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False)
def digest(obj):
    return hashlib.sha256(canonical(obj).encode()).hexdigest()
def transform(batch: Batch):
    c=batch.contract
    valid=[]; rejected=[]; seen=set()
    for i,row in enumerate(batch.records):
        clean={}; errors=[]
        for k,col in c.columns.items():
            v=row.get(k)
            if v is None:
                if col.required: errors.append(k+":required")
                clean[k]=None; continue
            if col.kind=="string":
                ok=isinstance(v,str) and bool(v.strip()); v=v.strip() if ok else v
            elif col.kind=="boolean": ok=type(v) is bool
            elif col.kind=="integer": ok=type(v) is int and abs(v)<=2**53-1
            else: ok=type(v) in (int,float) and abs(v)<=1e100 and math.isfinite(v)
            if not ok: errors.append(k+":type"); continue
            if col.minimum is not None and v<col.minimum: errors.append(k+":minimum")
            if col.maximum is not None and v>col.maximum: errors.append(k+":maximum")
            clean[k]=v
        pk=clean.get(c.primary_key)
        if not errors:
            if pk in seen: errors.append(c.primary_key+":duplicate")
            else: seen.add(pk)
        if errors: rejected.append({"row":i,"errors":errors}); continue
        row={k:clean[k] for k in c.output_fields}
        for f in c.features:
            vals=[row[k] for k in f.fields]
            if any(x is None for x in vals): v=None
            elif f.op=="ratio": v=vals[0]/vals[1] if vals[1]!=0 else None
            elif f.op=="sum": v=vals[0]+vals[1]
            else: v=len(vals[0])
            row[f.name]=v if type(v) is not float or math.isfinite(v) else None
        valid.append(row)
    if batch.engine=="polars" and valid:
        import polars as pl
        # Vectorized stable ordering by primary key; Python validation avoids unsafe coercion.
        order=pl.DataFrame({"key":[r[c.primary_key] for r in valid],"index":list(range(len(valid)))}).sort("key",maintain_order=True)["index"].to_list()
        valid=[valid[i] for i in order]
    else: valid.sort(key=lambda r:r[c.primary_key])
    return valid,rejected

def export_rows(rows,version,config: Export,pk):
    result=[]
    for row in rows:
        if config.kind=="rag":
            if any(k not in row or not isinstance(row[k],str) for k in config.text_fields): raise ValueError("RAG export requires published string fields in every record")
            text="\n".join(row[k] for k in config.text_fields)
            start=0; i=0
            while start<len(text):
                chunk=text[start:start+config.chunk_size]
                result.append({"id":digest([version,row[pk],config.model_dump(mode="json"),i]),"text":chunk,"metadata":{"version":version,"record_id":row[pk],"chunk":i}})
                if start+config.chunk_size>=len(text): break
                start+=config.chunk_size-config.overlap; i+=1
                if len(result)>50000: raise ValueError("export exceeds 50000 records")
        else:
            fields=[row.get(config.prompt_field),row.get(config.response_field)]
            if any(not isinstance(x,str) or not x.strip() for x in fields): raise ValueError("SFT export requires nonempty published string fields")
            result.append({"messages":[{"role":"user","content":fields[0]},{"role":"assistant","content":fields[1]}]})
    return result

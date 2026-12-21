from typing import Literal, Any
from pydantic import BaseModel, ConfigDict, Field, model_validator

Name = str
class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid",allow_inf_nan=False)
class Column(Strict):
    kind: Literal["string","number","integer","boolean"]
    required: bool = True
    minimum: float | None = None
    maximum: float | None = None
    @model_validator(mode="after")
    def bounds(self):
        if self.minimum is not None or self.maximum is not None:
            if self.kind not in ("integer","number"): raise ValueError("bounds require numeric column")
            if self.minimum is not None and self.maximum is not None and self.minimum > self.maximum: raise ValueError("invalid bounds")
        return self
class Feature(Strict):
    name: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
    op: Literal["ratio","sum","length"]
    fields: list[str] = Field(min_length=1,max_length=2)
class Contract(Strict):
    columns: dict[str,Column] = Field(min_length=1,max_length=100)
    primary_key: str
    output_fields: list[str] = Field(min_length=1,max_length=100)
    quality_threshold: float = Field(default=1,ge=0,le=1)
    features: list[Feature] = Field(default_factory=list,max_length=20)
    @model_validator(mode="after")
    def schema(self):
        if self.primary_key not in self.columns or not self.columns[self.primary_key].required or self.columns[self.primary_key].kind not in ("integer","string"): raise ValueError("required string/integer primary key expected")
        if len(set(self.output_fields)) != len(self.output_fields) or not set(self.output_fields)<=self.columns.keys() or self.primary_key not in self.output_fields: raise ValueError("invalid output fields")
        names=set(self.columns)
        for f in self.features:
            if f.name in names or not set(f.fields)<=set(self.output_fields): raise ValueError("invalid feature references")
            if f.op=="length":
                if len(f.fields)!=1 or self.columns[f.fields[0]].kind!="string": raise ValueError("length needs string")
            elif len(f.fields)!=2 or any(self.columns[x].kind not in ("number","integer") for x in f.fields): raise ValueError("numeric feature needs two numeric fields")
            names.add(f.name)
        return self
class Batch(Strict):
    dataset: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$")
    request_id: str = Field(min_length=1,max_length=200)
    source: str = Field(min_length=1,max_length=200)
    mode: Literal["batch","stream"] = "batch"
    engine: Literal["python","polars"] = "python"
    contract: Contract
    records: list[dict[str,Any]] = Field(min_length=1,max_length=5000)
    upstream_version: str | None = Field(default=None,pattern=r"^[a-f0-9]{64}$")
class Export(Strict):
    kind: Literal["rag","sft"]
    text_fields: list[str] = Field(default_factory=list,max_length=10)
    prompt_field: str | None = None
    response_field: str | None = None
    chunk_size: int = Field(default=700,ge=100,le=4000)
    overlap: int = Field(default=80,ge=0,le=500)
    @model_validator(mode="after")
    def check(self):
        if self.overlap>=self.chunk_size: raise ValueError("overlap must be smaller than chunk")
        if self.kind=="rag" and not self.text_fields: raise ValueError("text fields required")
        if self.kind=="sft" and (not self.prompt_field or not self.response_field): raise ValueError("prompt and response fields required")
        return self

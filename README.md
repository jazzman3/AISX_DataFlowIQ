# AISX DataFlowIQ
Enterprise AI data engineering reference platform | v1.0.0 | AISX LLC

DataFlowIQ ingests bounded CSV/JSON/JSONL batches and streaming JSON events, validates a declarative contract, produces deterministic features, and records quality outcomes and immutable datasets for downstream AI. FastAPI, dashboard, CLI and optional enterprise integrations included.

## Quickstart
Python 3.11–3.13. Extract and open this directory in VS Code.

    python -m venv .venv
    source .venv/bin/activate
    python -m pip install -e '.[dev]'
    python -m pytest -q
    export DATAFLOW_WRITE_KEY=$(python -c 'import secrets; print(secrets.token_hex(32))')
    export DATAFLOW_READ_KEY=$(python -c 'import secrets; print(secrets.token_hex(32))')
    dataflowiq serve

Windows: activate with .\.venv\Scripts\Activate.ps1; set environment with $env:NAME = VALUE. Open http://127.0.0.1:8000; enter the key privately. Reader for monitoring, writer for ingestion. Keys distinct and at least 24 characters. In another terminal securely set same keys:

    dataflowiq ingest examples/documents.json --contract examples/contract.json --dataset documents
    python examples/live_demo.py

The synthetic sample has three rows: two pass, one rejected for negative views. Threshold 0.66 publishes two accepted rows. Email is excluded, not automatically anonymized. Threshold 1.0 blocks if any row fails; use new request ID. API docs: /docs. Default SQLite state/dataflow.db; DATAFLOW_DB may be PostgreSQL URL (enterprise extras).

## API and data guarantees
All data endpoints require Bearer auth. POST /api/ingest requires writer. GET /api/runs, /api/versions, /api/versions/{id}, /api/lineage/{id}, /api/analytics and POST /api/export/{id} accept read/write keys. /health and static UI public. Export NDJSON. Example request: {"kind":"rag","text_fields":["content"],"chunk_size":700,"overlap":80}; SFT: {"kind":"sft","prompt_field":"question","response_field":"answer"}.
Contract defines types, required flags, numeric bounds, required string/integer PK, output allowlist, quality threshold and features (ratio, sum, length). First valid duplicate PK wins within a batch. Optional null passes; zero denominator yields null. Valid rows sorted by PK. Invalid row indices and reasons recorded, not raw rejected payloads. Keep approved source for repair; no raw DLQ. All-invalid or below-threshold batch blocked, no version. Version SHA-256 covers dataset, parent, contract and canonical output; identical output reuses version. Same request ID with same body returns same run; changed body gives 409. Parent must exist; lineage is declared, not automatically proven. API write-once, DB admins can modify. No deletion API. Limits 5,000 rows, 2 MB canonical JSON, 2.5 MB raw body; export 20 MB or 50k chunks. Source and contract trusted operator inputs. Single trust domain, not multi-tenant RBAC.

## Enterprise deployment profiles
- PostgreSQL: compose.yaml builds API and DB. Set POSTGRES_PASSWORD (URL-safe random value), DATAFLOW_DB=postgresql://dataflow:PASSWORD@db:5432/dataflow and distinct keys in protected .env. docker compose up --build -d; docker compose logs api. Never commit .env.
- Polars: pip install -e '.[enterprise]' and use --engine polars. Vectorized ordering only; Python validation/features.
- Kafka: provision broker/topic; set KAFKA_BOOTSTRAP, KAFKA_GROUP, KAFKA_SECURITY_JSON (TLS/SASL), DATAFLOW_API, DATAFLOW_WRITE_KEY. Run python integrations/kafka_worker.py --topic documents --namespace cluster-a-docs-v1 --dataset documents --contract examples/contract.json. One JSON object/message; offset-derived request key. Commit after durable published/blocked response. Malformed JSON, API failure or contract conflict stops without commit; controlled recovery. No event-time windows or raw DLQ. Analytics processing time UTC, 24 most recent active hours.
- Spark: use approved Spark/Java installation; convert source array to JSONL. spark-submit integrations/spark/prepare.py --input source.jsonl --output staged --contract examples/contract.json --partitions 4. Distributed trim/project/repartition writes JSONL part files. Copy each to *.jsonl, ingest per part. Immutable stage paths; schema inference can coerce data. Bounded shard checks only, not global semantics. Validate global uniqueness upstream.
- Airflow 3: install using official constraints in dedicated Airflow environment; install package on worker, copy integrations/airflow/dataflow_dag.py to DAG folder; set DATAFLOW_INPUT_FILE, DATAFLOW_CONTRACT_FILE, DATAFLOW_DATASET, API URL and write key on worker. Trigger manually; quality gate follows. Same input derives same request ID. No raw payload XCom.
- dbt: install dbt-postgres separately; configure DBT_HOST/USER/PASSWORD/DATABASE for reachable managed PostgreSQL (not exposed by compose). Grant read on public.runs/versions and create/write access only to analytics schema. From integrations/dbt run dbt debug --profiles-dir . then dbt build --profiles-dir .; views quality_daily and dataset_catalog.
- Great Expectations: install '.[quality]' and save version records to JSON array; python integrations/gx_validate.py published.json --primary-key id. Independent non-null/unique check; not automatically part of API gate. Retain validation evidence before consumer promotion.

## Verification and production gates
See docs/VERIFICATION.md, docs/test_results.txt and examples/live_demo_results.json. 26 tests passed, one optional Polars test skipped. SQLite persistence, API auth/body limits, exports, replay, lineage, quality rejection and mocked Kafka commit ordering verified. Docker, PostgreSQL, live Kafka, Spark, Airflow, Polars, dbt and GX not executed. No benchmark or security certification. Before external production: managed TLS, identity and per-dataset policies, signed server-governed contracts, secret manager, resource/time limits/monitoring, immutable object storage manifests and global checks, managed HA DB, backup/restore, load/chaos tests, integration smoke tests, privacy/licensing review. No automatic PII detection, DLP, encryption at rest, OAuth, tenant isolation or retention. Dependency ranges not locked SBOM; resolve, scan, pin and attest in target environment.

## GitHub
Create repo, review source/secrets, commit and push. CI runs test suite and compile checks. No GitHub publication performed.

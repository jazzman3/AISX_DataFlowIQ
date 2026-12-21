"""At-least-once delivery, idempotent database publication. One JSON object per message."""
import argparse, json, os
from pathlib import Path
from dataflowiq.cli import api_ingest
from dataflowiq.pipeline import digest
def payload_for(message,namespace,dataset,contract):
    row=json.loads(message.value())
    if not isinstance(row,dict): raise ValueError("Kafka message must be a JSON object")
    identity=[namespace,message.topic(),message.partition(),message.offset()]
    return {"dataset":dataset,"request_id":"kafka:"+digest(identity),"source":f"{namespace}/{message.topic()}/{message.partition()}/{message.offset()}","mode":"stream","contract":contract,"records":[row]}
def process(message,consumer,namespace,dataset,contract,send=api_ingest):
    result=send(payload_for(message,namespace,dataset,contract))
    # Both published and blocked are durable terminal outcomes; never commit transport failures.
    if result["status"] not in ("published","blocked"): raise RuntimeError("unexpected run status")
    consumer.commit(message=message,asynchronous=False)
    return result
def main():
    from confluent_kafka import Consumer
    p=argparse.ArgumentParser(); p.add_argument("--contract",required=True);p.add_argument("--dataset",required=True);p.add_argument("--topic",required=True);p.add_argument("--namespace",required=True);args=p.parse_args()
    contract=json.loads(Path(args.contract).read_text())
    cfg={"bootstrap.servers":os.environ["KAFKA_BOOTSTRAP"],"group.id":os.environ.get("KAFKA_GROUP","dataflowiq"),"auto.offset.reset":"earliest","enable.auto.commit":False,"enable.auto.offset.store":False}
    cfg.update(json.loads(os.environ.get("KAFKA_SECURITY_JSON","{}")))
    cfg.update({"enable.auto.commit":False,"enable.auto.offset.store":False})
    c=Consumer(cfg); c.subscribe([args.topic])
    try:
        while True:
            m=c.poll(1)
            if m is None: continue
            if m.error(): raise RuntimeError("Kafka poll error")
            result=process(m,c,args.namespace,args.dataset,contract)
            print(json.dumps({"request_id":result["request_id"],"status":result["status"]}),flush=True)
    finally: c.close()
if __name__=="__main__": main()

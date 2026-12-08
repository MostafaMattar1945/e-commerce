"""
NiFi ETL Flow Builder & Exporter/Importer via NiFi 2.x REST API.

Purpose: Builds the 'Ecom-ETL' Process Group in Apache NiFi 2.12.0 using the REST API,
         enables controller services, wires processors, starts the flow, and exports
         nifi/flow-definition.json. Also supports --import on a fresh NiFi instance.
Inputs:  .env (NIFI_URL, NIFI_USER, NIFI_PASSWORD, KAFKA_BOOTSTRAP, TOPIC_*)
Outputs: Running 'Ecom-ETL' flow in NiFi and exported nifi/flow-definition.json.
"""

import argparse
import json
import os
import sys
import time
import urllib3
from pathlib import Path

import requests
from dotenv import load_dotenv

# NiFi uses a self-signed TLS certificate on localhost:8443
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

SCHEMA_TEXT = json.dumps({
    "type": "record",
    "name": "EcommerceEvent",
    "fields": [
        {"name": "event_time", "type": ["null", "string"], "default": None},
        {"name": "event_type", "type": ["null", "string"], "default": None},
        {"name": "product_id", "type": ["null", "long", "string"], "default": None},
        {"name": "category_id", "type": ["null", "long", "string"], "default": None},
        {"name": "category_code", "type": ["null", "string"], "default": None},
        {"name": "brand", "type": ["null", "string"], "default": None},
        {"name": "price", "type": ["null", "double", "string"], "default": None},
        {"name": "user_id", "type": ["null", "long", "string"], "default": None},
        {"name": "user_session", "type": ["null", "string"], "default": None},
    ],
})


class NiFiClient:
    def __init__(self, base_url: str, username: str, password: str):
        self.api = base_url.rstrip("/") + "/nifi-api"
        self.session = requests.Session()
        self.session.verify = False
        self._authenticate(username, password)

    def _authenticate(self, username: str, password: str) -> None:
        last_err = None
        for _ in range(12):
            try:
                resp = self.session.post(
                    f"{self.api}/access/token",
                    data={"username": username, "password": password},
                    timeout=15,
                )
                if resp.status_code in (200, 201):
                    token = resp.text.strip()
                    self.session.headers.update({"Authorization": f"Bearer {token}"})
                    return
                raise RuntimeError(
                    f"NiFi login failed ({resp.status_code}): {resp.text}. "
                    "Check NIFI_USER/NIFI_PASSWORD in .env."
                )
            except requests.exceptions.RequestException as exc:
                last_err = exc
                time.sleep(5)
        raise RuntimeError(f"Could not connect to NiFi at {self.api}: {last_err}")

    def get(self, path: str) -> dict:
        r = self.session.get(f"{self.api}{path}", timeout=20)
        r.raise_for_status()
        return r.json()

    def post(self, path: str, payload: dict) -> dict:
        r = self.session.post(f"{self.api}{path}", json=payload, timeout=20)
        if r.status_code >= 400:
            raise RuntimeError(f"POST {path} failed ({r.status_code}): {r.text}")
        return r.json()

    def put(self, path: str, payload: dict) -> dict:
        r = self.session.put(f"{self.api}{path}", json=payload, timeout=20)
        if r.status_code >= 400:
            raise RuntimeError(f"PUT {path} failed ({r.status_code}): {r.text}")
        return r.json()

    def create_pg(self, parent_id: str, name: str) -> str:
        res = self.post(
            f"/process-groups/{parent_id}/process-groups",
            {
                "revision": {"version": 0},
                "component": {"name": name, "position": {"x": 200.0, "y": 100.0}},
            },
        )
        return res["id"]

    def create_controller_service(self, pg_id: str, svc_type: str, name: str, props: dict) -> str:
        res = self.post(
            f"/process-groups/{pg_id}/controller-services",
            {
                "revision": {"version": 0},
                "component": {
                    "type": svc_type,
                    "name": name,
                    "properties": props,
                },
            },
        )
        return res["id"]

    def enable_controller_service(self, svc_id: str) -> None:
        svc = self.get(f"/controller-services/{svc_id}")
        self.put(
            f"/controller-services/{svc_id}/run-status",
            {"revision": svc["revision"], "state": "ENABLED"},
        )
        for _ in range(30):
            cur = self.get(f"/controller-services/{svc_id}")
            if cur["component"]["state"] == "ENABLED":
                return
            time.sleep(0.5)
        errs = cur["component"].get("validationErrors", [])
        raise RuntimeError(f"Controller service {svc_id} ({cur['component']['name']}) did not reach ENABLED state. Errors: {errs}")

    def create_processor(
        self,
        pg_id: str,
        proc_type: str,
        name: str,
        pos: tuple,
        props: dict,
        auto_terminated: list = None,
        concurrent_tasks: int = 1,
    ) -> str:
        config = {
            "properties": props,
            "concurrentlySchedulableTaskCount": concurrent_tasks,
        }
        if auto_terminated:
            config["autoTerminatedRelationships"] = auto_terminated
        res = self.post(
            f"/process-groups/{pg_id}/processors",
            {
                "revision": {"version": 0},
                "component": {
                    "type": proc_type,
                    "name": name,
                    "position": {"x": float(pos[0]), "y": float(pos[1])},
                    "config": config,
                },
            },
        )
        return res["id"]

    def connect(self, pg_id: str, src_id: str, dst_id: str, relationships: list) -> None:
        self.post(
            f"/process-groups/{pg_id}/connections",
            {
                "revision": {"version": 0},
                "component": {
                    "source": {"id": src_id, "groupId": pg_id, "type": "PROCESSOR"},
                    "destination": {"id": dst_id, "groupId": pg_id, "type": "PROCESSOR"},
                    "selectedRelationships": relationships,
                },
            },
        )

    def start_pg(self, pg_id: str) -> None:
        self.put(f"/flow/process-groups/{pg_id}", {"id": pg_id, "state": "RUNNING"})

    def export_pg(self, pg_id: str, out_path: Path) -> None:
        r = self.session.get(f"{self.api}/process-groups/{pg_id}/download", timeout=30)
        r.raise_for_status()
        out_path.write_bytes(r.content)
        print(f"[nifi] Exported flow definition to {out_path}")

    def import_pg(self, parent_id: str, flow_path: Path) -> str:
        with open(flow_path, "rb") as f:
            r = self.session.post(
                f"{self.api}/process-groups/{parent_id}/process-groups/upload",
                files={"file": (flow_path.name, f, "application/json")},
                data={"groupName": "Ecom-ETL", "positionX": "200.0", "positionY": "100.0"},
                timeout=30,
            )
        if r.status_code >= 400:
            raise RuntimeError(f"Import failed ({r.status_code}): {r.text}")
        pg_id = r.json()["id"]
        print(f"[nifi] Imported Ecom-ETL (id={pg_id})")
        return pg_id


def build_flow(client: NiFiClient, bootstrap: str, topic_raw: str, topic_clean: str, topic_rejected: str, force: bool = False) -> str:
    root_id = client.get("/flow/process-groups/root")["processGroupFlow"]["id"]

    # Check if Ecom-ETL already exists
    root_flow = client.get(f"/flow/process-groups/{root_id}")["processGroupFlow"]["flow"]
    for pg in root_flow.get("processGroups", []):
        if pg["component"]["name"] == "Ecom-ETL":
            if not force:
                print(f"[nifi] Ecom-ETL already exists (id={pg['id']}).")
                return pg["id"]
            client.put(f"/flow/process-groups/{pg['id']}", {"id": pg["id"], "state": "STOPPED"})
            svcs = client.get(f"/flow/process-groups/{pg['id']}/controller-services").get("controllerServices", [])
            for s in svcs:
                if s["component"]["state"] != "DISABLED":
                    client.put(f"/controller-services/{s['id']}/run-status", {"revision": s["revision"], "state": "DISABLED"})
            time.sleep(2)
            cur_pg = client.get(f"/process-groups/{pg['id']}")
            r = client.session.delete(f"{client.api}/process-groups/{pg['id']}?version={cur_pg['revision']['version']}", timeout=20)
            r.raise_for_status()
            print(f"[nifi] Deleted existing Ecom-ETL (id={pg['id']})")

    pg_id = client.create_pg(root_id, "Ecom-ETL")
    print(f"[nifi] Created Process Group Ecom-ETL (id={pg_id})")

    # 1. Controller Services
    kafka_svc = client.create_controller_service(
        pg_id,
        "org.apache.nifi.kafka.service.Kafka3ConnectionService",
        "Kafka3ConnectionService",
        {"bootstrap.servers": bootstrap, "security.protocol": "PLAINTEXT"},
    )
    json_reader = client.create_controller_service(
        pg_id,
        "org.apache.nifi.json.JsonTreeReader",
        "JsonTreeReader",
        {},
    )
    json_writer = client.create_controller_service(
        pg_id,
        "org.apache.nifi.json.JsonRecordSetWriter",
        "JsonRecordSetWriter",
        {
            "Output Grouping": "output-oneline",
        },
    )

    for svc_id in (kafka_svc, json_reader, json_writer):
        client.enable_controller_service(svc_id)
    print("[nifi] Enabled controller services")

    # 2. Processors
    consume = client.create_processor(
        pg_id,
        "org.apache.nifi.kafka.processors.ConsumeKafka",
        "ConsumeKafka_Raw",
        (100, 100),
        {
            "Kafka Connection Service": kafka_svc,
            "Topics": topic_raw,
            "Group ID": "nifi-etl",
            "auto.offset.reset": "earliest",
            "Processing Strategy": "FLOW_FILE",
        },
        concurrent_tasks=3,
    )

    eval_json = client.create_processor(
        pg_id,
        "org.apache.nifi.processors.standard.EvaluateJsonPath",
        "EvaluateJsonPath_Fields",
        (100, 300),
        {
            "Destination": "flowfile-attribute",
            "ev_type": "$.event_type",
            "ev_price": "$.price",
            "ev_user": "$.user_id",
            "ev_product": "$.product_id",
            "ev_session": "$.user_session",
            "ev_time": "$.event_time",
        },
    )

    # Check emptiness BEFORE numeric conversion to avoid EL errors
    reject_expr = (
        "${ev_user:isEmpty():or(${ev_product:isEmpty()}):or(${ev_session:isEmpty()}):ifElse('missing_ids',"
        "${ev_type:in('view','cart','remove_from_cart','purchase'):not():ifElse('bad_event_type',"
        "${ev_price:isEmpty():or(${ev_price:toDecimal():le(0)}):ifElse('bad_price',"
        "${ev_time:isEmpty():ifElse('bad_time','')})})})}"
    )

    update_attr = client.create_processor(
        pg_id,
        "org.apache.nifi.processors.attributes.UpdateAttribute",
        "UpdateAttribute_Validate",
        (100, 500),
        {"reject_reason": reject_expr},
    )

    route = client.create_processor(
        pg_id,
        "org.apache.nifi.processors.standard.RouteOnAttribute",
        "RouteOnAttribute_ValidOrInvalid",
        (100, 700),
        {
            "Routing Strategy": "Route to Property name",
            "invalid": "${reject_reason:isEmpty():not()}",
        },
    )

    # Valid path: UpdateRecord -> PublishKafka (clean-events)
    update_clean = client.create_processor(
        pg_id,
        "org.apache.nifi.processors.standard.UpdateRecord",
        "UpdateRecord_Clean",
        (-150, 900),
        {
            "record-reader": json_reader,
            "record-writer": json_writer,
            "replacement-value-strategy": "literal-value",
            "/brand": "${field.value:isEmpty():ifElse('unknown', ${field.value})}",
            "/category_code": "${field.value:isEmpty():ifElse('unknown', ${field.value})}",
            "/processed_at": "${now():format(\"yyyy-MM-dd'T'HH:mm:ss'Z'\", 'UTC')}",
        },
        auto_terminated=["failure"],
    )

    pub_clean = client.create_processor(
        pg_id,
        "org.apache.nifi.kafka.processors.PublishKafka",
        "PublishKafka_Clean",
        (-150, 1100),
        {
            "Kafka Connection Service": kafka_svc,
            "Topic Name": topic_clean,
            "Publish Strategy": "USE_VALUE",
            "Kafka Key": "${ev_session}",
        },
        auto_terminated=["success", "failure"],
    )

    # Invalid path: UpdateRecord -> PublishKafka (rejected-events)
    update_rejected = client.create_processor(
        pg_id,
        "org.apache.nifi.processors.standard.UpdateRecord",
        "UpdateRecord_Rejected",
        (350, 900),
        {
            "record-reader": json_reader,
            "record-writer": json_writer,
            "replacement-value-strategy": "literal-value",
            "/reject_reason": "${reject_reason}",
        },
        auto_terminated=["failure"],
    )

    pub_rejected = client.create_processor(
        pg_id,
        "org.apache.nifi.kafka.processors.PublishKafka",
        "PublishKafka_Rejected",
        (350, 1100),
        {
            "Kafka Connection Service": kafka_svc,
            "Topic Name": topic_rejected,
            "Publish Strategy": "USE_VALUE",
            "Kafka Key": "${ev_session}",
        },
        auto_terminated=["success", "failure"],
    )

    # 3. Connections
    client.connect(pg_id, consume, eval_json, ["success"])
    client.connect(pg_id, eval_json, update_attr, ["matched"])
    client.connect(pg_id, eval_json, pub_rejected, ["failure", "unmatched"])
    client.connect(pg_id, update_attr, route, ["success"])
    client.connect(pg_id, route, update_clean, ["unmatched"])
    client.connect(pg_id, route, update_rejected, ["invalid"])
    client.connect(pg_id, update_clean, pub_clean, ["success"])
    client.connect(pg_id, update_rejected, pub_rejected, ["success"])

    client.start_pg(pg_id)
    print("[nifi] Started Ecom-ETL process group")
    return pg_id


def main() -> int:
    load_dotenv()
    parser = argparse.ArgumentParser(description="Build or import NiFi Ecom-ETL flow.")
    parser.add_argument("--import", dest="do_import", action="store_true", help="Import nifi/flow-definition.json")
    parser.add_argument("--force", action="store_true", help="Delete and rebuild Ecom-ETL if it already exists")
    args = parser.parse_args()

    nifi_url = os.getenv("NIFI_URL", "https://localhost:8443")
    nifi_user = os.getenv("NIFI_USER", "admin")
    nifi_pass = os.getenv("NIFI_PASSWORD", "ChangeMe-12chars-min")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    topic_raw = os.getenv("TOPIC_RAW", "raw-events")
    topic_clean = os.getenv("TOPIC_CLEAN", "clean-events")
    topic_rejected = os.getenv("TOPIC_REJECTED", "rejected-events")

    flow_file = Path(__file__).resolve().parent / "flow-definition.json"
    client = NiFiClient(nifi_url, nifi_user, nifi_pass)

    if args.do_import:
        root_id = client.get("/flow/process-groups/root")["processGroupFlow"]["id"]
        pg_id = client.import_pg(root_id, flow_file)
        client.start_pg(pg_id)
    else:
        pg_id = build_flow(client, bootstrap, topic_raw, topic_clean, topic_rejected, force=args.force)
        client.export_pg(pg_id, flow_file)

    return 0


if __name__ == "__main__":
    sys.exit(main())

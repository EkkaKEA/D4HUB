"""D4 Hub: aggregate heterogeneous OPC UA servers into one unified model.

For every configured OPC UA endpoint the hub polls a list of nodes, normalizes
them to a single tag namespace, then publishes each sample to MQTT and writes
it to PostgreSQL (read by Grafana).
"""

import asyncio
import json
import os
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
import psycopg2
import yaml
from asyncua import Client

CONFIG_PATH = os.environ.get("HUB_CONFIG", "/app/config.yaml")

INSERT_SQL = (
    "INSERT INTO measurements (ts, tag, source, value_double, value_bool, quality) "
    "VALUES (%s, %s, %s, %s, %s, %s)"
)


def load_config(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


async def find_child(parent, name: str):
    for child in await parent.get_children():
        bn = await child.read_browse_name()
        if bn.Name == name:
            return child
    return None


async def resolve(objects, path: list):
    node = objects
    for part in path:
        node = await find_child(node, part)
        if node is None:
            return None
    return node


def connect_db(cfg: dict, attempts: int = 0):
    attempt = 0
    while True:
        attempt += 1
        try:
            conn = psycopg2.connect(
                host=cfg["host"],
                port=cfg["port"],
                dbname=cfg["name"],
                user=cfg["user"],
                password=cfg["password"],
                connect_timeout=5,
            )
            conn.autocommit = True
            print("[hub] connected to Postgres", flush=True)
            return conn
        except Exception as exc:  # noqa: BLE001
            print(f"[hub] db not ready (attempt {attempt}): {exc}", flush=True)
            if attempts and attempt >= attempts:
                raise
            time.sleep(2)


def connect_mqtt(cfg: dict, attempts: int = 0):
    attempt = 0
    while True:
        attempt += 1
        try:
            client = mqtt.Client()
            client.connect(cfg["host"], cfg["port"], keepalive=30)
            client.loop_start()
            print("[hub] connected to MQTT", flush=True)
            return client
        except Exception as exc:  # noqa: BLE001
            print(f"[hub] mqtt not ready (attempt {attempt}): {exc}", flush=True)
            if attempts and attempt >= attempts:
                raise
            time.sleep(2)


class ServerConn:
    """One OPC UA endpoint and the tags the hub reads from it."""

    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.client = None
        self.tags = []  # list of (unified, node)

    async def connect(self) -> bool:
        if self.client is not None:
            return True
        try:
            client = Client(self.cfg["endpoint"])
            await client.connect()
            objects = client.nodes.objects
            tags = []
            for tag in self.cfg["tags"]:
                node = await resolve(objects, tag["path"])
                if node is None:
                    print(
                        f"[hub] {self.cfg['id']}: path not found {tag['path']}",
                        flush=True,
                    )
                    continue
                tags.append((tag["unified"], node))
            self.client = client
            self.tags = tags
            print(
                f"[hub] {self.cfg['id']} connected ({len(tags)} tags)",
                flush=True,
            )
            return True
        except Exception as exc:  # noqa: BLE001
            print(f"[hub] {self.cfg['id']} connect failed: {exc}", flush=True)
            self.client = None
            return False

    async def drop(self) -> None:
        client, self.client = self.client, None
        self.tags = []
        if client is not None:
            try:
                await client.disconnect()
            except Exception:  # noqa: BLE001
                pass

    async def read(self) -> list:
        rows = []
        for unified, node in self.tags:
            try:
                dv = await node.read_data_value()
                value = dv.Value.Value
                ts = dv.SourceTimestamp
                if ts is None:
                    ts = datetime.now(timezone.utc)
                elif ts.tzinfo is None:
                    ts = ts.replace(tzinfo=timezone.utc)
                quality = "Good" if dv.StatusCode.is_good() else "Bad"
                rows.append((ts, unified, self.cfg["id"], value, quality))
            except Exception as exc:  # noqa: BLE001
                print(
                    f"[hub] {self.cfg['id']} read error {unified}: {exc}",
                    flush=True,
                )
                await self.drop()
                break
        return rows


def store(conn, rows: list, mq, base_topic: str) -> None:
    cursor = conn.cursor()
    for ts, tag, source, value, quality in rows:
        is_bool = isinstance(value, bool)
        value_double = None if is_bool else float(value)
        value_bool = value if is_bool else None
        cursor.execute(
            INSERT_SQL, (ts, tag, source, value_double, value_bool, quality)
        )
        payload = {
            "tag": tag,
            "source": source,
            "value": value,
            "quality": quality,
            "ts": ts.isoformat(),
        }
        mq.publish(f"{base_topic}/{tag}", json.dumps(payload), qos=0)
    cursor.close()


async def main() -> None:
    cfg = load_config(CONFIG_PATH)
    db = connect_db(cfg["db"])
    mq = connect_mqtt(cfg["mqtt"])
    base_topic = cfg["mqtt"].get("base_topic", "plant")
    interval = float(cfg.get("poll_interval", 2.0))

    conns = [ServerConn(server) for server in cfg["servers"]]
    print(f"[hub] polling {len(conns)} servers every {interval}s", flush=True)

    while True:
        for conn in conns:
            await conn.connect()

        batch = []
        for conn in conns:
            if conn.client is not None:
                batch.extend(await conn.read())

        if batch:
            try:
                store(db, batch, mq, base_topic)
            except Exception as exc:  # noqa: BLE001
                print(f"[hub] store failed, reconnecting db: {exc}", flush=True)
                db = connect_db(cfg["db"], attempts=5)
                try:
                    store(db, batch, mq, base_topic)
                except Exception as exc2:  # noqa: BLE001
                    print(f"[hub] store retry failed: {exc2}", flush=True)

        await asyncio.sleep(interval)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass

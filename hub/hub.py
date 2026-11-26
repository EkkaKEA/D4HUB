"""D4 Hub: aggregate heterogeneous OPC UA servers into one unified model.

For every configured OPC UA endpoint the hub reads a list of nodes, normalizes
them to a single tag namespace, then publishes each sample to MQTT and writes
it to PostgreSQL (read by Grafana).

Fault handling:
- servers are polled concurrently, so a dead/unreachable PLC never delays the
  other sources;
- reconnection to a downed server uses exponential backoff;
- while a server is unreachable the hub writes `Bad` quality samples (NULL
  value) for its tags, so downstream sees the signal is stale, not "stuck Good".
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

CONNECT_TIMEOUT = 3.0
RECONNECT_BASE = 2.0
RECONNECT_MAX = 15.0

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


def connect_mqtt(cfg: dict):
    # connect_async + loop_start gives automatic reconnect: if the broker (or
    # the whole mqtt container) restarts, paho re-establishes the session.
    client = mqtt.Client()
    client.reconnect_delay_set(min_delay=1, max_delay=10)
    client.connect_async(cfg["host"], cfg["port"], keepalive=30)
    client.loop_start()
    print("[hub] mqtt client started (auto-reconnect)", flush=True)
    return client


class ServerConn:
    """One OPC UA endpoint and the tags the hub reads from it."""

    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.client = None
        self.tags = []  # list of (unified, node)
        self._delay = RECONNECT_BASE
        self._next_retry = 0.0

    def bad_rows(self) -> list:
        """Samples marking every configured tag as Bad (unreachable source)."""
        ts = datetime.now(timezone.utc)
        return [(ts, tag["unified"], self.cfg["id"], None, "Bad") for tag in self.cfg["tags"]]

    async def _try_connect(self) -> bool:
        try:
            client = Client(self.cfg["endpoint"])
            await asyncio.wait_for(client.connect(), timeout=CONNECT_TIMEOUT)
            objects = client.nodes.objects
            tags = []
            for tag in self.cfg["tags"]:
                node = await asyncio.wait_for(
                    resolve(objects, tag["path"]), timeout=CONNECT_TIMEOUT
                )
                if node is None:
                    print(
                        f"[hub] {self.cfg['id']}: path not found {tag['path']}",
                        flush=True,
                    )
                    continue
                tags.append((tag["unified"], node))
            self.client = client
            self.tags = tags
            self._delay = RECONNECT_BASE
            self._next_retry = 0.0
            print(f"[hub] {self.cfg['id']} connected ({len(tags)} tags)", flush=True)
            return True
        except Exception as exc:  # noqa: BLE001
            self._delay = min(self._delay * 2, RECONNECT_MAX)
            self._next_retry = time.monotonic() + self._delay
            print(
                f"[hub] {self.cfg['id']} connect failed: {exc} "
                f"(retry in {self._delay:.0f}s, emitting Bad)",
                flush=True,
            )
            self.client = None
            self.tags = []
            return False

    async def maintain(self) -> None:
        """Background reconnect loop: never blocks the read loop."""
        while True:
            if self.client is None:
                if not await self._try_connect():
                    await asyncio.sleep(self._delay)
                    continue
            await asyncio.sleep(1.0)

    async def poll_once(self) -> list:
        # Only reads; reconnection is handled by maintain() in the background,
        # so a downed server never slows down the other sources.
        if self.client is None:
            return self.bad_rows()
        rows = await self.read()
        if self.client is None:  # read failed and dropped the connection
            return rows + self.bad_rows()
        return rows

    async def drop(self) -> None:
        client, self.client = self.client, None
        self.tags = []
        if client is not None:
            try:
                await asyncio.wait_for(client.disconnect(), timeout=CONNECT_TIMEOUT)
            except Exception:  # noqa: BLE001
                pass

    async def read(self) -> list:
        rows = []
        for unified, node in self.tags:
            try:
                dv = await asyncio.wait_for(
                    node.read_data_value(), timeout=CONNECT_TIMEOUT
                )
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
        if value is None:
            value_double = None
            value_bool = None
        elif isinstance(value, bool):
            value_double = None
            value_bool = value
        else:
            value_double = float(value)
            value_bool = None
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

    # initial connection attempts, then hand reconnection to background tasks
    await asyncio.gather(*(c._try_connect() for c in conns), return_exceptions=True)
    for conn in conns:
        asyncio.create_task(conn.maintain())

    while True:
        results = await asyncio.gather(
            *(conn.poll_once() for conn in conns), return_exceptions=True
        )
        batch = []
        for result in results:
            if isinstance(result, Exception):
                print(f"[hub] poll exception: {result}", flush=True)
                continue
            batch.extend(result)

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

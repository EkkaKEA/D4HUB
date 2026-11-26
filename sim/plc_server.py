"""Simulated PLC exposing a small OPC UA address space.

Each container runs the same image but loads a different scenario file
(PLC_CONFIG). The goal of the demo is to show several *heterogeneous*
OPC UA servers (different node layouts and naming) feeding one hub.
"""

import asyncio
import math
import os
import random

import yaml
from asyncua import Server, ua

CONFIG_PATH = os.environ.get("PLC_CONFIG", "/app/configs/plc_a.yaml")

TYPE_MAP = {
    "float": (ua.VariantType.Float, 0.0),
    "int": (ua.VariantType.Int32, 0),
    "bool": (ua.VariantType.Boolean, False),
}


def load_config(path: str) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


async def get_or_add_folder(parent, nsidx: int, name: str):
    for child in await parent.get_children():
        bn = await child.read_browse_name()
        if bn.Name == name:
            return child
    return await parent.add_object(nsidx, name)


async def build_nodes(objects, nsidx: int, cfg: dict) -> list:
    variables = []
    for item in cfg["nodes"]:
        path = item["path"]
        dtype = item.get("type", "float")
        parent = objects
        for part in path[:-1]:
            parent = await get_or_add_folder(parent, nsidx, part)

        name = path[-1]
        _, initial = TYPE_MAP[dtype]

        sim_cfg = item.get("sim", {"kind": "constant", "value": initial})
        state_value = sim_cfg.get("base", initial) if sim_cfg.get("kind") == "walk" else initial

        node = None
        for child in await parent.get_children():
            bn = await child.read_browse_name()
            if bn.Name == name:
                node = child
                break
        if node is None:
            node = await parent.add_variable(nsidx, name, state_value)
            await node.set_writable()

        variables.append(
            {
                "node": node,
                "type": dtype,
                "value": state_value,
                "sim": sim_cfg,
            }
        )
    return variables


def compute(sim: dict, t: float, prev, dtype: str):
    kind = sim.get("kind", "constant")
    if kind == "sine":
        period = float(sim.get("period", 60))
        phase = float(sim.get("phase", 0))
        value = float(sim.get("base", 0)) + float(sim.get("amp", 0)) * math.sin(
            2 * math.pi * t / period + phase
        )
    elif kind == "walk":
        step = float(sim.get("step", 1.0))
        start = float(sim.get("base", 0))
        current = float(prev) if prev is not None else start
        value = current + random.uniform(-step, step)
        if "min" in sim:
            value = max(value, float(sim["min"]))
        if "max" in sim:
            value = min(value, float(sim["max"]))
    elif kind == "square":
        period = float(sim.get("period", 60))
        value = (t % period) < (period / 2.0)
    elif kind == "constant":
        value = sim.get("value", 0)
    else:
        value = prev if prev is not None else 0

    if dtype == "bool":
        return bool(value)
    if dtype == "int":
        return int(round(float(value)))
    return round(float(value), 3)


async def main() -> None:
    cfg = load_config(CONFIG_PATH)

    server = Server()
    await server.init()
    server.set_endpoint(cfg.get("endpoint", "opc.tcp://0.0.0.0:4840/"))
    server.set_server_name(cfg.get("name", "PLC"))

    nsidx = await server.register_namespace(cfg.get("namespace", "urn:demo:plc"))
    variables = await build_nodes(server.nodes.objects, nsidx, cfg)
    interval = float(cfg.get("update_interval", 1.0))

    async with server:
        print(f"[sim] {cfg.get('name')} serving {len(variables)} nodes", flush=True)
        loop = asyncio.get_event_loop()
        start = loop.time()
        while True:
            t = loop.time() - start
            for var in variables:
                new_value = compute(var["sim"], t, var["value"], var["type"])
                var["value"] = new_value
                try:
                    await var["node"].write_value(new_value)
                except Exception as exc:  # noqa: BLE001
                    print(f"[sim] write error: {exc}", flush=True)
            await asyncio.sleep(interval)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass

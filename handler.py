#!/usr/bin/env python3
import os
import json
import requests
import subprocess
import asyncio
from nats.aio.client import Client as NATS

NATS_URL = os.environ.get("NATS_URL", "nats://nats.openfaas.svc.cluster.local:4222")
PROXY_URL = "http://api-proxy.default.svc.cluster.local/joke"

def handle(event, context):
    msg = event.body.decode() if isinstance(event.body, bytes) else str(event.body)

    # Optional WASM execution
    wasm_path = "/home/app/function/processor.wasm"
    wasm_output = f"(WASM not executed - file not present)"

    if os.path.exists(wasm_path):
        try:
            p = subprocess.run(
                ["wasmedge", wasm_path],
                input=msg.encode(),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=4
            )
            if p.returncode == 0:
                wasm_output = p.stdout.decode().strip()
            else:
                wasm_output = f"(WASM error: {p.stderr.decode()})"
        except Exception as e:
            wasm_output = f"(Exception running WASM: {e})"

    # Call proxy
    try:
        proxy_resp = requests.get(PROXY_URL, timeout=5).text
    except Exception as e:
        proxy_resp = f"(proxy error: {e})"

    result = {
        "original": msg,
        "wasm_result": wasm_output,
        "api_result": proxy_resp
    }

    asyncio.get_event_loop().run_until_complete(
        publish_result(NATS_URL, "test.results", json.dumps(result))
    )

    print("Processed:", json.dumps(result))
    return json.dumps(result)

async def publish_result(url, subject, payload):
    nc = NATS()
    await nc.connect(servers=[url])
    await nc.publish(subject, payload.encode())
    await nc.drain()

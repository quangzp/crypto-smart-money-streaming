import base64
import json
import os
import time

import functions_framework
import google.auth
from google.auth.transport.requests import AuthorizedSession

API = "https://container.googleapis.com/v1"


def _session():
    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    return AuthorizedSession(creds)


def _call(s, path, body):
    for _ in range(30):
        r = s.post(f"{API}/{os.environ['CLUSTER']}/nodePools/{path}", json=body, timeout=30)
        if r.status_code == 400 and "in progress" in r.text.lower() or r.status_code == 409:
            time.sleep(10)
            continue
        r.raise_for_status()
        op = r.json()["name"]
        for _ in range(60):
            o = s.get(f"{API}/{os.environ['LOCATION']}/operations/{op}", timeout=30).json()
            if o.get("status") == "DONE":
                return
            time.sleep(5)
        return
    raise RuntimeError(f"{path}: cluster bận quá lâu")


@functions_framework.cloud_event
def handle(event):
    msg = json.loads(base64.b64decode(event.data["message"]["data"]))
    cost, budget = float(msg["costAmount"]), float(msg["budgetAmount"])
    print(json.dumps({"cost": cost, "budget": budget, "currency": msg.get("currencyCode")}))
    if cost < budget:
        return
    s = _session()
    _call(s, "data:setAutoscaling", {"autoscaling": {"enabled": False}})
    _call(s, "data:setSize", {"nodeCount": 0})
    if os.environ.get("SPOT_POOL") == "true":
        _call(s, "batch-spot:setAutoscaling", {"autoscaling": {"enabled": True, "minNodeCount": 0, "maxNodeCount": 0}})
    print(json.dumps({"paused": True}))

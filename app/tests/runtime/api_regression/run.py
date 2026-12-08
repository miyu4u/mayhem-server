"""HTTP contract checks. The Rust runtime test owns both listeners and both databases."""

import hashlib
import json
from pathlib import Path
import sys

from client import Client
from model_matrix import run as models
from scalar_matrix import run as scalars


def controls(dev, broker, token):
    status, mime, body = dev.request("GET", "/graphql")
    assert (status, mime) == (200, "text/html") and b"GraphQLPlayground" in body
    status, _, _ = dev.request("POST", "/graphql", b'{"query":')
    assert status == 400, status

    # Start on an empty development database. Its first numeric ID must match
    # the broker sentinel for the update/delete attempts to be meaningful.
    select = """query Empty { workspaces { id } }
                query Selected($id:ID!) { workspace(id:$id) { id } }"""
    assert dev.data(select, {"id": "1"}, "Selected") == {"workspace": None}
    assert dev.data(select, operation="Empty") == {"workspaces": []}
    writes = [
        ("mutation { createWorkspace(input:{workspaceKey:\"task43-created\"}) { id version } }",
         {"createWorkspace": {"id": "1", "version": "1"}}),
        ("mutation { updateWorkspace(id:\"1\", input:{displayName:\"task43-edited\"})"
         " { id displayName version } }",
         {"updateWorkspace": {"id": "1", "displayName": "task43-edited", "version": "2"}}),
        ("mutation { deleteWorkspace(id:\"1\") }", {"deleteWorkspace": True}),
    ]
    for query, expected in writes:
        assert dev.data(query) == expected
        # Even a valid configured Broker credential cannot expose the dev CRUD router.
        code, _, _ = broker.request("POST", "/graphql", json.dumps({"query": query}), token)
        assert code == 404, code
    assert dev.data(select, {"id": "1"}, "Selected") == {"workspace": None}
    assert broker.request("GET", "/graphql")[0] == 404
    code, mime, body = broker.request("GET", "/health")
    assert (code, mime) == (200, "application/json") and json.loads(body) == {"status": "ok"}
    code, ready_mime, ready_raw = broker.request("GET", "/ready")
    assert (code, ready_mime) == (200, "application/json")
    return {"playground": "200 text/html", "malformed_json": status,
            "health": {"http": 200, "content_type": mime, "body": json.loads(body)},
            "ready": {"http": code, "content_type": ready_mime, "body": json.loads(ready_raw)},
            "dev_writes": 3, "broker_crud_status": 404}


def main():
    # All coordinates are supplied exclusively by the enclosing Rust fixture.
    dev, broker = (Client(address) for address in sys.argv[1:3])
    assert (dev.host, dev.port) != (broker.host, broker.port)
    token = json.loads(Path(sys.argv[3]).read_bytes())["credentials"][0]["token"]
    report = {"transport": controls(dev, broker, token), "models": models(dev), "scalars": scalars(dev)}
    report.update(dev_requests=dict(dev.counts), broker_requests=dict(broker.counts))
    digest = hashlib.sha256()
    with Path(sys.argv[4]).open("rb") as core:
        for chunk in iter(lambda: core.read(1024 * 1024), b""):
            digest.update(chunk)
    report["core_binary_sha256"] = digest.hexdigest()
    print(json.dumps(report, ensure_ascii=True, sort_keys=True))


if __name__ == "__main__":
    main()

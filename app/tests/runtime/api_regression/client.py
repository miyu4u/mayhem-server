"""HTTP client for the private GraphQL and Broker listeners owned by the test."""

import http.client
import ipaddress
import json
from collections import Counter


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.host, self.port = host.strip("[]"), int(port)
        assert ipaddress.ip_address(self.host).is_loopback and self.port > 0
        self.counts = Counter()

    def request(self, method, path, body=None, token=None):
        conn = http.client.HTTPConnection(self.host, self.port, timeout=5)
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        try:
            conn.request(method, path, body=body, headers=headers)
            response = conn.getresponse()
            mime = response.getheader("Content-Type", "").split(";", 1)[0]
            content = response.read()
            self.counts[f"{method} {path} {response.status}"] += 1
            return response.status, mime, content
        finally:
            conn.close()

    def graphql(self, query, variables=None, operation=None):
        payload = {"query": query}
        if variables is not None:
            payload["variables"] = variables
        if operation is not None:
            payload["operationName"] = operation
        code, mime, raw = self.request("POST", "/graphql", json.dumps(payload))
        assert (code, mime) == (200, "application/json"), (code, mime)
        return json.loads(raw)

    def data(self, query, variables=None, operation=None):
        response = self.graphql(query, variables, operation)
        assert "errors" not in response and isinstance(response.get("data"), dict), response
        return response["data"]

    def errors(self, query, variables=None, operation=None):
        response = self.graphql(query, variables, operation)
        assert isinstance(response.get("errors"), list) and response["errors"], "expected GraphQL errors"
        data = response.get("data")
        assert data is None or (isinstance(data, dict) and all(v is None for v in data.values())), \
            "negative query returned non-null data"
        return response["errors"]

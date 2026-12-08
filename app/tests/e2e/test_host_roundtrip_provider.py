import http.client
import json
import unittest
from urllib.parse import urlsplit

from host_roundtrip_provider import FINAL_MESSAGE, ModelWire


class ModelWireTest(unittest.TestCase):
    def post(self, wire, path, body):
        connection = http.client.HTTPConnection("127.0.0.1", wire.port, timeout=3)
        connection.request("POST", path, body, {"Content-Type": "application/json"})
        response = connection.getresponse()
        result = (response.status, response.getheader("Content-Type"), response.read())
        connection.close()
        return result

    def test_optional_mcp_dispatch_and_provider_callback(self):
        trace = []

        def mcp(handler):
            trace.append(("mcp", handler.command, handler.path))
            body = handler.rfile.read(int(handler.headers.get("Content-Length", "0")))
            handler.send_response(200)
            handler.send_header("Content-Length", str(len(body)))
            handler.end_headers()
            handler.wfile.write(body)

        def provider(host, request):
            trace.append(("provider", host, request))

        with ModelWire(mcp_handler=mcp, on_provider_request=provider) as wire:
            for method in ("GET", "POST", "DELETE"):
                connection = http.client.HTTPConnection("127.0.0.1", wire.port, timeout=3)
                connection.request(method, "/mcp", body="payload")
                response = connection.getresponse()
                self.assertEqual(response.status, 200)
                self.assertEqual(response.read(), b"payload")
                connection.close()
            status, _, _ = self.post(wire, "/mcp?other=1", "payload")
            self.assertEqual(status, 404)
            wire.arm("omp")
            status, _, _ = self.post(wire, "/omp/v1/chat/completions", '{"messages":[]}')
            self.assertEqual(status, 200)
            self.assertEqual(trace, [("mcp", method, "/mcp") for method in ("GET", "POST", "DELETE")] + [("provider", "omp", {"messages": []})])

    def test_tool_call_and_correlated_continuation(self):
        with ModelWire() as wire:
            call_id = wire.arm("hermes", "inspect", {"target": "fixture"})
            request = {"model": "fixture", "messages": [{"role": "user", "content": "fixture prompt"}], "tools": [{"type": "function", "function": {"name": "mayhem"}}]}
            path = urlsplit(wire.base_url("hermes")).path + "/chat/completions"
            status, _, body = self.post(wire, path, json.dumps(request))
            self.assertEqual(status, 200)
            call = json.loads(body)["choices"][0]["message"]["tool_calls"][0]
            self.assertEqual(call["id"], call_id)
            self.assertEqual(call["function"]["name"], "mayhem")
            self.assertEqual(json.loads(call["function"]["arguments"]),
                             {"action": "inspect", "args": {"target": "fixture"}})
            self.assertIsNone(wire.result("hermes", call_id))
            request["messages"].append({"role": "tool", "tool_call_id": "other", "content": "wrong"})
            request["messages"].append({"role": "tool", "tool_call_id": call_id, "content": '{"ok": true}'})
            status, _, body = self.post(wire, path, json.dumps(request))
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(body)["choices"][0]["message"]["content"], FINAL_MESSAGE)
            self.assertEqual(wire.result("hermes", call_id), {"ok": True})
            self.assertEqual(wire.result("hermes", "other"), "wrong")
            self.assertIsNone(wire.result("omp", call_id))
            snapshot = wire.requests("hermes")
            self.assertEqual(snapshot[-1], request)
            snapshot[-1]["messages"].clear()
            self.assertEqual(wire.requests("hermes")[-1], request)

    def test_stream_and_host_plan_isolation(self):
        with ModelWire() as wire:
            call_id = wire.arm("omp", "list", {})
            wire.arm("hermes")
            status, content_type, body = self.post(wire, "/omp/v1/chat/completions", json.dumps({"stream": True, "messages": []}))
            self.assertEqual(status, 200)
            self.assertEqual(content_type, "text/event-stream")
            events = body.decode().strip().split("\n\n")
            delta = json.loads(events[0][6:])["choices"][0]["delta"]
            self.assertEqual(delta["tool_calls"][0]["id"], call_id)
            self.assertEqual(delta["tool_calls"][0]["function"]["name"], "mayhem")
            self.assertEqual(json.loads(events[1][6:])["choices"][0]["finish_reason"], "tool_calls")
            self.assertEqual(events[-1], "data: [DONE]")
            status, _, body = self.post(wire, "/hermes/v1/chat/completions", '{"stream":true}')
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(body.decode().split("\n\n")[0][6:])["choices"][0]["delta"]["content"], FINAL_MESSAGE)
            status, _, body = self.post(wire, "/omp/v1/chat/completions", json.dumps({"stream": True, "messages": [{"role": "tool", "tool_call_id": call_id, "content": "plain result"}]}))
            self.assertEqual(status, 200)
            self.assertEqual(wire.result("omp", call_id), "plain result")
            self.assertIn(FINAL_MESSAGE, body.decode())

    def test_rejected_routes_and_malformed_json_do_not_leak_body(self):
        secret = 'secret-never-echo-this'
        with ModelWire() as wire:
            for path in ("/unknown/v1/chat/completions", "/hermes/v1/chat/completions?x=1", "/hermes/v1/chat/completions/extra"):
                status, _, body = self.post(wire, path, secret)
                self.assertEqual(status, 404)
                self.assertNotIn(secret.encode(), body)
            status, _, body = self.post(wire, "/hermes/v1/chat/completions", secret)
            self.assertEqual(status, 400)
            self.assertNotIn(secret.encode(), body)
            self.assertEqual(wire.requests("hermes"), [])
            self.assertEqual(wire.requests("omp"), [])


if __name__ == "__main__":
    unittest.main()

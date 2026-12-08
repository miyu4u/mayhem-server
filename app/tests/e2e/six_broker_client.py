"""Independent loopback MCP client. Only the operator roles use this transport."""

import http.client
import json
import os
from pathlib import Path
import re
import select
import subprocess
import sys
from urllib.parse import urlsplit


VERSION = "2025-11-25"
LIMIT = 2 << 20


def require(value, diagnostic):
    if not value:
        raise RuntimeError(diagnostic)


class Wire:
    def __init__(self, url, token_file, alias):
        address = urlsplit(url)
        require(address.scheme == "http" and address.hostname == "127.0.0.1"
                and address.port and not address.path, "direct_endpoint_not_lab_loopback")
        self.port = address.port
        self.token = Path(token_file).read_text(encoding="ascii").strip()
        self.session = None
        self.sequence = 0
        info = self.request("initialize", {
            "protocolVersion": VERSION, "capabilities": {},
            "clientInfo": {"name": "six-lab-" + alias, "version": "1"},
        })
        require(info["protocolVersion"] == VERSION and info["serverInfo"]["name"] == "mayhem-core",
                "direct_wrong_server")
        self.request("notifications/initialized", notify=True)

    def request(self, method, params=None, *, notify=False, discard=False):
        self.sequence += 1
        packet = {"jsonrpc": "2.0", "method": method}
        if not notify:
            packet["id"] = self.sequence
        if params is not None:
            packet["params"] = params
        headers = {"Authorization": "Bearer " + self.token, "Content-Type": "application/json",
                   "Accept": "application/json, text/event-stream", "MCP-Protocol-Version": VERSION}
        if self.session:
            headers["MCP-Session-Id"] = self.session
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=8)
        try:
            connection.request("POST", "/mcp", json.dumps(packet), headers)
            with connection.getresponse() as response:
                require(response.status == (202 if notify else 200), "direct_mcp_http_error")
                if notify or discard:
                    # Intentionally do not read the tool response even for a success.
                    return None
                if method == "initialize":
                    self.session = response.getheader("MCP-Session-Id")
                media = response.getheader("Content-Type", "").split(";")[0].lower().strip()
                if media == "application/json":
                    body = response.read(LIMIT + 1)
                    require(len(body) <= LIMIT, "direct_mcp_response_too_large")
                    result = json.loads(body)
                elif media == "text/event-stream":
                    remaining = LIMIT
                    data = []
                    while remaining > 0:
                        line = response.readline(remaining + 1)
                        remaining -= len(line)
                        require(line and remaining >= 0, "direct_incomplete_event_stream")
                        line = line.rstrip(b"\r\n")
                        if line.startswith(b"data:"):
                            data.append(line[5:].lstrip(b" "))
                        elif not line and data:
                            result = json.loads(b"\n".join(data))
                            if result.get("id") == self.sequence:
                                break
                            data.clear()
                    else:
                        raise RuntimeError("direct_mcp_response_too_large")
                else:
                    raise RuntimeError("direct_wrong_response_media")
                require(result.get("jsonrpc") == "2.0" and result.get("id") == self.sequence
                        and isinstance(result.get("result"), dict) and "error" not in result,
                        "direct_uncorrelated_rpc_response")
                return result["result"]
        finally:
            connection.close()

    def invoke(self, action, args, context, *, discard=False):
        rb = self.request("tools/call", {
            "name": "mayhem_ops" if "." in action else "mayhem",
            "arguments": {"action": action, "args": args, "context": context},
        }, discard=discard)
        if discard:
            return None
        body = rb.get("structuredContent")
        require(isinstance(body, dict), "direct_structured_content_missing")
        if rb.get("isError"):
            # Reject disclosure rather than stripping an unexpected success
            # record and letting an authorization case certify a clean denial.
            require(isinstance(body.get("code"), str) and set(body) <= {"code", "action", "field"},
                    "direct_invalid_business_error")
            return {"code": body["code"]}
        return body


class DirectClient:
    """Each role owns an OS cwd, HTTP session, private bearer and resume credential."""

    def __init__(self, alias, cwd, home, url, token_file, scope):
        self.alias = alias
        self.cwd = cwd
        self.scope = dict(scope)
        self.child = subprocess.Popen(
            [sys.executable, "-IBu", str(Path(__file__).resolve())],
            env={"HOME": str(home), "TMPDIR": str(home), "PATH": os.defpath},
            cwd=cwd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
        try:
            binding = self._run("open", alias=alias, scope=scope, url=url, token_file=str(token_file))
            require(Path(binding["cwd"]).samefile(cwd), "direct_cwd_mismatch")
            self.session_id = binding["session_id"]
            self.incarnation = binding["incarnation"]
        except BaseException:
            self.close()
            raise

    def _run(self, op, **params):
        self.child.stdin.write(json.dumps({"op": op, **params}).encode() + b"\n")
        self.child.stdin.flush()
        require(select.select([self.child.stdout], [], [], 12)[0], "direct_control_timeout")
        reply = self.child.stdout.readline(LIMIT + 1)
        require(reply and len(reply) <= LIMIT, "direct_client_exited")
        frame = json.loads(reply)
        if "failure" in frame:
            raise RuntimeError(frame["failure"])
        return frame["result"]

    def tools(self):
        return self._run("tools")

    def call(self, action, args, key=None, *, scope=None, incarnation=None):
        return self._run("call", action=action, args=args, key=key, scope=scope, incarnation=incarnation)

    def discard_ask_response(self, args, key):
        return self._run("discard", args=args, key=key)

    def resume(self):
        binding = self._run("resume")
        require(binding["session_id"] == self.session_id and binding["incarnation"] == self.incarnation + 1,
                "direct_resume_changed_binding")
        self.incarnation = binding["incarnation"]
        return binding

    def close(self):
        try:
            if not self.child.stdin.closed:
                self.child.stdin.close()
            try:
                self.child.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.child.kill()
                self.child.wait(timeout=2)
        finally:
            self.child.stdout.close()


def _serve():
    def emit(value):
        sys.stdout.write(json.dumps(value, separators=(",", ":")) + "\n")
        sys.stdout.flush()

    client = None
    binding = None
    try:
        for line in sys.stdin:
            req = json.loads(line)
            op = req["op"]
            if op in ("open", "resume"):
                if op == "open":
                    alias, scope = req["alias"], req["scope"]
                    client = Wire(req["url"], req["token_file"], alias)
                    args = {"introduction": "Independent six-lab " + alias}
                else:
                    args = {"resume_session_id": binding["session_id"], "resume_secret": secret}
                args.update(host_kind="operator", presence_ttl_ms=300_000,
                            capabilities=["fixture.echo"] if alias == "D-worker" else [])
                registered = client.invoke("sessions.register", args, {"scope": scope})
                require("code" not in registered and registered.get("resume_secret"), "direct_registration_failed")
                secret = registered["resume_secret"]
                binding = {k: registered[k] for k in ("session_id", "incarnation")}
                result = dict(binding, cwd=os.getcwd())
            elif op == "tools":
                result = client.request("tools/list", {})["tools"]
            else:
                require(op in ("call", "discard"), "invalid_operator_control")
                context = {"scope": req.get("scope") or scope, **binding}
                if req.get("incarnation") is not None:
                    context["incarnation"] = req["incarnation"]
                if req.get("key") is not None:
                    context["idempotency_key"] = req["key"]
                action = "ask" if op == "discard" else req["action"]
                require(action != "sessions.register", "use_direct_resume")
                result = client.invoke(action, req["args"], context, discard=op == "discard")
            emit({"result": result})
    except Exception as error:
        # No response bodies, credentials, host paths or Python tracebacks leave this process.
        code = str(error) if type(error) is RuntimeError else ""
        emit({"failure": code if re.fullmatch(r"[a-z_]{1,80}", code) else "direct_transport_failed"})
    finally:
        if client is not None and binding is not None:
            client.invoke("sessions.close", {}, {"scope": scope, **binding})


if __name__ == "__main__":
    _serve()

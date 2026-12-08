"""Fixture-owned MCP relay. Retain only selected correlation metadata in memory."""

from dataclasses import dataclass
import hmac
import http.client
import json
import subprocess
from threading import Lock
from time import monotonic


_BODY_LIMIT = 2 * 1024 * 1024
_REQUEST_HEADERS = (
    "Authorization", "Content-Type", "Accept", "MCP-Protocol-Version",
    "MCP-Session-Id", "Last-Event-ID",
)
_RESPONSE_HEADERS = ("Content-Type", "MCP-Protocol-Version", "MCP-Session-Id")
_RECEIPTS = {"delivered", "context_enqueued", "processed", "replied"}


def mapping(value):
    return value if isinstance(value, dict) else {}


def string(value):
    return value if isinstance(value, str) and value else None


def keys(value, names):
    value = mapping(value)
    return {name: value[name] for name in names if string(value.get(name))}


def inbox_items(value):
    items = mapping(value).get("items")
    if not isinstance(items, list):
        return ()
    selected = []
    for item in items:
        item = mapping(item)
        delivery = keys(item, ("delivery_id", "message_id", "request_id"))
        payload = mapping(item.get("payload"))
        if payload.get("kind") == "rpc.request" and payload.get("operation") == "conversation.ask":
            delivery.update(keys(payload, ("request_id",)))
        if delivery.get("delivery_id"):
            selected.append(delivery)
    return tuple(selected)


@dataclass(frozen=True)
class Event:
    number: int
    host: str
    action: str
    session_id: str | None
    incarnation: int | None
    fields: dict


class Observer:
    def __init__(self, fixture):
        if not (fixture.report.get("core_health") == "observed"
                and fixture.report.get("broker_readiness") == "observed"):
            raise RuntimeError("observer_requires_owned_ready_core")
        self.port = fixture.args.port
        self.core = fixture.groups[-1]
        self.bearer_files = fixture.bearer_files
        self.lock = Lock()
        self._events = []
        self._models = {"hermes": [], "omp": []}
        self._cursor = 0

    def events(self, *, host=None, action=None):
        with self.lock:
            return tuple(e for e in self._events if (host is None or e.host == host)
                         and (action is None or e.action == action))

    def model_requests(self, host):
        with self.lock:
            return tuple(self._models[host])

    def record_provider(self, host, request):
        tool_names = []
        schema = None
        tools = request.get("tools")
        for tool in tools if isinstance(tools, list) else ():
            function = mapping(mapping(tool).get("function"))
            name = function.get("name")
            if not isinstance(name, str):
                continue
            tool_names.append(name)
            if name == "mayhem":
                schema = mapping(function.get("parameters"))
        with self.lock:
            self._cursor += 1
            self._models[host].append((self._cursor, tuple(tool_names), schema))

    def _host(self, headers):
        values = headers.get_all("Authorization", [])
        if len(values) != 1:
            return None
        try:
            supplied = values[0].encode("ascii")
        except UnicodeError:
            return None
        for host, path in self.bearer_files.items():
            if hmac.compare_digest(supplied, b"Bearer " + path.read_bytes().rstrip(b"\n")):
                return host
        return None

    def _observe(self, host, request, response):
        if request.get("method") != "tools/call" or "id" not in request:
            return
        if response.get("id") != request["id"] or response.get("jsonrpc") != "2.0":
            return
        params = mapping(request.get("params"))
        arguments = mapping(params.get("arguments"))
        action = arguments.get("action")
        arg = mapping(arguments.get("args"))
        ctx = mapping(arguments.get("context"))
        tool = params.get("name")
        if not isinstance(action, str) or tool not in ("mayhem", "mayhem_ops"):
            return
        result = mapping(response.get("result"))
        body = mapping(result.get("structuredContent"))
        if result.get("isError") is True or "error" in response or "structuredContent" not in result:
            return
        session_id = string(ctx.get("session_id"))
        incarnation = ctx.get("incarnation")
        if action == "sessions.register":
            session_id = string(body.get("session_id"))
            incarnation = body.get("incarnation")
        if not session_id or type(incarnation) is not int or incarnation < 1:
            return
        fields = {}
        if action in {"inbox", "messages.read"}:
            fields["items"] = inbox_items(body)
        elif action == "messages.ack":
            delivery_id = string(arg.get("delivery_id"))
            stage = arg.get("stage")
            if (not delivery_id or body.get("delivery_id") != delivery_id
                    or not isinstance(stage, str) or stage not in _RECEIPTS
                    or body.get("stage") != stage
                    or type(body.get("last_receipt_at")) is not int or body["last_receipt_at"] < 1):
                return
            proof = mapping(arg.get("evidence"))
            fields.update(delivery_id=delivery_id, stage=stage)
            fields.update(keys(proof, ("source", "native_session_id", "host_session_id", "session_id",
                                       "tool_call_id", "native_row_id", "branch_id", "entry_id")))
        elif action in {"send", "ask", "reply", "status"}:
            fields.update(keys(body, ("message_id", "delivery_id", "request_id", "status")))
            fields.update(keys(arg, ("recipient_session_id",)))
        elif action not in {"sessions.register", "sessions.heartbeat", "sessions.close", "list"}:
            return
        with self.lock:
            self._cursor += 1
            self._events.append(Event(self._cursor, host, action, session_id, incarnation, fields))

    @staticmethod
    def _reject(handler, status):
        # No upstream error body, credential, or client URL becomes diagnostic output.
        handler.close_connection = True
        handler.send_response(status)
        handler.send_header("Content-Length", "0")
        handler.end_headers()

    def _owned_upstream(self):
        if self.core.poll() is not None:
            return False
        check = subprocess.run(
            ["/usr/sbin/lsof", "-nP", "-a", "-p", str(self.core.pid), f"-iTCP:{self.port}",
             "-sTCP:LISTEN", "-Fn"], capture_output=True, text=True, timeout=2, check=False,
        )
        return check.returncode == 0 and f"n127.0.0.1:{self.port}" in check.stdout.splitlines()

    def relay(self, handler):
        conn = None
        try:
            host = self._host(handler.headers)
            if host is None:
                self._reject(handler, 403)
                return
            headers = {}
            for name in _REQUEST_HEADERS:
                values = handler.headers.get_all(name, [])
                if len(values) > 1:
                    self._reject(handler, 400)
                    return
                if values:
                    headers[name] = values[0]
            if handler.headers.get("Transfer-Encoding"):
                self._reject(handler, 400)
                return
            length = int(handler.headers.get("Content-Length", "0"))
            if not 0 <= length <= _BODY_LIMIT or (handler.command != "POST" and length):
                self._reject(handler, 400)
                return
            handler.connection.settimeout(2)
            data = handler.rfile.read(length) if length else None
            if length and len(data) != length:
                self._reject(handler, 400)
                return
            request = mapping(json.loads(data)) if data else {}
            conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=3)
            conn.connect()
            # Check the owned listener after opening the connection and before
            # sending any credentials, even if Core exited since preflight.
            if not self._owned_upstream():
                self._reject(handler, 502)
                return
            conn.request(handler.command, "/mcp", body=data, headers=headers)
            response = conn.getresponse()
            if 300 <= response.status < 400:
                self._reject(handler, 502)
                return
            media = response.getheader("Content-Type", "").partition(";")[0].strip().lower()
            if media == "text/event-stream":
                self._stream(handler, host, request, response)
                return
            output = response.read(_BODY_LIMIT + 1)
            if len(output) > _BODY_LIMIT:
                self._reject(handler, 502)
                return
            if media == "application/json" and response.status == 200:
                self._observe(host, request, mapping(json.loads(output)))
            self._headers(handler, response, len(output))
            handler.wfile.write(output)
        except (OSError, ValueError, http.client.HTTPException, subprocess.SubprocessError):
            handler.close_connection = True
        finally:
            if conn is not None:
                conn.close()

    @staticmethod
    def _headers(handler, response, length=None):
        handler.close_connection = True
        handler.send_response(response.status)
        for name in _RESPONSE_HEADERS:
            value = response.getheader(name)
            if value:
                handler.send_header(name, value)
        if length is not None:
            handler.send_header("Content-Length", str(length))
        handler.end_headers()

    def _stream(self, handler, host, request, response):
        self._headers(handler, response)
        remaining = _BODY_LIMIT
        deadline = monotonic() + 5
        lines = []
        while remaining and monotonic() < deadline:
            line = response.readline(remaining)
            if not line:
                return
            remaining -= len(line)
            if line.startswith(b"data:"):
                lines.append(line[5:].strip())
            if line in (b"\n", b"\r\n") and lines:
                try:
                    packet = mapping(json.loads(b"\n".join(lines)))
                except ValueError:
                    packet = {}
                lines.clear()
                self._observe(host, request, packet)
                # Flush this response only after recording matching registration/ACK.
                handler.wfile.write(line)
                handler.wfile.flush()
                if request and "id" in request and packet.get("id") == request["id"]:
                    return
            else:
                handler.wfile.write(line)

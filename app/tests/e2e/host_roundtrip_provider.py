"""In-memory, scripted OpenAI-compatible provider for host round-trip tests."""

import copy
import json
import threading
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


FINAL_MESSAGE = "Synthetic final response."
_HOSTS = ("hermes", "omp", "pi")


class ModelWire:
    def __init__(self, mcp_handler=None, on_provider_request=None):
        self._mcp_handler = mcp_handler
        self._on_provider_request = on_provider_request
        self._lock = threading.Lock()
        self._plans = {host: deque() for host in _HOSTS}
        self._requests = {host: [] for host in _HOSTS}
        self._pending = {host: None for host in _HOSTS}
        self._next_id = 0
        self._server = None
        self._thread = None

    @staticmethod
    def _host(host):
        if host not in _HOSTS:
            raise ValueError("unknown host")
        return host

    def __enter__(self):
        if self._server is not None:
            raise RuntimeError("provider already started")
        wire = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass  # Never write request paths, bodies, or credentials to logs.

            def _dispatch_mcp(self):
                if self.path == "/mcp" and wire._mcp_handler is not None:
                    wire._mcp_handler(self)
                    return True
                return False

            def do_GET(self):
                if not self._dispatch_mcp():
                    self._error(404)

            def do_DELETE(self):
                if not self._dispatch_mcp():
                    self._error(404)

            def do_POST(self):
                if self._dispatch_mcp():
                    return
                paths = {f"/{host}/v1/chat/completions": host for host in _HOSTS}
                host = paths.get(self.path)
                if host is None:
                    self._error(404)
                    return
                try:
                    length = int(self.headers.get("Content-Length", ""))
                    if length < 0 or length > 16 * 1024 * 1024:
                        raise ValueError
                    request = json.loads(self.rfile.read(length))
                    if not isinstance(request, dict):
                        raise ValueError
                except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
                    self._error(400)
                    return
                if wire._on_provider_request is not None:
                    wire._on_provider_request(host, copy.deepcopy(request))
                response = wire._respond(host, request)
                if response is None:
                    self._error(409)
                    return
                if request.get("stream") is True:
                    self._stream(response)
                else:
                    self._send(200, "application/json", json.dumps(response).encode())

            def _error(self, status):
                # Close even when the body has not been consumed, so it cannot be
                # interpreted as a second request on a persistent connection.
                self.close_connection = True
                self._send(status, "application/json", b'{"error":"request rejected"}')

            def _send(self, status, content_type, body):
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _stream(self, response):
                choice = response["choices"][0]
                message = choice["message"]
                delta = {"role": "assistant"}
                if message.get("tool_calls"):
                    call = copy.deepcopy(message["tool_calls"][0])
                    call["index"] = 0
                    delta["tool_calls"] = [call]
                else:
                    delta["content"] = message["content"]
                common = {"id": response["id"], "object": "chat.completion.chunk", "created": 0, "model": response["model"]}
                chunks = [dict(common, choices=[{"index": 0, "delta": delta, "finish_reason": None}]),
                          dict(common, choices=[{"index": 0, "delta": {}, "finish_reason": choice["finish_reason"]}])]
                body = b"".join(b"data: " + json.dumps(chunk).encode() + b"\n\n" for chunk in chunks) + b"data: [DONE]\n\n"
                self._send(200, "text/event-stream", body)

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._server.daemon_threads = True
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self._server.shutdown()
        self._server.server_close()
        self._thread.join()
        self._server = None
        self._thread = None

    @property
    def port(self):
        if self._server is None:
            raise RuntimeError("provider not running")
        return self._server.server_port

    def base_url(self, host):
        return f"http://127.0.0.1:{self.port}/{self._host(host)}/v1"

    def arm(self, host, action=None, args=None, *, tool="mayhem"):
        self._host(host)
        if action is not None and not isinstance(action, str):
            raise TypeError("action must be a string or None")
        if args is not None and not isinstance(args, dict):
            raise TypeError("args must be a dict or None")
        with self._lock:
            call_id = None
            if action is not None:
                self._next_id += 1
                call_id = f"call_{self._next_id}"
            self._plans[host].append((call_id, tool, action, copy.deepcopy(args)))
            return call_id

    def requests(self, host):
        self._host(host)
        with self._lock:
            return copy.deepcopy(self._requests[host])

    def result(self, host, call_id):
        self._host(host)
        with self._lock:
            for request in self._requests[host]:
                messages = request.get("messages", [])
                if not isinstance(messages, list):
                    continue
                for message in messages:
                    if isinstance(message, dict) and message.get("role") == "tool" and message.get("tool_call_id") == call_id:
                        content = copy.deepcopy(message.get("content"))
                        if (isinstance(content, list) and len(content) == 1
                                and isinstance(content[0], dict) and content[0].get("type") == "text"):
                            content = content[0].get("text")
                        if isinstance(content, str):
                            try:
                                return json.loads(content)
                            except (ValueError, TypeError):
                                pass
                        return content
        return None

    def _respond(self, host, request):
        with self._lock:
            self._requests[host].append(copy.deepcopy(request))
            pending = self._pending[host]
            if pending is not None:
                messages = request.get("messages", [])
                if not isinstance(messages, list) or not any(isinstance(m, dict) and m.get("role") == "tool" and m.get("tool_call_id") == pending for m in messages):
                    return None
                self._pending[host] = None
                plan = (None, None, None, None)
            elif self._plans[host]:
                plan = self._plans[host].popleft()
            else:
                return None
            call_id, tool, action, args = plan
            if action is None:
                message = {"role": "assistant", "content": FINAL_MESSAGE}
                finish = "stop"
            else:
                self._pending[host] = call_id
                arguments = {"action": action, "args": args or {}}
                message = {"role": "assistant", "content": None, "tool_calls": [{"id": call_id, "type": "function", "function": {"name": tool, "arguments": json.dumps(arguments)}}]}
                finish = "tool_calls"
        return {"id": "chatcmpl-scripted", "object": "chat.completion", "created": 0, "model": request.get("model", "scripted"), "choices": [{"index": 0, "message": message, "finish_reason": finish}], "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}}

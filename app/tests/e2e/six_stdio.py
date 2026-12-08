"""One fixture-owned MCP client using a real mayhem-adapter-stdio child in cwd B."""

from contextlib import contextmanager
import json
import queue
import subprocess
from threading import Thread
from time import monotonic


class StdioClient:
    version = "2025-11-25"
    timeout = 15

    def __init__(self, child):
        self.child = child
        self.frames = queue.Queue()
        self.request_id = 0
        self.reader = Thread(target=self._drain, daemon=True)
        self.reader.start()

    def _drain(self):
        try:
            for line in self.child.stdout:
                self.frames.put(line)
        finally:
            self.frames.put(None)

    def _write(self, frame):
        self.child.stdin.write(json.dumps({"jsonrpc": "2.0", **frame}).encode() + b"\n")
        self.child.stdin.flush()

    def rpc(self, method, params):
        self.request_id += 1
        self._write({"id": self.request_id, "method": method, "params": params})
        deadline = monotonic() + self.timeout
        while True:
            try:
                line = self.frames.get(timeout=max(0, deadline - monotonic()))
            except queue.Empty:
                raise RuntimeError("stdio_response_timeout") from None
            if line is None:
                raise RuntimeError("stdio_unexpected_eof")
            frame = json.loads(line)
            if frame.get("jsonrpc") != "2.0":
                raise RuntimeError("stdio_protocol_version_missing")
            if "id" not in frame and isinstance(frame.get("method"), str):
                continue
            if type(frame.get("id")) is int and frame["id"] == self.request_id and isinstance(frame.get("error"), dict):
                error = frame["error"]
                raise RuntimeError(f"stdio_rpc_error: {error.get('code')} {error.get('message')}")
            if (type(frame.get("id")) is not int or frame["id"] != self.request_id
                    or not isinstance(frame.get("result"), dict)):
                raise RuntimeError("stdio_invalid_response")
            self.last_frame_bytes = len(line)
            return frame["result"]

    def initialize(self):
        result = self.rpc("initialize", {
            "protocolVersion": self.version, "capabilities": {},
            "clientInfo": {"name": "six-hosts-stdio", "version": "1"},
        })
        if result.get("protocolVersion") != self.version:
            raise RuntimeError("stdio_protocol_negotiation_failed")
        self._write({"method": "notifications/initialized"})

    def tool(self, name, action, args, context):
        result = self.rpc("tools/call", {
            "name": name, "arguments": {"action": action, "args": args, "context": context},
        })
        if result.get("isError") or not isinstance(result.get("structuredContent"), dict):
            raise RuntimeError("stdio_tool_call_rejected")
        return result["structuredContent"]

    def eof(self):
        self.child.stdin.close()
        if self.child.wait(timeout=self.timeout) != 0:
            raise RuntimeError("stdio_eof_exit_failed")
        return self.child.returncode


@contextmanager
def open_stdio(binary, cwd, endpoint, bearer_file):
    with subprocess.Popen(
        [binary.resolve(strict=True)], cwd=cwd, stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        env={"HOME": str(cwd), "MAYHEM_MCP_URL": endpoint,
             "MAYHEM_BEARER_TOKEN_FILE": str(bearer_file.resolve(strict=True))},
    ) as child:
        client = StdioClient(child)
        try:
            client.initialize()
            yield client
        finally:
            if child.poll() is None:
                child.kill()
            child.wait(timeout=client.timeout)
            client.reader.join(timeout=client.timeout)

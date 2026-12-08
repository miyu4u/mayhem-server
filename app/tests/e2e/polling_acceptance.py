"""Exercise admission through separate TCP clients and a disposable, migrated Core."""

import argparse
import copy
from contextlib import ExitStack, closing
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
import subprocess
import tempfile
import time

from six_broker_grants import RELATION
from six_lab import private_file, stop_core


class Core:
    scope = {"workspace": "poll", "profile": "isolated"}

    def __init__(self, stack, binaries, *, postgres=False):
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="poll-")))
        self.tokens = [secrets.token_hex(24) for _ in range(6)]
        grants = [{"tool": "mayhem_ops", "action": "sessions.register"},
                  {"tool": "mayhem_core_ops", "action": "status", "resource": {"kind": "core", "id": "instance"}}]
        for action in ("send", "ask", "reply", "inbox", "messages.ack", "messages.read", "topics.read",
                       "topics.ack", "topics.unsubscribe", "sessions.close"):
            kind, relation = RELATION[action]
            grants.append({"tool": "mayhem_ops" if "." in action else "mayhem", "action": action,
                           "resource": {"kind": kind, "relation": relation}})
        for action in ("topics.subscribe", "topics.publish"):
            for topic in ("test", "other", "third"):
                grants.append({"tool": "mayhem_ops", "action": action, "resource": {"kind": "topic", "id": topic}})
        private_file(self.root / "credentials", json.dumps({"credentials": [
            {"principal": f"p{i}", "token": token, "grants": [
                {"scope": self.scope, "discover": ["mayhem", "mayhem_ops"], "invoke": grants}]}
            for i, token in enumerate(self.tokens)]}))
        self.path = self.root / "broker.db"
        private_file(self.path, "")
        url = f"sqlite://{self.path}"
        if postgres:
            passwd = secrets.token_hex(24)
            self.pg = subprocess.check_output(["docker", "run", "--rm", "-d", "--tmpfs", "/var/lib/postgresql/data",
                "-p", "127.0.0.1::5432", "-e", f"POSTGRES_PASSWORD={passwd}",
                "postgres:17-alpine@sha256:f9cf3e1f0066f0eb0c48707d864f0ac5941e9ff454a072077d97a4d278d07d73"], text=True).strip()
            stack.callback(subprocess.run, ["docker", "stop", "-t", "1", self.pg], stdout=subprocess.DEVNULL)
            host = subprocess.check_output(["docker", "port", self.pg, "5432/tcp"], text=True).strip()
            assert re.fullmatch(r"127\.0\.0\.1:\d+", host)
            url = f"postgres://postgres:{passwd}@{host}/postgres"
            until(lambda: subprocess.run(["docker", "exec", self.pg, "pg_isready", "-h", "127.0.0.1"],
                                         stdout=subprocess.DEVNULL).returncode == 0)
        self.env = {"HOME": str(self.root), "PATH": os.defpath, "DATABASE_URL": url, "MAYHEM_BIND": "127.0.0.1:0",
                    "MAYHEM_CREDENTIALS_FILE": str(self.root / "credentials"), "MAYHEM_POLL_ADMISSION": "1"}
        subprocess.run([binaries / "mayhem-migrations", "up"], cwd=self.root, env=self.env, check=True, stdout=subprocess.DEVNULL)
        self.sql("INSERT INTO workspace (_created_at,_updated_at,workspace_key) VALUES (1,1,'poll')")
        self.binary = binaries / "mayhem-core"
        self.secrets = {}
        self.spawn(stack, "reader")

    def spawn(self, stack, name):
        log = self.root / (name + ".log")
        self.process = subprocess.Popen([self.binary, *([] if hasattr(self, "pg") else ["--stream-operations"])],
            cwd=self.root, env=self.env, stdout=subprocess.DEVNULL, stderr=stack.enter_context(log.open("wb")))
        stack.callback(stop_core, self.process)
        def ready():
            match = re.search(rb"^MAYHEM_LISTENING 127\.0\.0\.1:(\d+)$", log.read_bytes(), re.M)
            if match:
                self.port = int(match[1])
                with closing(self.conn()) as conn:
                    conn.request("GET", "/ready")
                    return conn.getresponse().status == 200
            assert self.process.poll() is None, log.read_text()
        until(ready)

    def sql(self, stmt):
        if hasattr(self, "pg"):
            return subprocess.check_output(["docker", "exec", self.pg, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                                            "-U", "postgres", "-c", stmt], text=True)
        with closing(sqlite3.connect(self.path)) as db, db:
            return db.execute(stmt).fetchall()

    def conn(self):
        return http.client.HTTPConnection("127.0.0.1", self.port, timeout=38)

    def status(self):
        with closing(self.conn()) as conn:
            conn.request("GET", "/ops/status?workspace=poll&profile=isolated", headers={"Authorization": "Bearer "+self.tokens[0]})
            res = conn.getresponse()
            assert res.status == 200
            return json.load(res)

    def begin(self, n, action, args, ctx, *, key=None):
        conn = self.conn()
        body = self.body(action, args, ctx, key)
        conn.request("POST", "/mcp", body, self.headers(n))
        return conn

    def body(self, action, args, ctx, key=None):
        return json.dumps({"jsonrpc":"2.0", "id":1, "method":"tools/call",
                           "params":{"name":"mayhem_ops" if "." in action else "mayhem",
                                     "arguments":{"action":action, "args":args, "context":{**ctx, **({"idempotency_key":key} if key else {})}}}})

    def headers(self, n):
        return {"Authorization":"Bearer "+self.tokens[n], "Content-Type":"application/json",
                "Accept":"application/json, text/event-stream", "MCP-Protocol-Version":"2025-11-25", "Connection":"close"}

    def call(self, n, action, args, ctx, **kwargs):
        with closing(self.begin(n, action, args, ctx, **kwargs)) as conn:
            return result(conn)

    def register(self, n, **args):
        row = self.call(n, "sessions.register", {"host_kind":"omp", "capabilities":[], **args},
                        {"scope":self.scope})
        self.secrets[row["session_id"]] = row["resume_secret"]
        return {"scope":self.scope, "session_id":row["session_id"], "incarnation":row["incarnation"]}

    def waiters(self, count):
        until(lambda: self.status()["polling"]["admission"]["waiters"] == count)


def until(predicate):
    end = time.monotonic()+15
    while not predicate():
        assert time.monotonic() < end, "condition timed out"
        time.sleep(.015)


def result(conn, error=None):
    response = conn.getresponse()
    body = json.load(response)
    assert response.status == 200, (response.status, body)
    page = body["result"]
    assert bool(page.get("isError")) == bool(error), page
    data = page["structuredContent"]
    if error:
        assert data["code"] == error, data
    return data


def rejection(conn, code):
    with closing(conn):
        response = conn.getresponse()
        assert (response.status, response.getheader("Retry-After")) == (code, "1"), (response.status, response.read())


def admission(c):
    ctx = [c.register(n, introduction=f"user{n}") for n in range(6)]
    # Each curl process uses a fresh socket authenticated as the same principal.
    for n, expected in [(0, 200)]*3 + [(0, 429), (1, 200)]:
        args = ["curl", "--noproxy", "*", "-sS", "-o", os.devnull, "-w", "%{http_code}"]
        for k,v in c.headers(n).items():
            args += ["-H", f"{k}: {v}"]
        code = subprocess.check_output([*args, "--data-binary", c.body("inbox", {}, ctx[n]), f"http://127.0.0.1:{c.port}/mcp"], text=True)
        assert code == str(expected), code
    rejection(c.begin(0, "inbox", {}, ctx[0]), 429)
    time.sleep(1.01)
    assert not c.call(0, "inbox", {}, ctx[0])["items"]
    def subscribe(n, name):
        return c.call(n, "topics.subscribe", {"topic":name}, ctx[n])["subscription_id"]
    subscriptions = [[subscribe(n, topic) for topic in ("test", "other")] for n in range(5)]
    third = subscribe(0, "third")
    def park(n, sub):
        return c.begin(n, "topics.read", {"subscription_id":sub,"wait_ms":30_000}, ctx[n])
    with ExitStack() as readers:
        sockets = []
        for n in range(4):
            for sub in subscriptions[n]:
                sockets.append(readers.enter_context(closing(park(n, sub))))
                c.waiters(len(sockets))
            if n == 0:
                rejection(park(0, subscriptions[0][0]), 429)
                rejection(park(0, third), 429)
        rejection(park(4, subscriptions[4][0]), 503)
        # Both the writer and all eight waiters use the same four-connection DB pool.
        sent = c.call(4, "send", {"recipient_session_id":ctx[5]["session_id"], "text":"during wait"},ctx[4], key="send")
        assert sent["delivery_id"]
        c.sql("BEGIN IMMEDIATE")
        sockets[-1].close()
        c.waiters(7)
        replacement = readers.enter_context(closing(park(4, subscriptions[4][0])))
        c.waiters(8)
        c.process.terminate()
        for conn in [*sockets[:-1], replacement]:
            rejection(conn, 503)
        assert c.process.wait(timeout=3) == 0
    print("admission: three independent reads, shared 429, other principal 200, refill; 8/2/1, write, disconnect, replacement and drain passed")


def resume(c, n, ctx):
    return c.register(n, resume_session_id=ctx["session_id"], resume_secret=c.secrets[ctx["session_id"]])


def canonical(c, stack, backend):
    # A separate process writing the isolated DB deliberately supplies no local signal.
    external = copy.copy(c)
    external.env = {**c.env, "MAYHEM_POLL_ADMISSION":"0"}
    external.spawn(stack, "remote-commit")
    def catalog(core):
        with closing(core.conn()) as conn:
            conn.request("POST", "/mcp", json.dumps({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}), core.headers(0))
            tool = next(t for t in json.load(conn.getresponse())["result"]["tools"] if t["name"]=="mayhem")
            branch = next(v for v in tool["inputSchema"]["oneOf"] if v["properties"]["action"]["const"]=="inbox")
            return branch["properties"]["args"]["properties"].get("wait_ms")
    assert catalog(c) == {"type":"integer","minimum":0,"maximum":30000}
    assert catalog(external) is None
    a = c.register(0, introduction="sender", presence_ttl_ms=180000)
    b = c.register(1, introduction="reader", capabilities=["conversation.ask"], presence_ttl_ms=180000)
    d = c.register(2, introduction="separate reader", presence_ttl_ms=180000)
    old = external.call(1,"inbox",{},b)
    assert c.call(1,"inbox",{},b) == c.call(1,"inbox",{"wait_ms":0},b) == old
    assert old == {"items":[], "next_cursor":None, "has_more":False}, old
    for bad in (-1, 30001, 1.5, True, "1", None):
        with closing(c.begin(1,"inbox",{"wait_ms":bad},b)) as conn:
            assert result(conn,"invalid_input")["field"] == "args.wait_ms"
    with closing(c.begin(1,"inbox",{"wait_ms":20,"cursor":"malformed"},b)) as conn:
        result(conn,"cursor_expired")
    with closing(c.begin(1,"inbox",{"wait_ms":10},{**b,"scope":{**c.scope,"profile":"other"}})) as conn:
        result(conn,"forbidden")
    def send(core, dest, key):
        return core.call(0,"send",{"recipient_session_id":dest["session_id"],"text":key},a,key=key)
    def ack(dest, did):
        c.call(1,"messages.ack",{"delivery_id":did,"stage":"delivered"},dest)
    def read(ms=30000):
        return c.begin(1,"inbox",{"wait_ms":ms},b)
    def page_count(core, kind):
        return core.status()["polling"][backend][kind+"_logical_page_reads"]

    # Both empty reads run for the full wall-clock deadline without sharing a stream.
    with ExitStack() as parked:
        if backend=="sqlite":
            sub = c.call(2,"topics.subscribe",{"topic":"test"},d)["subscription_id"]
            topic_before = page_count(c,"topic")
            topic = parked.enter_context(closing(c.begin(2,"topics.read",{"subscription_id":sub,"wait_ms":30000},d)))
        before = page_count(c,"inbox")
        start = time.monotonic()
        inbox = parked.enter_context(closing(read()))
        assert result(inbox) == old and time.monotonic()-start >= 29.9
        assert page_count(c,"inbox") - before == 2
        if backend=="sqlite":
            assert result(topic)["items"] == [] and page_count(c,"topic") - topic_before == 2
    c.waiters(0)
    # Already committed, then commit after the first empty read. Reading and expiry never ACK.
    first = send(c,b,"ready")
    started = time.monotonic()
    with closing(read()) as conn:
        assert result(conn)["items"][0]["delivery_id"] == first["delivery_id"]
    assert time.monotonic()-started < 2
    with closing(read()) as conn:
        assert result(conn)["items"][0]["delivery_id"] == first["delivery_id"]
    ack(b,first["delivery_id"])
    with closing(read()) as conn:
        c.waiters(1)
        before = page_count(c,"inbox")
        send(c,d,"other recipient")
        with closing(c.begin(0,"send",{"recipient_session_id":b["session_id"],"text":"changed"},a,key="ready")) as bad:
            result(bad,"idempotency_conflict")
        send(c,b,"ready")  # replay of the ACKed delivery, no new row or wake
        assert page_count(c,"inbox") == before
        req = c.call(0,"ask",{"recipient_session_id":b["session_id"],"text":"question"},a,key="ask")
        question = result(conn)["items"]
        assert len(question)==1, question
        ack(b,question[0]["delivery_id"])
        assert c.call(1,"reply",{"request_id":req["request_id"],"text":"yes"},b)
    with closing(read(400)) as conn:
        c.waiters(1)
        lost = send(external,b,"missed signal")
        assert result(conn)["items"][0]["delivery_id"] == lost["delivery_id"]
    ack(b,lost["delivery_id"])
    with closing(read()) as conn:
        c.waiters(1)
        b = resume(c,1,b)
        result(conn,"stale_incarnation")
    with closing(read()) as cancelled:
        c.waiters(1)
    c.waiters(0)
    pending = send(c,b,"after cancel")
    with closing(read()) as conn:
        assert result(conn)["items"][0]["delivery_id"] == pending["delivery_id"]
    if backend=="postgres":
        # The page order must match the committed publication log even if signal delivery coalesces.
        send(c,b,"next")
        ids = c.sql("SELECT delivery_key FROM deliveries WHERE stage='QUEUED' AND ref_recipient_session_id="
                    "(SELECT id FROM sessions WHERE session_key='"+b["session_id"]+"') ORDER BY publication_position").splitlines()
        with closing(read()) as conn:
            assert [x["delivery_id"] for x in result(conn)["items"]] == ids
        # Exercise deliberately reversed commit order against an independent schema on this same disposable server.
        subprocess.run(["cargo","test","--locked","-p","mayhem-core","--test","runtime","postgres_reversed_commits",
                        "--","--ignored","--test-threads=1"], check=True,
                       env={**os.environ,"TASK53_TEST_POSTGRES_URL":c.env["DATABASE_URL"]})
    else:
        topic_contract(c, external, a, d, sub)
    print(f"{backend}: 30s empty inbox=2 reads, schema/zero/data/wake/rollback/missed signal/rebind/cancel passed")


def topic_contract(c, external, sender, d, sub):
    other = c.register(3,introduction="second subscriber")
    sub2 = c.call(3,"topics.subscribe",{"topic":"test","mode":"ephemeral"},other)["subscription_id"]
    def park(n, ctx, key, ms):
        return c.begin(n,"topics.read",{"subscription_id":key,"wait_ms":ms},ctx)
    def publish(core, topic, data, **args):
        return core.call(0,"topics.publish",{"topic":topic,"payload":data,"payload_type":"text",**args},sender)
    def ack(n, ctx, key, did):
        c.call(n,"topics.ack",{"subscription_id":key,"delivery_id":did,"stage":"delivered"},ctx)
    with closing(park(2,d,sub,30000)) as r1, closing(park(3,other,sub2,30000)) as r2:
        c.waiters(2)
        before = c.status()["polling"]["sqlite"]["topic_logical_page_reads"]
        publish(c,"other","unrelated")
        assert c.status()["polling"]["sqlite"]["topic_logical_page_reads"] == before
        out = publish(c,"test","shared",idempotency_key="first")
        p1,p2 = result(r1)["items"], result(r2)["items"]
        assert len(p1)==len(p2)==1
        a,b = p1[0]["delivery_id"],p2[0]["delivery_id"]
        assert a != b and {a,b} == {v["delivery_id"] for v in out["deliveries"]}
    ack(2,d,sub,a)
    with closing(park(3,other,sub2,50)) as conn:
        assert result(conn)["items"][0]["delivery_id"] == b
    ack(3,other,sub2,b)
    with closing(park(2,d,sub,450)) as conn:
        c.waiters(1)
        with closing(c.begin(0,"topics.publish",{"topic":"test","payload":"changed","payload_type":"text","idempotency_key":"first"},sender)) as bad:
            result(bad,"idempotency_conflict")
        publish(external,"test","expired",ttl_ms=25)
        assert result(conn)["items"] == []
    with closing(park(2,d,sub,30000)) as conn:
        c.waiters(1)
        d = resume(c,2,d)
        result(conn,"stale_incarnation")
    with closing(park(2,d,sub,400)) as conn:
        c.waiters(1)
        publish(external,"test","missed")
        assert result(conn)["items"][0]["payload"] == "missed"
    other = resume(c,3,other)
    with closing(park(3,other,sub2,100)) as conn:
        result(conn,"stale_incarnation")
    sub3 = c.call(2,"topics.subscribe",{"topic":"other"},d)["subscription_id"]
    with closing(park(2,d,sub3,30000)) as conn:
        c.waiters(1)
        c.call(2,"topics.unsubscribe",{"subscription_id":sub3},d)
        result(conn,"not_found")
    print("sqlite: 30s empty topic=2 reads; scoped fanout, independent ACK, expiry, durable rebind, ephemeral rejection and unsubscribe passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, required=True)
    parser.add_argument("--case", choices=["admission","sqlite","postgres"], default="admission")
    opts = parser.parse_args()
    with ExitStack() as stack:
        core = Core(stack, opts.bin_dir.resolve(), postgres=opts.case=="postgres")
        if opts.case=="admission":
            admission(core)
        else:
            canonical(core, stack, opts.case)

"""PUB-01 through PUB-06, independently through native hosts and Core roles."""

import time
from uuid import uuid4


TOPIC = "lab/updates"
CONTROL = "lab/control"
ROLES = {"P1": "D1", "O1": "D2", "H1": "D3", "P2": "D4", "O2": "D5", "H2": "D6"}


class Run:
    def __init__(self, lab, direct):
        self.lab = lab
        self.direct = direct
        self.run = uuid4().hex
        self.n = 0

    def actor(self, role):
        return self.lab.direct(ROLES[role]) if self.direct else self.lab.hosts[role]

    def call(self, role, action, **args):
        if self.direct:
            return self.actor(role).call(action, args)
        return self.lab.call(role, action, args)

    def ok(self, role, action, **args):
        result = self.call(role, action, **args)
        assert isinstance(result, dict) and not result.get("code"), action
        return result

    def sub(self, role, topic=TOPIC, mode="durable"):
        r = self.ok(role, "topics.subscribe", topic=topic, mode=mode)
        assert r["active"] is True and r["topic"] == topic and r["mode"] == mode
        return r

    def pub(self, role, value, topic=TOPIC, fanout=None):
        self.n += 1
        r = self.ok(role, "topics.publish", topic=topic, payload_type="json",
                    payload={"run": self.run, "value": value}, idempotency_key=f"{self.run}-{self.n}")
        assert len(r["deliveries"]) == r["fanout_count"]
        assert len({d["delivery_id"] for d in r["deliveries"]}) == r["fanout_count"]
        if fanout is not None:
            assert r["fanout_count"] == fanout, "fanout"
        return r

    def read(self, role, sub):
        items, cursors = [], set()
        args = {"subscription_id": sub["subscription_id"], "limit": 50}
        while True:
            page = self.ok(role, "topics.read", **args)
            items.extend(page["items"])
            if not page["has_more"]:
                break
            cursor = page["next_cursor"]
            assert cursor and cursor not in cursors, "pagination"
            cursors.add(cursor)
            args["cursor"] = cursor
        assert len({x["delivery_id"] for x in items}) == len(items), "duplicate_delivery"
        return items

    def expect(self, role, sub, pubs):
        items = self.read(role, sub)
        assert [x["message_id"] for x in items] == [p["message_id"] for p, _ in pubs], "message_order"
        for item, (pub, value) in zip(items, pubs):
            assert item["payload"] == {"run": self.run, "value": value}
            assert item["delivery_id"] in {d["delivery_id"] for d in pub["deliveries"]}
        assert [x["sequence"] for x in items] == sorted(x["sequence"] for x in items)
        return items

    def ack(self, role, sub, item):
        r = self.ok(role, "topics.ack", subscription_id=sub["subscription_id"],
                    delivery_id=item["delivery_id"], stage="delivered")
        assert r["delivery_id"] == item["delivery_id"] and r["stage"] == "delivered"
        return r["cursor_sequence"]

    def unsub(self, role, sub):
        r = self.ok(role, "topics.unsubscribe", subscription_id=sub["subscription_id"])
        assert r["subscription_id"] == sub["subscription_id"] and r["active"] is False

    def cursor(self, sub):
        row = self.lab.db.execute("SELECT cursor_delivery_id FROM subscriptions WHERE subscription_key=?",
                                  (sub["subscription_id"],)).fetchone()
        assert row is not None, "missing_subscription"
        return row[0]


def both(lab, scenario):
    return {"host": scenario(Run(lab, False)), "core_control": scenario(Run(lab, True))}


def _109(r):
    roles = ("P1", "O1", "H1", "P2", "O2")
    subs = {a: r.sub(a) for a in roles}
    assert len({s["subscription_id"] for s in subs.values()}) == 5
    pub = r.pub("H2", "one", fanout=5)
    got = {a: r.expect(a, subs[a], [(pub, "one")])[0] for a in roles}
    assert {v["delivery_id"] for v in got.values()} == {v["delivery_id"] for v in pub["deliveries"]}
    evidence = {}
    for a in roles:
        cursor = r.ack(a, subs[a], got[a])
        assert cursor == got[a]["sequence"] and not r.read(a, subs[a])
        evidence[a] = {"subscription": a + "-sub", "delivery": a + "-delivery", "sequence": got[a]["sequence"], "ack_cursor": cursor}
        r.unsub(a, subs[a])
    return {"publisher": "H2", "message": "m1", "fanout": pub["fanout_count"], "subscribers": evidence, "unsubscribed": 5}


def _110(r):
    subs = {a: r.sub(a) for a in ("P1", "O2")}
    pubs = [(r.pub("H1", v, fanout=2), v) for v in ("one", "two", "three")]
    items = {a: r.expect(a, subs[a], pubs) for a in subs}
    assert not ({x["delivery_id"] for x in items["P1"]} & {x["delivery_id"] for x in items["O2"]})
    p, o = items["P1"], items["O2"]
    o_before = r.cursor(subs["O2"])
    c2 = r.ack("P1", subs["P1"], p[1])
    assert c2 == subs["P1"]["cursor_sequence"]
    c1 = r.ack("P1", subs["P1"], p[0])
    assert c1 == p[1]["sequence"] and r.ack("P1", subs["P1"], p[0]) == c1
    c3 = r.ack("P1", subs["P1"], p[2])
    assert c3 == p[2]["sequence"] and not r.read("P1", subs["P1"])
    o_after = r.cursor(subs["O2"])
    assert o_before == o_after == subs["O2"]["cursor_sequence"]
    assert [i["delivery_id"] for i in r.read("O2", subs["O2"])] == [i["delivery_id"] for i in o]
    oc = [r.ack("O2", subs["O2"], x) for x in o]
    assert oc == [x["sequence"] for x in o] and not r.read("O2", subs["O2"])
    for a in subs:
        r.unsub(a, subs[a])
    return {"messages": ["m1", "m2", "m3"], "fanout": [p[0]["fanout_count"] for p in pubs],
            "P1_sequences": [x["sequence"] for x in p], "O2_sequences": [x["sequence"] for x in o],
            "P1_ack_cursors": [c2, c1, c1, c3], "O2_ack_cursors": oc, "O2_pending_during_P1_ack": 3,
            "O2_cursor_before_P1_ack": o_before, "O2_cursor_after_P1_ack": o_after}


def _expiry(r):
    actor = r.actor("P1")
    session = actor.session_id if r.direct else r.lab.ids["P1"]
    if r.direct:
        result = actor.call("sessions.heartbeat", {"presence_ttl_ms": 200})
        assert not result.get("code"), "heartbeat"
    else:
        actor.suspend()
    row = r.lab.db.execute("SELECT incarnation, status, expires_at, last_heartbeat_at FROM sessions WHERE session_key=?", (session,)).fetchone()
    assert row and row["status"] == "ONLINE"
    delay = max(0, (row["expires_at"] - time.time_ns() // 1000000) / 1000) + 0.1
    assert delay <= 70, "presence_ttl_out_of_bounds"
    time.sleep(delay)
    current = r.lab.db.execute("SELECT incarnation, status, expires_at, last_heartbeat_at FROM sessions WHERE session_key=?", (session,)).fetchone()
    assert current["incarnation"] == row["incarnation"] and current["expires_at"] == row["expires_at"]
    assert current["last_heartbeat_at"] == row["last_heartbeat_at"] and time.time_ns() // 1000000 > current["expires_at"]
    return row


def _111(r):
    durable, ephemeral = r.sub("P1"), r.sub("P1", mode="ephemeral")
    before = r.pub("O2", "before", fanout=2)
    d0 = r.expect("P1", durable, [(before, "before")])[0]
    e0 = r.expect("P1", ephemeral, [(before, "before")])[0]
    assert d0["delivery_id"] != e0["delivery_id"]
    initial_ack = r.ack("P1", durable, d0)
    assert initial_ack == d0["sequence"]
    persisted_before = r.cursor(durable)
    assert persisted_before == initial_ack
    try:
        row = _expiry(r)
        offline = r.pub("O2", "offline", fanout=1)
        states = [r.lab.db.execute("SELECT active FROM subscriptions WHERE subscription_key=?",
                                   (sub["subscription_id"],)).fetchone()[0] for sub in (durable, ephemeral)]
        assert states == [1, 0], "offline_subscription_states"
    finally:
        if not r.direct and r.actor("P1").suspended:
            r.actor("P1").resume()
    actor = r.actor("P1")
    if r.direct:
        binding = actor.resume()
        assert binding["session_id"] == actor.session_id and binding["incarnation"] > row["incarnation"]
        stale = actor.call("topics.read", {"subscription_id": durable["subscription_id"]}, incarnation=row["incarnation"])
        assert stale.get("code") == "stale_incarnation", "stale_incarnation"
    else:
        actor.reconnect()
    now = r.lab.db.execute("SELECT incarnation FROM sessions WHERE session_key=?", (actor.session_id if r.direct else r.lab.ids["P1"],)).fetchone()
    assert now and now["incarnation"] > row["incarnation"], "generation"
    persisted_after = r.cursor(durable)
    assert persisted_after == persisted_before, "durable_cursor_changed_on_resume"
    d1 = r.expect("P1", durable, [(offline, "offline")])[0]
    assert d1["sequence"] > initial_ack
    assert r.ack("P1", durable, d1) == d1["sequence"] and not r.read("P1", durable)
    expired = r.call("P1", "topics.read", subscription_id=ephemeral["subscription_id"])
    assert expired.get("code"), "old_ephemeral_resumed"
    fresh = r.sub("P1", mode="ephemeral")
    assert fresh["subscription_id"] != ephemeral["subscription_id"]
    after = r.pub("O2", "after", fanout=2)
    d2 = r.expect("P1", durable, [(after, "after")])[0]
    e2 = r.expect("P1", fresh, [(after, "after")])[0]
    assert d2["delivery_id"] != e2["delivery_id"]
    dc, ec = r.ack("P1", durable, d2), r.ack("P1", fresh, e2)
    assert dc == d2["sequence"] and ec == e2["sequence"]
    r.unsub("P1", durable)
    r.unsub("P1", fresh)
    return {"generation_before": row["incarnation"], "generation_after": now["incarnation"],
            "presence_expired": True, "heartbeat_unchanged": True, "fanout": [2, offline["fanout_count"], after["fanout_count"]],
            "offline_durable_active": bool(states[0]), "offline_ephemeral_active": bool(states[1]),
            "durable_persisted_cursor_before_resume": persisted_before, "durable_persisted_cursor_after_resume": persisted_after,
            "durable_ack_cursors": [initial_ack, d1["sequence"], dc], "ephemeral_new_ack_cursor": ec,
            "old_ephemeral_error": expired["code"], "stale_control": "stale_incarnation" if r.direct else "not_applicable"}


def _112(r):
    p, o = r.sub("P1"), r.sub("O2", CONTROL)
    u1, c1 = r.pub("H2", "u1", fanout=1), r.pub("H2", "c1", CONTROL, 1)
    pi, oi = r.expect("P1", p, [(u1, "u1")])[0], r.expect("O2", o, [(c1, "c1")])[0]
    assert r.ack("P1", p, pi) == pi["sequence"] and r.ack("O2", o, oi) == oi["sequence"]
    r.unsub("P1", p)
    p2 = r.sub("P1", CONTROL)
    assert not r.read("P1", p2)
    u2, c2 = r.pub("H2", "u2", fanout=0), r.pub("H2", "c2", CONTROL, 2)
    results = {}
    for role, sub in (("P1", p2), ("O2", o)):
        item = r.expect(role, sub, [(c2, "c2")])[0]
        assert r.ack(role, sub, item) == item["sequence"]
        results[role] = {"sequence": item["sequence"], "cursor": item["sequence"]}
        r.unsub(role, sub)
    return {"fanout": [u1["fanout_count"], c1["fanout_count"], u2["fanout_count"], c2["fanout_count"]],
            "new_subscription_replay_count": 0, "control_receivers": results}


def _counts(lab):
    return tuple(lab.db.execute("SELECT COUNT(*) FROM " + table).fetchone()[0] for table in ("subscriptions", "messages", "deliveries"))


def _113(r):
    sub = r.sub("P1")
    pub = r.pub("H2", "probe", fanout=1)
    item = r.expect("P1", sub, [(pub, "probe")])[0]
    before = _counts(r.lab)
    cursor_before = r.cursor(sub)
    read = r.call("O1", "topics.read", subscription_id=sub["subscription_id"])
    ack = r.call("O1", "topics.ack", subscription_id=sub["subscription_id"], delivery_id=item["delivery_id"], stage="delivered")
    assert read.get("code") == ack.get("code") == "not_found", "ownership_denial"
    cursor_after_ownership = r.cursor(sub)
    assert cursor_before == cursor_after_ownership and _counts(r.lab) == before and r.expect("P1", sub, [(pub, "probe")])[0] == item
    scope_denials = []
    if r.direct:
        actor = r.actor("P1")
        scope = {"workspace": r.lab.workspace, "profile": r.lab.other_profile}
        for action, args in (("topics.subscribe", {"topic": TOPIC, "mode": "durable"}),
                             ("topics.publish", {"topic": TOPIC, "payload_type": "json", "payload": {"run": r.run}, "idempotency_key": r.run + "-denied"})):
            result = actor.call(action, args, scope=scope)
            assert result.get("code") == "forbidden", "scope_denial"
            scope_denials.append(result["code"])
        assert _counts(r.lab) == before and r.expect("P1", sub, [(pub, "probe")])[0] == item
    cursor_after_scope = r.cursor(sub)
    assert cursor_before == cursor_after_scope
    cursor = r.ack("P1", sub, item)
    assert cursor == item["sequence"] and not r.read("P1", sub)
    r.unsub("P1", sub)
    return {"fanout": pub["fanout_count"], "ownership_errors": [read["code"], ack["code"]],
            "scope_errors": scope_denials, "counts_unchanged": True, "pending_preserved": True,
            "cursor_before": cursor_before, "cursor_after_ownership": cursor_after_ownership, "cursor_after_scope": cursor_after_scope,
            "owner_ack_cursor": cursor}


def _114(r):
    p, o = r.sub("P1"), r.sub("O1")
    s, t = r.pub("H2", "S", fanout=1), r.pub("P2", "T", fanout=1)
    assert s["message_id"] != t["message_id"]
    pi, oi = r.expect("P1", p, [(s, "S")])[0], r.expect("O1", o, [(t, "T")])[0]
    assert pi["delivery_id"] != oi["delivery_id"]
    pc, oc = r.ack("P1", p, pi), r.ack("O1", o, oi)
    assert pc == pi["sequence"] and oc == oi["sequence"]
    assert not r.read("P1", p) and not r.read("O1", o)
    r.unsub("P1", p)
    r.unsub("O1", o)
    return {"scopes": {"S": {"publisher": "H2", "subscriber": "P1", "message": "S-message", "fanout": s["fanout_count"], "ack_cursor": pc},
                       "T": {"publisher": "P2", "subscriber": "O1", "message": "T-message", "fanout": t["fanout_count"], "ack_cursor": oc}},
            "cross_scope_deliveries": 0}


def case_109(lab):
    # Six native sessions have registered and discovered their peers; none has called a topic action.
    assert _counts(lab) == (0, 0, 0), "unexpected_subscription_message_or_delivery_at_startup"
    return both(lab, _109)

def case_110(lab): return both(lab, _110)
def case_111(lab): return both(lab, _111)
def case_112(lab): return both(lab, _112)
def case_113(lab): return both(lab, _113)
def case_114(lab): return both(lab, _114)

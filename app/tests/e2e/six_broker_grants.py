"""Exact scopes and action/resource grants for the disposable six-host cases."""

HOSTS = ("P1", "O1", "H1", "P2", "O2", "H2")
KINDS = {"H": "hermes", "O": "omp", "P": "pi"}
COUNTERPART = dict(zip(("D1", "D2", "D3", "D4", "D5", "D6"), HOSTS))
DIRECT = {102: ("D",), 106: ("D",), 107: ("D", "D-worker")}
RELATION = {
    "inbox": ("session", "own_session"),
    "send": ("session", "scope_recipient"),
    "ask": ("session", "scope_recipient"),
    "reply": ("request", "rpc_party"),
    "status": ("request", "rpc_party"),
    "sessions.heartbeat": ("session", "own_session"),
    "sessions.close": ("session", "own_session"),
    "messages.read": ("session", "own_session"),
    "messages.ack": ("delivery", "own_delivery"),
    "messages.status": ("message", "sent_message"),
    "rpc.lookup": ("session", "rpc_requester"),
    "rpc.request": ("session", "rpc_requester"),
    "rpc.status": ("request", "rpc_party"),
    "rpc.report": ("request", "rpc_target"),
    **{f"topics.{op}": ("subscription", "own_subscription") for op in ("read", "ack", "unsubscribe")},
}


def direct_roles(case):
    return tuple(COUNTERPART) if 109 <= case <= 114 else DIRECT.get(case, ())


def profile_for(case, alias):
    role = COUNTERPART.get(alias, alias)
    # IPC-03 requires P2 to be H1's *only* discoverable peer; park the
    # background sessions with O1 rather than weakening list authorization.
    other = (case == 100 and role in HOSTS and role not in ("H1", "P2")
             or case == 114 and role in ("O1", "P2"))
    return "other" if other else "roundtrip"


def _topic_roles(case):
    # Each group is (subscribers, publishers, topic).
    return {
        109: [(HOSTS[:5], ("H2",), "lab/updates")],
        110: [(("P1", "O2"), ("H1",), "lab/updates")],
        111: [(("P1",), ("O2",), "lab/updates")],
        112: [(("P1",), ("H2",), "lab/updates"), (("O2", "P1"), ("H2",), "lab/control")],
        113: [(("P1",), ("H2",), "lab/updates")],
        114: [(("P1", "O1"), ("H2", "P2"), "lab/updates")],
        115: [(("P1", "H1"), ("O2",), "lab/updates")],
    }.get(case, ())


def grants(case, alias, scope):
    if alias == "catalog":
        return [{"scope": scope, "discover": ["mayhem", "mayhem_ops"], "invoke": []}]
    role = COUNTERPART.get(alias, alias)
    native = alias in HOSTS
    actions = {"sessions.register", "sessions.close"}
    if native:
        # Discovery, lifecycle and receiver are active before scenario actions.
        actions.update(("list", "sessions.heartbeat", "inbox", "messages.ack"))
        if alias.startswith("H"):
            actions.add("messages.read")
    senders = {
        98: HOSTS, 99: ("O1", "P2"), 100: ("H1",), 101: ("P1", "H2"),
        102: ("D", "H1"), 115: ("P1", "H2", "P2", "O1"),
    }.get(case, ())
    if alias in senders:
        actions.add("send")
        if native and not alias.startswith("P"):
            actions.add("messages.status")
    askers = {103: HOSTS, 104: HOSTS, 105: HOSTS, 106: ("D",),
              108: ("P1",), 115: ("O2",)}.get(case, ())
    responders = {103: HOSTS, 104: HOSTS, 105: HOSTS, 106: ("H1",),
                  108: ("O1", "H2"), 115: ("H2",)}.get(case, ())
    if alias in askers:
        actions.update(("ask", "status", "rpc.lookup"))
    if alias in responders:
        actions.update(("reply", "status"))
    if case == 107:
        if alias == "D":
            actions.update(("rpc.request", "rpc.status"))
        if alias == "D-worker":
            actions.update(("messages.read", "inbox", "rpc.report", "rpc.status"))
    if case == 111 and role == "P1":
        actions.add("sessions.heartbeat")
    topics = []
    for subs, pubs, topic in _topic_roles(case):
        if role in subs:
            topics.append(("topics.subscribe", topic))
            actions.update(("topics.read", "topics.ack", "topics.unsubscribe"))
        if role in pubs or (case == 113 and alias == "D1"):
            topics.append(("topics.publish", topic))
    if case == 113 and role == "O1":
        actions.update(("topics.read", "topics.ack"))

    def entry(action, resource=None):
        e = {"tool": "mayhem_ops" if "." in action else "mayhem", "action": action}
        if resource:
            e["resource"] = resource
        return e

    invoke = []
    for action in sorted(actions):
        relation = RELATION.get(action)
        invoke.append(entry(action, {"kind": relation[0], "relation": relation[1]} if relation else None))
    invoke.extend(entry(action, {"kind": "topic", "id": topic}) for action, topic in topics)
    return [{"scope": scope, "discover": ["mayhem", "mayhem_ops"], "invoke": invoke}]

"""GraphQL CRUD regression against an isolated set of six related rows."""

import json
import time
import uuid


MODELS = (
    ("workspace", "workspaces", "workspaceKey"),
    ("session", "sessions", "sessionKey"),
    ("message", "messages", "messageKey"),
    ("delivery", "deliveries", "deliveryKey"),
    ("subscription", "subscriptions", "subscriptionKey"),
    ("resource", "resources", "resourceKey"),
)


def quoted(value):
    return json.dumps(value)


def rows(client, plural, fields):
    # The shared database may contain other fixtures; scan rather than assuming ID 1.
    offset = 0
    while True:
        page = client.data(f"{{ {plural}(limit: 100, offset: {offset}) {{ {fields} }} }}")[plural]
        yield from page
        if len(page) < 100:
            return
        offset += len(page)


def run(client):
    prefix = "matrix-" + uuid.uuid4().hex
    ids = {}
    versions = {}
    start_ms = time.time_ns() // 1_000_000
    timestamp_fields = "id version createdAt updatedAt"

    def create(model, input_text, extra=""):
        name = "create" + model.capitalize()
        obj = client.data(f"mutation {{ {name}(input: {{{input_text}}}) {{ {timestamp_fields} {extra} }} }}")[name]
        ids[model] = obj["id"]
        versions[model] = int(obj["version"])
        assert versions[model] > 0, obj
        now_ms = time.time_ns() // 1_000_000
        for field in ("createdAt", "updatedAt"):
            value = obj[field]
            assert isinstance(value, str) and value.isdigit() and len(value) >= 10, obj
            assert start_ms - 5000 <= int(value) <= now_ms + 5000, obj
        assert obj["createdAt"] == obj["updatedAt"], obj
        return obj

    def read(model, fields):
        return client.data(f'{{ {model}(id: {quoted(ids[model])}) {{ {fields} }} }}')[model]

    def update(model, input_text, fields):
        name = "update" + model.capitalize()
        obj = client.data(f'mutation {{ {name}(id: {quoted(ids[model])}, input: {{{input_text}}}) {{ version updatedAt {fields} }} }}')[name]
        version = int(obj["version"])
        assert version > versions[model], (model, versions[model], obj)
        versions[model] = version
        now_ms = time.time_ns() // 1_000_000
        assert isinstance(obj["updatedAt"], str) and obj["updatedAt"].isdigit()
        assert len(obj["updatedAt"]) >= 10 and start_ms - 5000 <= int(obj["updatedAt"]) <= now_ms + 5000, obj
        return obj

    try:
        create("workspace", f'workspaceKey: {quoted(prefix + "-w")}, displayName: "original", cwd: "/tmp"')
        w = quoted(ids["workspace"])
        create("session", f'sessionKey: {quoted(prefix + "-s")}, principal: "p", refWorkspaceId: {w}, profile: "p", hostKind: "OMP", displayName: "session", capabilities: ["send"], incarnation: "9007199254740993", status: "ONLINE", lastHeartbeatAt: "1700000000000", expiresAt: "1700000001000"')
        s = quoted(ids["session"])
        create("message", f'messageKey: {quoted(prefix + "-m")}, refWorkspaceId: {w}, profile: "p", refSenderSessionId: {s}, senderIncarnation: "1", deliveryType: "DIRECT", refTargetSessionId: {s}, messageKind: "STANDARD", operation: "send", payloadType: "json", payload: {{nested: [1, null]}}, acceptedAt: "1700000000000", expiresAt: "1700000001000", resultJsonNull: true')
        m = quoted(ids["message"])
        create("delivery", f'deliveryKey: {quoted(prefix + "-d")}, refMessageId: {m}, refRecipientSessionId: {s}, recipientIncarnation: "1", stream: "inbox", expiresAt: "1700000001000", nextRetryAt: "9007199254740993", receiptHistory: []')
        create("subscription", f'subscriptionKey: {quoted(prefix + "-sub")}, refWorkspaceId: {w}, refSessionId: {s}, profile: "p", topic: "t", incarnation: "1", mode: "DURABLE", subscribedAt: "1700000000000"')
        create("resource", f'refWorkspaceId: {w}, profile: "p", resourceKey: {quoted(prefix + "-r")}, valueJsonNull: true')

        for model, plural, key_field in MODELS:
            one = read(model, f"id {key_field} version createdAt updatedAt")
            assert one["id"] == ids[model] and one[key_field].startswith(prefix), one
            assert int(one["version"]) == versions[model], one
            assert any(row == one for row in rows(client, plural, f"id {key_field} version createdAt updatedAt")), model

        assert read("message", "result resultPresent") == {"result": None, "resultPresent": True}
        assert read("resource", "value valuePresent") == {"value": None, "valuePresent": True}
        times = read("session", "lastHeartbeatAt expiresAt")
        assert times == {"lastHeartbeatAt": "1700000000000", "expiresAt": "1700000001000"}, times
        times = read("message", "acceptedAt expiresAt")
        assert times == {"acceptedAt": "1700000000000", "expiresAt": "1700000001000"}, times

        ws = update("workspace", 'displayName: null', "displayName cwd")
        assert ws["displayName"] is None and ws["cwd"] == "/tmp", ws
        session = update("session", 'displayName: null, incarnation: "9007199254740993"', "displayName incarnation")
        assert session["displayName"] is None and session["incarnation"] == "9007199254740993", session
        msg = update("message", 'result: null, topic: "topic"', "result resultPresent topic")
        assert msg["result"] is None and msg["resultPresent"] is False and msg["topic"] == "topic", msg
        delivery = update("delivery", 'attempt: 2', "attempt nextRetryAt")
        assert delivery["attempt"] == 2 and delivery["nextRetryAt"] == "9007199254740993", delivery
        sub = update("subscription", f'cursorDeliveryId: {quoted(ids["delivery"])}, active: false', "cursorDeliveryId active")
        assert sub["cursorDeliveryId"] == ids["delivery"] and sub["active"] is False, sub
        resource = update("resource", 'value: null', "value valuePresent")
        assert resource["value"] is None and resource["valuePresent"] is False, resource

        for model, field, flag in (("message", "result", "resultPresent"), ("resource", "value", "valuePresent")):
            selection = f"{field} {flag}"
            for input_text, expected, present in (
                (f'{field}: {{nested: [1, null]}}', {"nested": [1, None]}, True),
                ("", {"nested": [1, None]}, True),
                (f'{field}JsonNull: true', None, True),
                ("", None, True),
                (f'{field}: null', None, False),
            ):
                result = update(model, input_text, selection)
                assert result[field] == expected and result[flag] is present, result
                current = read(model, selection + " version")
                assert current[field] == expected and current[flag] is present and int(current["version"]) == versions[model], current

            # Both explicit null and a non-null value conflict with the flag.
            for value in ("null", "{nested: [1, null]}"):
                before = read(model, selection + " version")
                name = "update" + model.capitalize()
                errors = client.errors(f'mutation {{ {name}(id: {quoted(ids[model])}, input: {{{field}: {value}, {field}JsonNull: true}}) {{ id }} }}')
                assert any(e.get("message") == "JSON null flag cannot be combined with a value" for e in errors), errors
                assert read(model, selection + " version") == before, model

        cleared = update("delivery", 'nextRetryAt: null', "nextRetryAt attempt")
        assert cleared["nextRetryAt"] is None and cleared["attempt"] == 2, cleared

        # A valid but absent workspace ID reaches the database FK constraint.
        bad_key = prefix + "-bad-fk"
        errors = client.errors(f'mutation {{ createSession(input: {{sessionKey: {quoted(bad_key)}, principal: "p", refWorkspaceId: "9223372036854775807", profile: "p", hostKind: "OMP", capabilities: [], incarnation: "1", status: "ONLINE", lastHeartbeatAt: "1700000000000", expiresAt: "1700000001000"}}) {{ id }} }}')
        assert any("FOREIGN KEY" in e.get("message", "").upper() for e in errors), errors
        assert all(row["sessionKey"] != bad_key for row in rows(client, "sessions", "id sessionKey"))

        for model, _, _ in reversed(MODELS):
            name = "delete" + model.capitalize()
            query = f'mutation {{ {name}(id: {quoted(ids[model])}) }}'
            assert client.data(query)[name] is True, model
            assert read(model, "id") is None, model
            assert client.data(query)[name] is False, model
            del ids[model]
    finally:
        # Leave unrelated fixtures alone even if an assertion fails partway through.
        for model, _, _ in reversed(MODELS):
            if model in ids:
                name = "delete" + model.capitalize()
                client.data(f'mutation {{ {name}(id: {quoted(ids[model])}) }}')

    return {"models": [model for model, _, _ in MODELS], "cases": "crud, nullable JSON, conflict atomicity, foreign key, timestamps"}

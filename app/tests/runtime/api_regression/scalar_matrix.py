"""Pagination, scalar precision and schema exposure over the dev HTTP API."""

import json
import uuid


MODELS = ("workspace", "session", "message", "delivery", "subscription", "resource")
MAX_ID = "9223372036854775807"
WIDE = "9007199254740993"


def expect_error(client, query, text, variables=None):
    errors = client.errors(query, variables)
    assert any(text in error.get("message", "") for error in errors), errors


def run(client):
    prefix = "scalar-" + uuid.uuid4().hex
    workspace_ids = []
    session_id = None
    subscription_id = None
    try:
        # All fixtures and observations go through GraphQL, never the underlying DB.
        for index in range(101):
            key = json.dumps(f"{prefix}-{index}")
            row = client.data(f"mutation {{ createWorkspace(input: {{workspaceKey: {key}}}) {{ id }} }}")
            workspace_ids.append(row["createWorkspace"]["id"])

        def page(args=""):
            return client.data(f"{{ workspaces{args} {{ id }} }}")["workspaces"]

        # Build the expected ordered sequence independently of default pagination.
        all_rows = []
        while True:
            batch = page(f"(limit: 100, offset: {len(all_rows)})")
            all_rows.extend(batch)
            if len(batch) < 100:
                break
        ids = [row["id"] for row in all_rows]
        assert len(ids) >= 101 and len(ids) == len(set(ids))
        assert ids == sorted(ids, key=int)
        assert set(workspace_ids).issubset(ids)
        assert page() == all_rows[:20]
        assert page("(offset: 0)") == all_rows[:20]
        assert page("(limit: 1)") == all_rows[:1]
        assert len(page("(limit: 100)")) == 100
        assert page("(limit: 100)") == all_rows[:100]
        assert page("(limit: 20, offset: 7)") == all_rows[7:27]
        assert page(f"(offset: {len(all_rows)})") == []
        for args, message in (("limit: 0", "limit must be between 1 and 100"),
                              ("limit: 101", "limit must be between 1 and 100"),
                              ("offset: -1", "offset must be nonnegative")):
            expect_error(client, f"{{ workspaces({args}) {{ id }} }}", message)

        # Identical shared resolver controls across all six model queries.
        for model in MODELS:
            query = f"query($id: ID!) {{ {model}(id: $id) {{ id }} }}"
            assert client.data(query, {"id": MAX_ID}) == {model: None}
            for bad in ("0", "-1", "9223372036854775808", "abc", ""):
                expect_error(client, query, "id must be a positive i64", {"id": bad})
        assert client.data("query($id: ID!) { workspace(id: $id) { id } }",
                           {"id": workspace_ids[0]}) == {"workspace": {"id": workspace_ids[0]}}

        # Session incarnation is an i64 StringNumber and can be written through HTTP.
        create = """mutation($key: String!, $workspace: ID!, $value: StringNumber!) {
          createSession(input: {sessionKey: $key, principal: "p", refWorkspaceId: $workspace,
            profile: "p", hostKind: "OMP", capabilities: [], incarnation: $value,
            status: "ONLINE", lastHeartbeatAt: "1", expiresAt: "2"}) { id incarnation }
        }"""
        session = client.data(create, {"key": prefix + "-session", "workspace": workspace_ids[0],
                                       "value": "55"})["createSession"]
        session_id = session["id"]
        assert session["incarnation"] == "55"
        update = """mutation($id: ID!, $value: StringNumber!) {
          updateSession(id: $id, input: {incarnation: $value}) { id incarnation }
        }"""
        for value in (WIDE, MAX_ID):
            assert client.data(update, {"id": session_id, "value": value})["updateSession"] == {
                "id": session_id, "incarnation": value}
            assert client.data("query($id: ID!) { session(id: $id) { id incarnation } }",
                               {"id": session_id})["session"] == {"id": session_id, "incarnation": value}

        # The PK is generated; cursorDeliveryId is a writable GraphQL ID stored as i64.
        sub = client.data("""mutation($key:String!, $ws:ID!, $session:ID!, $cursor:ID!) {
          createSubscription(input:{subscriptionKey:$key, refWorkspaceId:$ws, refSessionId:$session,
            profile:"p", topic:"t", incarnation:"1", mode:"DURABLE", subscribedAt:"1",
            cursorDeliveryId:$cursor}) { id cursorDeliveryId }
        }""", {"key": prefix + "-sub", "ws": workspace_ids[0], "session": session_id,
               "cursor": WIDE})["createSubscription"]
        subscription_id = sub["id"]
        assert sub["cursorDeliveryId"] == WIDE
        assert client.data("query($id:ID!) { subscription(id:$id) { cursorDeliveryId } }",
                           {"id": subscription_id}) == {"subscription": {"cursorDeliveryId": WIDE}}

        # Inspect the owning types and independently attempt direct selections.
        for model, typename, field in (("session", "Session", "resumeSecretDigest"),
                                       ("message", "Message", "semanticDigest"),
                                       ("message", "Message", "claimProofDigest")):
            schema = client.data("query($name: String!) { __type(name: $name) { name fields { name } } }",
                                 {"name": typename})["__type"]
            assert schema and schema["name"] == typename
            assert field not in {entry["name"] for entry in schema["fields"]}
            expect_error(client, f'{{ {model}(id: "1") {{ id {field} }} }}', field)
        expect_error(client, '{ workspace(id: "1") { id definitelyUnknownField } }',
                     "definitelyUnknownField")
    finally:
        if subscription_id is not None:
            client.data('mutation($id: ID!) { deleteSubscription(id: $id) }', {"id": subscription_id})
        if session_id is not None:
            client.data('mutation($id: ID!) { deleteSession(id: $id) }', {"id": session_id})
        for workspace_id in reversed(workspace_ids):
            client.data('mutation($id: ID!) { deleteWorkspace(id: $id) }', {"id": workspace_id})

    return {"workspace_fixtures": 101, "pagination": "default, bounds, offsets and ascending order",
            "id_controls": list(MODELS), "wide_string_number": ["55", WIDE, MAX_ID],
            "digest_fields": 3, "unknown_field": "rejected", "wide_graphql_id": WIDE}

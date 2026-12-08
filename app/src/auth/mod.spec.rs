use super::{Credentials, Resource};
use axum::http::{HeaderMap, HeaderValue, header::AUTHORIZATION};
use mayhem_broker::{WorkspaceKey, caller::Scope};
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

const TOKEN: &str = "fixture-token-alpha";
const OTHER_TOKEN: &str = "fixture-token-beta";
static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);

struct Fixture {
    directory: PathBuf,
    path: PathBuf,
}

impl Fixture {
    fn new(contents: &str) -> Self {
        let directory = loop {
            let n = NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed);
            let candidate =
                std::env::temp_dir().join(format!("mayhem-auth-{}-{n}", std::process::id()));
            match fs::create_dir(&candidate) {
                Ok(()) => break candidate,
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("cannot create fixture directory: {error}"),
            }
        };
        let fixture = Self {
            path: directory.join("credentials.json"),
            directory,
        };
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&fixture.path).expect("create private fixture");
        file.write_all(contents.as_bytes()).expect("write fixture");
        fixture
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

fn document() -> Value {
    json!({"credentials": [{
        "token": TOKEN,
        "principal": "alice",
        "grants": [{
            "scope": {"workspace": "work", "profile": "default"},
            "discover": ["mayhem"],
            "invoke": [
                {"tool": "mayhem", "action": "send", "resource": {"kind": "session", "id": "target"}},
                {"tool": "mayhem", "action": "list"}
            ]
        }]
    }]})
}

fn load(document: &Value) -> Credentials {
    let fixture = Fixture::new(&document.to_string());
    Credentials::load(&fixture.path).unwrap_or_else(|_| panic!("valid credentials rejected"))
}

fn headers(value: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(AUTHORIZATION, HeaderValue::from_str(value).unwrap());
    headers
}

fn scope(workspace: &str, profile: &str) -> Scope {
    Scope {
        workspace: WorkspaceKey::new(workspace),
        profile: profile.to_owned(),
    }
}

#[test]
fn bearer_authentication_returns_principal_and_exact_grants() {
    let credentials = load(&document());
    let caller = credentials
        .authenticate(&headers(&format!("bEaReR {TOKEN}")))
        .expect("valid bearer credential");
    assert_eq!(caller.principal().as_str(), "alice");
    let allowed = scope("work", "default");
    assert!(caller.can_discover(&allowed, "mayhem"));
    assert!(caller.can_discover_in_any_scope("mayhem"));
    assert!(!caller.can_discover_in_any_scope("other"));
    assert!(!caller.can_discover(&scope("other", "default"), "mayhem"));
    assert!(!caller.can_discover(&scope("work", "other"), "mayhem"));
    assert!(!caller.can_discover(&allowed, "other"));

    let target = Resource {
        kind: "session",
        id: "target",
    };
    assert!(caller.can_invoke(&allowed, "mayhem", "send", Some(target)));
    assert!(!caller.can_invoke(&scope("other", "default"), "mayhem", "send", Some(target)));
    assert!(!caller.can_invoke(&scope("work", "other"), "mayhem", "send", Some(target)));
    assert!(!caller.can_invoke(&allowed, "other", "send", Some(target)));
    assert!(!caller.can_invoke(&allowed, "mayhem", "other", Some(target)));
    assert!(!caller.can_invoke(
        &allowed,
        "mayhem",
        "send",
        Some(Resource {
            kind: "other",
            id: "target"
        })
    ));
    assert!(!caller.can_invoke(
        &allowed,
        "mayhem",
        "send",
        Some(Resource {
            kind: "session",
            id: "other"
        })
    ));
    assert!(!caller.can_invoke(&allowed, "mayhem", "send", None));
    assert!(caller.can_invoke(&allowed, "mayhem", "list", None));
    assert!(!caller.can_invoke(&allowed, "mayhem", "list", Some(target)));
}

#[test]
fn discovery_and_invocation_do_not_imply_each_other() {
    let mut doc = document();
    doc["credentials"][0]["grants"] = json!([
        {"scope": {"workspace": "work", "profile": "discover"}, "discover": ["mayhem"]},
        {"scope": {"workspace": "work", "profile": "invoke"}, "invoke": [{"tool": "mayhem", "action": "list", "resource": null}]}
    ]);
    let credentials = load(&doc);
    let caller = credentials
        .authenticate(&headers(&format!("Bearer {TOKEN}")))
        .unwrap();
    let discovery = scope("work", "discover");
    let invocation = scope("work", "invoke");
    assert!(caller.can_discover(&discovery, "mayhem"));
    assert!(!caller.can_invoke(&discovery, "mayhem", "list", None));
    assert!(!caller.can_discover(&invocation, "mayhem"));
    assert!(caller.can_invoke(&invocation, "mayhem", "list", None));
}

#[test]
fn each_bearer_receives_only_its_own_grants() {
    let mut doc = document();
    doc["credentials"].as_array_mut().unwrap().push(json!({
        "token": OTHER_TOKEN,
        "principal": "bob",
        "grants": [{
            "scope": {"workspace": "work", "profile": "default"},
            "invoke": [{"tool": "mayhem", "action": "inbox"}]
        }]
    }));
    let credentials = load(&doc);
    let alice = credentials
        .authenticate(&headers(&format!("Bearer {TOKEN}")))
        .unwrap();
    let bob = credentials
        .authenticate(&headers(&format!("Bearer {OTHER_TOKEN}")))
        .unwrap();
    let shared_scope = scope("work", "default");

    assert_eq!(bob.principal().as_str(), "bob");
    assert!(alice.can_discover_in_any_scope("mayhem"));
    assert!(!bob.can_discover_in_any_scope("mayhem"));
    assert!(alice.can_invoke(&shared_scope, "mayhem", "list", None));
    assert!(!bob.can_invoke(&shared_scope, "mayhem", "list", None));
    assert!(bob.can_invoke(&shared_scope, "mayhem", "inbox", None));
    assert!(!alice.can_invoke(&shared_scope, "mayhem", "inbox", None));
}

#[test]
fn authentication_rejects_missing_malformed_unknown_and_duplicate_headers() {
    let credentials = load(&document());
    assert!(credentials.authenticate(&HeaderMap::new()).is_none());
    for value in [
        "Bearer",
        "Basic fixture-token-alpha",
        "Bearer ",
        "Bearer fixture-token-alpha extra",
        "Bearer\tfixture-token-alpha",
        "Bearer fixture-token-alpha,Bearer fixture-token-alpha",
        "Bearer fixture-token-beta",
    ] {
        assert!(
            credentials.authenticate(&headers(value)).is_none(),
            "invalid authorization accepted"
        );
    }
    let mut duplicate = headers(&format!("Bearer {TOKEN}"));
    duplicate.append(
        AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {TOKEN}")).unwrap(),
    );
    assert!(credentials.authenticate(&duplicate).is_none());
}

#[test]
fn invalid_documents_are_rejected_without_exposing_secrets() {
    let mut cases = vec![json!({"credentials": []})];
    let mut doc = document();
    doc["extra"] = json!(true);
    cases.push(doc);
    let mut doc = document();
    doc["credentials"][0]["extra"] = json!(true);
    cases.push(doc);
    let mut doc = document();
    doc["credentials"][0]["grants"][0]["extra"] = json!(true);
    cases.push(doc);
    let mut doc = document();
    doc["credentials"][0]["grants"][0]["scope"]["extra"] = json!(true);
    cases.push(doc);
    let mut doc = document();
    doc["credentials"][0]["grants"][0]["invoke"][0]["extra"] = json!(true);
    cases.push(doc);
    let mut doc = document();
    doc["credentials"][0]["grants"][0]["invoke"][0]["resource"]["extra"] = json!(true);
    cases.push(doc);
    let mut doc = document();
    doc["credentials"][0]["principal"] = json!("");
    cases.push(doc);
    let mut doc = document();
    doc["credentials"][0]["token"] = json!("token=with-internal-padding");
    cases.push(doc);
    let mut doc = document();
    doc["credentials"][0]["grants"][0]["scope"]["workspace"] = json!("*");
    cases.push(doc);
    let mut doc = document();
    doc["credentials"][0]["grants"][0]["discover"] = json!(["mayhem", "mayhem"]);
    cases.push(doc);
    let mut doc = document();
    let grant = doc["credentials"][0]["grants"][0].clone();
    doc["credentials"][0]["grants"]
        .as_array_mut()
        .unwrap()
        .push(grant);
    cases.push(doc);
    let mut doc = document();
    let entry = doc["credentials"][0]["grants"][0]["invoke"][0].clone();
    doc["credentials"][0]["grants"][0]["invoke"]
        .as_array_mut()
        .unwrap()
        .push(entry);
    cases.push(doc);
    let mut doc = document();
    let entry = doc["credentials"][0].clone();
    doc["credentials"].as_array_mut().unwrap().push(entry);
    cases.push(doc);
    let mut doc = document();
    doc["credentials"][0]["grants"][0]["invoke"][0]["resource"]["id"] = json!("bad id");
    cases.push(doc);

    for doc in cases {
        let fixture = Fixture::new(&doc.to_string());
        let error = match Credentials::load(&fixture.path) {
            Ok(_) => panic!("invalid credential document accepted"),
            Err(error) => error,
        };
        let diagnostic = error.to_string();
        assert!(!diagnostic.contains(TOKEN));
        assert!(!diagnostic.contains(OTHER_TOKEN));
        assert!(!diagnostic.contains(fixture.path.to_string_lossy().as_ref()));
    }
    let fixture = Fixture::new(&format!("{{\"credentials\": [\"{TOKEN}\""));
    let error = match Credentials::load(&fixture.path) {
        Ok(_) => panic!("malformed JSON accepted"),
        Err(error) => error,
    };
    assert!(!error.to_string().contains(TOKEN));
}

#[cfg(unix)]
#[test]
fn credential_file_with_group_or_other_permissions_is_rejected() {
    use std::os::unix::fs::PermissionsExt;
    for mode in [0o640, 0o604, 0o644] {
        let fixture = Fixture::new(&document().to_string());
        fs::set_permissions(&fixture.path, fs::Permissions::from_mode(mode)).unwrap();
        let error = match Credentials::load(&fixture.path) {
            Ok(_) => panic!("non-private credential file accepted"),
            Err(error) => error,
        };
        let diagnostic = error.to_string();
        assert!(!diagnostic.contains(TOKEN));
        assert!(!diagnostic.contains(fixture.path.to_string_lossy().as_ref()));
    }
}

use super::*;
use async_graphql::{EmptyMutation, EmptySubscription, Schema};

#[test]
fn validates_id_and_pagination_boundaries() {
    for invalid in ["0", "-1", "abc", "9223372036854775808", ""] {
        assert!(parse_id(ID::from(invalid)).is_err(), "{invalid}");
    }
    assert_eq!(parse_id(ID::from("1")).unwrap(), 1);
    assert_eq!(parse_id(ID::from("9223372036854775807")).unwrap(), i64::MAX);
    assert_eq!(pagination(1, 0).unwrap(), (1, 0));
    assert_eq!(pagination(100, i32::MAX).unwrap(), (100, i32::MAX as u64));
    for (limit, offset) in [(0, 0), (101, 0), (20, -1)] {
        assert!(pagination(limit, offset).is_err());
    }
}

#[tokio::test]
async fn all_query_fields_validate_before_accessing_services() {
    let schema = Schema::new(QueryRoot::default(), EmptyMutation, EmptySubscription);
    for name in ["workspace", "session", "message", "delivery", "subscription", "resource"] {
        let response = schema.execute(format!("{{ {name}(id: \"0\") {{ id }} }}")).await;
        assert_eq!(response.errors.len(), 1, "{name}: {:?}", response.errors);
        assert_eq!(response.errors[0].message, "id must be a positive i64");
    }
    for name in ["workspaces", "sessions", "messages", "deliveries", "subscriptions", "resources"] {
        for (args, error) in [
            ("limit: 0", "limit must be between 1 and 100"),
            ("limit: 101", "limit must be between 1 and 100"),
            ("offset: -1", "offset must be nonnegative"),
        ] {
            let response = schema.execute(format!("{{ {name}({args}) {{ id }} }}")).await;
            assert_eq!(response.errors.len(), 1, "{name}: {:?}", response.errors);
            assert_eq!(response.errors[0].message, error);
        }
    }
}

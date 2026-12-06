//! Unit tests of the routing policy.

use super::*;

#[test]
fn redacts_sensitive_env_values() {
    let mut env = HashMap::new();
    env.insert(
        "MISTRAL_API_KEY".to_string(),
        "sk-test-1234567890".to_string(),
    );
    env.insert(
        "MATRIX_ACCESS_TOKEN".to_string(),
        "syt_abcdefgh".to_string(),
    );
    env.insert("PLAIN_NOTE".to_string(), "hello-world".to_string());
    let text = "auth failed for sk-test-1234567890 (token syt_abcdefgh) note=hello-world";
    let out = redact_secrets(text, &env);
    assert!(!out.contains("sk-test-1234567890"));
    assert!(!out.contains("syt_abcdefgh"));
    assert!(
        out.contains("hello-world"),
        "non-sensitive values stay visible"
    );
    assert!(out.contains("***"));
}

fn mesh(extra: &str, min_depth: u32, ancestors: &[&str]) -> MeshRouter {
    let config: MeshConfig = toml::from_str(&format!(
        r#"max_depth = 2
adapter_runner = ["true"]
{extra}
[roles]
coder = ["primary", "backup"]
[peers.primary]
adapter = "mock"
[peers.backup]
adapter = "mock"
"#
    ))
    .unwrap();
    config.validate().unwrap();
    MeshRouter::new(
        config,
        Blackboard::open_in_memory().unwrap(),
        env!("CARGO_MANIFEST_DIR"),
    )
    .with_env_context(
        min_depth,
        ancestors.iter().map(|a| (*a).to_owned()).collect(),
    )
}

fn request(target: &str, mode: RequestMode) -> RouteRequest {
    RouteRequest {
        target: target.into(),
        prompt: "test".into(),
        caller: "primary".into(),
        depth: 0,
        include_diff: false,
        readonly: false,
        mode,
        working_dir: Some(".".into()),
    }
}

#[test]
fn agent_mode_allows_same_named_caller_without_chain() {
    let router = mesh("", 0, &[]);
    router
        .validate_request(&request("primary", RequestMode::Agent))
        .expect("a detached agent job may target a peer with the caller's name");
}

#[test]
fn agent_mode_still_refuses_ancestor() {
    let router = mesh("", 1, &["primary"]);
    let err = router
        .validate_request(&request("primary", RequestMode::Agent))
        .unwrap_err();
    assert!(
        matches!(&err, MeshError::AncestorLoop { peer } if peer == "primary"),
        "{err:?}"
    );
    assert!(err
        .to_string()
        .contains("peer 'primary' is already in the delegation chain"));
}

#[test]
fn quick_mode_still_refuses_self() {
    let router = mesh("", 0, &[]);
    let err = router
        .validate_request(&request("primary", RequestMode::Quick))
        .unwrap_err();
    assert!(matches!(err, MeshError::SelfInvocation { .. }), "{err:?}");
    let mut readonly = request("primary", RequestMode::Agent);
    readonly.readonly = true;
    let err = router.validate_request(&readonly).unwrap_err();
    assert!(matches!(err, MeshError::SelfInvocation { .. }), "{err:?}");
}

#[test]
fn depth_limit_still_applies() {
    let router = mesh("", 3, &[]);
    let err = router
        .validate_request(&request("primary", RequestMode::Agent))
        .unwrap_err();
    assert!(
        matches!(
            err,
            MeshError::MaxDepthExceeded {
                depth: 3,
                max_depth: 2
            }
        ),
        "{err:?}"
    );
}

#[test]
fn allow_self_agent_false_restores_old_behaviour() {
    let router = mesh("allow_self_agent = false", 0, &[]);
    assert_eq!(router.config().allow_self_agent, Some(false));
    let err = router
        .validate_request(&request("primary", RequestMode::Agent))
        .unwrap_err();
    assert!(matches!(err, MeshError::SelfInvocation { .. }), "{err:?}");
    // A role still resolves, but only to peers other than the caller.
    let role = request("coder", RequestMode::Agent);
    router.validate_request(&role).unwrap();
    assert_eq!(router.candidates(&role).unwrap(), ["primary", "backup"]);
    assert!(router.is_self(&role, "primary"));
    let nested = mesh("allow_self_agent = false", 1, &["backup"]);
    assert!(nested.validate_request(&role).is_err());
}

#[test]
fn unset_allow_self_agent_keeps_role_routing_unchanged() {
    let router = mesh("", 0, &[]);
    assert_eq!(router.config().allow_self_agent, None);
    // A direct agent-mode self-call is allowed ...
    assert!(!router.is_self(&request("primary", RequestMode::Agent), "primary"));
    // ... but a role keeps its order and still skips the caller.
    let role = request("coder", RequestMode::Agent);
    router.validate_request(&role).unwrap();
    assert_eq!(router.candidates(&role).unwrap(), ["primary", "backup"]);
    assert!(router.is_self(&role, "primary"));
    // With the only other peer in the chain, the role has no eligible peer.
    let nested = mesh("", 1, &["backup"]);
    let err = nested.validate_request(&role).unwrap_err();
    assert!(matches!(err, MeshError::InvalidRequest(_)), "{err:?}");
}

#[test]
fn allowed_self_role_orders_caller_last() {
    let router = mesh("allow_self_agent = true", 0, &[]);
    let role = request("coder", RequestMode::Agent);
    router.validate_request(&role).unwrap();
    assert!(!router.is_self(&role, "primary"));
    assert_eq!(router.candidates(&role).unwrap(), ["backup", "primary"]);
    // Quick mode still never routes a role to the caller and keeps its order.
    let quick = request("coder", RequestMode::Quick);
    assert_eq!(router.candidates(&quick).unwrap(), ["primary", "backup"]);
    assert!(router.is_self(&quick, "primary"));
    // With the other peer in the chain, the caller is the fallback.
    let nested = mesh("allow_self_agent = true", 1, &["backup"]);
    nested.validate_request(&role).unwrap();
}

/// A role named like the caller is checked per member, as every role is: the
/// caller's own member is skipped and another eligible member serves it.
#[test]
fn role_named_like_the_caller_is_not_a_direct_self_call() {
    for policy in ["", "allow_self_agent = false", "allow_self_agent = true"] {
        let mut router = mesh(policy, 0, &[]);
        router
            .config
            .roles
            .insert("primary".into(), vec!["primary".into(), "backup".into()]);
        let agent = request("primary", RequestMode::Agent);
        router.validate_request(&agent).unwrap();
        let quick = request("primary", RequestMode::Quick);
        router.validate_request(&quick).unwrap();
        assert!(router.is_self(&quick, "primary"), "{policy:?}");
        assert!(!router.is_self(&quick, "backup"), "{policy:?}");
    }
}

/// A child of `primary` (chain `[human, primary]`, so caller `primary`) may
/// call a role named `primary` whose member is not in the chain.
#[test]
fn nested_named_role_uses_its_eligible_member() {
    for policy in ["", "allow_self_agent = false", "allow_self_agent = true"] {
        let mut router = mesh(policy, 1, &["human", "primary"]);
        router
            .config
            .roles
            .insert("primary".into(), vec!["backup".into()]);
        for mode in [RequestMode::Agent, RequestMode::Quick] {
            let req = request("primary", mode);
            router
                .validate_request(&req)
                .unwrap_or_else(|err| panic!("{policy:?} {mode:?}: {err:?}"));
            assert_eq!(router.candidates(&req).unwrap(), ["backup"]);
        }
    }
}

/// A direct target that is both the caller and an ancestor reports the
/// ancestor loop under every mode and policy.
#[test]
fn ancestor_loop_takes_priority_over_the_self_call_policy() {
    for policy in ["", "allow_self_agent = false", "allow_self_agent = true"] {
        let router = mesh(policy, 1, &["human", "primary"]);
        for mode in [RequestMode::Agent, RequestMode::Quick] {
            let err = router
                .validate_request(&request("primary", mode))
                .unwrap_err();
            assert!(
                matches!(&err, MeshError::AncestorLoop { peer } if peer == "primary"),
                "{policy:?} {mode:?}: {err:?}"
            );
        }
    }
}

/// An empty caller names `[peers.""]` when that peer exists, at submit
/// time (`validate_request`) and at worker time (`is_self`, `child_chain`).
#[test]
fn empty_caller_matches_the_empty_named_peer() {
    let empty_peer = |policy: &str| {
        let mut router = mesh(policy, 0, &[]);
        router
            .config
            .peers
            .insert(String::new(), router.config.peers["primary"].clone());
        router
            .config
            .roles
            .insert("solo".into(), vec![String::new()]);
        router
    };
    let as_empty = |target: &str, mode| RouteRequest {
        caller: String::new(),
        ..request(target, mode)
    };
    let role = as_empty("solo", RequestMode::Agent);
    for policy in ["", "allow_self_agent = false"] {
        let router = empty_peer(policy);
        assert!(router.is_self(&role, ""), "{policy:?}");
        let err = router.validate_request(&role).unwrap_err();
        assert!(
            matches!(&err, MeshError::InvalidRequest(msg) if msg.contains("no eligible agent peer")),
            "{policy:?}: {err:?}"
        );
        let quick = as_empty("", RequestMode::Quick);
        let err = router.validate_request(&quick).unwrap_err();
        assert!(matches!(err, MeshError::SelfInvocation { .. }), "{err:?}");
    }
    // The direct agent-mode call follows the same policy as a named caller.
    let direct = as_empty("", RequestMode::Agent);
    empty_peer("").validate_request(&direct).unwrap();
    let err = empty_peer("allow_self_agent = false")
        .validate_request(&direct)
        .unwrap_err();
    assert!(matches!(err, MeshError::SelfInvocation { .. }), "{err:?}");
    // Opted-in self-delegation lets the role fall back to the caller.
    let router = empty_peer("allow_self_agent = true");
    router.validate_request(&role).unwrap();
    assert_eq!(router.child_chain(&role, ""), [""]);

    // Without `[peers.""]` an empty caller stays anonymous.
    let router = mesh("", 0, &[]);
    let role = as_empty("coder", RequestMode::Agent);
    router.validate_request(&role).unwrap();
    assert!(!router.is_self(&role, "primary"));
    assert_eq!(router.child_chain(&role, "primary"), ["primary"]);
}

/// A role named "" is a valid role, not the empty caller's identity. With a
/// backup it is admitted for `--caller ""` under every policy, the empty
/// peer is skipped or ordered last, and a role of only the caller is still
/// refused at submit time.
#[test]
fn empty_named_role_with_a_backup_admits_the_empty_caller() {
    let router = |policy: &str, members: &[&str]| {
        let mut router = mesh(policy, 0, &[]);
        router
            .config
            .peers
            .insert(String::new(), router.config.peers["primary"].clone());
        router.config.roles.insert(
            String::new(),
            members.iter().map(|m| (*m).to_owned()).collect(),
        );
        router
    };
    let req = |mode| RouteRequest {
        caller: String::new(),
        ..request("", mode)
    };
    for policy in ["", "allow_self_agent = false", "allow_self_agent = true"] {
        let mesh = router(policy, &["", "backup"]);
        mesh.validate_request(&req(RequestMode::Agent))
            .unwrap_or_else(|err| panic!("{policy:?}: {err:?}"));
        let candidates = mesh.candidates(&req(RequestMode::Agent)).unwrap();
        if policy.ends_with("true") {
            assert_eq!(candidates, ["backup", ""], "{policy:?}");
            assert!(!mesh.is_self(&req(RequestMode::Agent), ""));
        } else {
            assert!(mesh.is_self(&req(RequestMode::Agent), ""), "{policy:?}");
        }
        // Quick mode skips the empty peer and keeps the backup.
        mesh.validate_request(&req(RequestMode::Quick))
            .unwrap_or_else(|err| panic!("{policy:?}: {err:?}"));
        assert!(mesh.is_self(&req(RequestMode::Quick), ""));

        let only = router(policy, &[""]);
        let result = only.validate_request(&req(RequestMode::Agent));
        if policy.ends_with("true") {
            result.unwrap();
        } else {
            let err = result.unwrap_err();
            assert!(
                matches!(&err, MeshError::InvalidRequest(msg) if msg.contains("no eligible agent peer")),
                "{policy:?}: {err:?}"
            );
        }
    }
}

#[test]
fn self_delegated_child_chain_blocks_recursion() {
    // A child spawned for caller=primary, peer=primary inherits this chain and depth.
    let parent = mesh("", 0, &[]);
    let req = request("primary", RequestMode::Agent);
    parent.validate_request(&req).unwrap();
    let chain = parent.child_chain(&req, "primary");
    assert_eq!(chain, ["primary"]);
    let child = mesh("", req.depth + 1, &["primary"]);
    let err = child
        .validate_request(&request("primary", RequestMode::Agent))
        .unwrap_err();
    assert!(matches!(err, MeshError::AncestorLoop { .. }), "{err:?}");
    // The child may still delegate to a different peer, within max_depth.
    child
        .validate_request(&request("backup", RequestMode::Agent))
        .unwrap();
    let grandchild = mesh("", 3, &["primary", "backup"]);
    assert!(matches!(
        grandchild
            .validate_request(&request("backup", RequestMode::Agent))
            .unwrap_err(),
        MeshError::MaxDepthExceeded { .. } | MeshError::AncestorLoop { .. }
    ));
}

#[test]
fn ignores_short_values() {
    let mut env = HashMap::new();
    env.insert("API_KEY".to_string(), "short".to_string());
    assert_eq!(redact_secrets("key=short", &env), "key=short");
}

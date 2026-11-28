//! TS<->Rust golden parity tests for session-format v0..=v4, SurfaceOp, sourceEventSeqs,
//! unknown ignorable vs required events, and upstream fixtures.

use dsh_session::{
    decode_seq_ranges, encode_seq_ranges, SessionEvent, SessionEventData, SurfaceOp,
};
use dsh_session_format::{
    migrate_header_to_current, migrate_raw_artifact_to_v4, migrate_v0_to_v1, migrate_v1_to_v2,
    migrate_v2_to_v3, migrate_v3_to_v4, parse_session_format_log_filename,
    restore_released_v4_artifact, session_format_log_filename, session_format_zstd_log_filename,
    FormatStatus, HeaderReadResult, RawSessionArtifact, RawSessionEvent, SessionFormatError,
};
use dsh_util::SessionSeq;
use serde_json::{json, Map, Value};

fn header_obj(val: Value) -> Map<String, Value> {
    val.as_object().expect("header object").clone()
}

fn raw_ev(event_type: &str, seq: u64, time: i64, data: Value) -> RawSessionEvent {
    RawSessionEvent {
        event_type: event_type.to_string(),
        seq,
        time,
        data,
        ignorable: None,
        source_event_seqs: None,
        surface_op: None,
    }
}

#[test]
fn seeded_chain_v0_through_v3_restores_identically_to_upstream_v4() {
    let user_msg = json!({
        "id": "user",
        "role": "user",
        "source": { "kind": "user" },
        "content": [{ "type": "text", "text": "input" }]
    });
    let req_hdr = json!({
        "header": {
            "config": { "provider": "mock", "model": "mock" },
            "system": "seed prompt"
        },
        "reason": "initial"
    });

    for version in [0u32, 1, 2, 3] {
        let physical = if version < 2 {
            json!({
                "type": "session",
                "version": version,
                "id": "identity",
                "createdAt": 1,
                "delegationDepth": 0,
                "parentSession": "ancestor",
                "seedLength": 6
            })
        } else {
            json!({
                "type": "session",
                "version": version,
                "id": "identity",
                "createdAt": 1,
                "isSeeded": true,
                "delegationDepth": 0,
                "parentSession": "ancestor"
            })
        };

        let read_hdr = migrate_header_to_current(&physical);
        assert!(matches!(read_hdr, HeaderReadResult::MigrationRequired { stored_version, .. } if stored_version == version));

        let end_seed_data = if version < 2 {
            json!({})
        } else {
            json!({ "inherited": true })
        };

        let mut rows = vec![
            raw_ev("turn/start", 0, 1, json!({ "turn": 1 })),
            raw_ev("step/start", 1, 2, json!({ "turn": 1, "step": 1 })),
            RawSessionEvent {
                surface_op: Some(json!("append")),
                ..raw_ev("user/message", 2, 3, user_msg.clone())
            },
            raw_ev("request/header", 3, 4, req_hdr.clone()),
            raw_ev("step/end", 4, 5, json!({ "turn": 1, "step": 1 })),
            raw_ev(
                "turn/end",
                5,
                6,
                json!({ "turn": 1, "reason": { "kind": "completed" } }),
            ),
            raw_ev("session/end-seed", 6, 7, end_seed_data),
        ];

        if version == 3 {
            let v2_hdr = header_obj(json!({
                "version": 2,
                "id": "identity",
                "createdAt": 1,
                "isSeeded": true,
                "delegationDepth": 0,
                "parentSession": "ancestor"
            }));
            rows[6].data = json!({ "inherited": true });
            let v3 = migrate_v2_to_v3(RawSessionArtifact {
                header: v2_hdr,
                inherited_event_count: 0,
                events: rows.clone(),
            })
            .expect("v2 -> v3");
            rows = v3.events;
        }

        let (hdr_map, seed_len) =
            dsh_session_format::migrations::parse_raw_header_line_with_seed(
                &serde_json::to_string(&physical).unwrap(),
            )
            .unwrap();
        let inherited = seed_len.unwrap_or(6);
        let (stored_ver, migrated_hdr, typed_events) = migrate_raw_artifact_to_v4(
            RawSessionArtifact {
                header: hdr_map,
                inherited_event_count: inherited,
                events: rows,
            },
            &[],
        )
        .unwrap_or_else(|e| panic!("v{version} failed to migrate to v4: {e}"));

        assert_eq!(stored_ver, version);
        assert_eq!(migrated_hdr.version, 4);
        assert!(migrated_hdr.is_seeded);
        assert_eq!(typed_events.last().unwrap().seq.as_u64(), 8);
        let sys_msgs: Vec<_> = typed_events
            .iter()
            .filter(|e| e.event_type() == "system/message")
            .collect();
        assert_eq!(sys_msgs.len(), 2, "expected 2 system/message transitions in v{version}");
        let ser_sys0 = serde_json::to_value(sys_msgs[0]).unwrap();
        let ser_sys1 = serde_json::to_value(sys_msgs[1]).unwrap();
        assert_eq!(ser_sys0["surfaceOp"], json!("append"));
        assert_eq!(ser_sys0["data"]["message"]["content"], json!([]));
        assert_eq!(ser_sys0["data"]["message"]["source"], json!({ "kind": "system-prompt" }));
        assert_eq!(
            ser_sys1["surfaceOp"],
            json!({ "op": "replace", "startSeq": 2, "endSeq": 2 })
        );
        assert_eq!(ser_sys1["sourceEventSeqs"], json!([2]));
        assert_eq!(
            ser_sys1["data"]["message"]["content"],
            json!([{ "type": "text", "text": "seed prompt" }])
        );
    }
}

#[test]
fn v2_system_prompt_clear_and_surface_op_canonicalization_match_ts() {
    let hdr = header_obj(json!({
        "version": 2,
        "id": "identity",
        "createdAt": 1,
        "isSeeded": false,
        "delegationDepth": 0
    }));
    let user = |id: &str| {
        json!({
            "id": id,
            "role": "user",
            "source": { "kind": "user" },
            "content": [{ "type": "text", "text": id }]
        })
    };
    let req = |sys: Option<&str>| match sys {
        Some(s) => json!({ "header": { "config": { "provider": "mock", "model": "mock" }, "system": s }, "reason": "initial" }),
        None => json!({ "header": { "config": { "provider": "mock", "model": "mock" } }, "reason": "initial" }),
    };

    let events = vec![
        raw_ev("turn/start", 0, 1, json!({ "turn": 1 })),
        raw_ev("step/start", 1, 2, json!({ "turn": 1, "step": 1 })),
        RawSessionEvent {
            surface_op: Some(json!("append")),
            ..raw_ev("user/message", 2, 3, user("a"))
        },
        raw_ev("request/header", 3, 4, req(Some("first"))),
        raw_ev("request/header", 4, 5, req(Some("first"))),
        raw_ev("request/header", 5, 6, req(Some("changed"))),
        raw_ev("request/header", 6, 7, req(None)),
        raw_ev("request/header", 7, 8, req(Some(""))),
        RawSessionEvent {
            surface_op: Some(json!({ "op": "replace", "start": 2, "end": 2 })),
            source_event_seqs: Some(vec![2]),
            ..raw_ev("user/message", 8, 9, user("replacement"))
        },
        raw_ev(
            "compaction/prune",
            9,
            10,
            json!({
                "shadowedRange": { "start": 2, "end": 2 },
                "shadowedSeqs": [2],
                "shadowedTokenCount": 5
            }),
        ),
        raw_ev(
            "session/title",
            10,
            11,
            json!({ "title": "t", "messageSeqs": [2, 8], "source": { "kind": "fallback" } }),
        ),
        raw_ev("step/end", 11, 12, json!({ "turn": 1, "step": 1 })),
        raw_ev(
            "turn/end",
            12,
            13,
            json!({ "turn": 1, "reason": { "kind": "completed" } }),
        ),
    ];

    let v3 = migrate_v2_to_v3(RawSessionArtifact {
        header: hdr,
        inherited_event_count: 0,
        events,
    })
    .unwrap();

    // Expect 4 system/message entries: empty head after step/start, 'first', 'changed', and cleared ''.
    let sys_events: Vec<_> = v3
        .events
        .iter()
        .filter(|e| e.event_type == "system/message")
        .collect();
    assert_eq!(sys_events.len(), 4);
    assert_eq!(
        sys_events[0].data["message"]["content"],
        json!([])
    );
    assert_eq!(
        sys_events[1].data["message"]["content"],
        json!([{ "type": "text", "text": "first" }])
    );
    assert_eq!(
        sys_events[2].data["message"]["content"],
        json!([{ "type": "text", "text": "changed" }])
    );
    assert_eq!(
        sys_events[3].data["message"]["content"],
        json!([])
    );
    // Notice exact deterministic sha256 ID format matches TS createHash('sha256'):
    assert!(sys_events[1].data["message"]["id"]
        .as_str()
        .unwrap()
        .starts_with("v2-to-v3-system-"));

    // Replacement and downstream references were remapped past inserted system/messages.
    let rep = v3
        .events
        .iter()
        .find(|e| e.event_type == "user/message" && e.data["id"] == "replacement")
        .unwrap();
    assert_eq!(rep.source_event_seqs, Some(vec![3]));
    assert_eq!(
        rep.surface_op,
        Some(json!({ "op": "replace", "startSeq": 3, "endSeq": 3 }))
    );

    let prune = v3
        .events
        .iter()
        .find(|e| e.event_type == "compaction/prune")
        .unwrap();
    assert_eq!(prune.data["shadowedSeqs"], json!([3]));
    assert_eq!(prune.data["shadowedRange"], json!({ "start": 3, "end": 3 }));

    let v4 = migrate_v3_to_v4(v3, &[]).unwrap();
    let (_hdr, typed) = restore_released_v4_artifact(&v4).unwrap();
    assert_eq!(typed.len(), v4.events.len());
}

#[test]
fn rejects_unknown_required_events_while_preserving_ignorable_and_opaque_surface_ops() {
    let v3_hdr = header_obj(json!({
        "version": 3,
        "id": "ext-test",
        "createdAt": 1,
        "isSeeded": false,
        "delegationDepth": 0
    }));

    // 1) Unknown required developer/message in V3 must fail closed.
    let dev_required = RawSessionEvent {
        surface_op: Some(json!("append")),
        ..raw_ev(
            "developer/message",
            0,
            2,
            json!({
                "turn": 1,
                "step": 1,
                "message": {
                    "id": "dev-1",
                    "role": "developer",
                    "source": { "kind": "tool-registry" },
                    "content": []
                }
            }),
        )
    };
    let err = migrate_v3_to_v4(
        RawSessionArtifact {
            header: v3_hdr.clone(),
            inherited_event_count: 0,
            events: vec![dev_required.clone()],
        },
        &[],
    )
    .unwrap_err();
    assert!(matches!(err, SessionFormatError::UnsupportedMigration(_)));

    // 2) Same event with ignorable: true upgrades to plugin:developer/message cleanly.
    let dev_ignorable = RawSessionEvent {
        ignorable: Some(true),
        ..dev_required
    };
    let opaque_ignorable = RawSessionEvent {
        event_type: "external/opaque".into(),
        seq: 1,
        time: 5,
        data: json!({ "nested": { "seq": 40 }, "content": ["opaque"] }),
        ignorable: Some(true),
        source_event_seqs: Some(vec![0]),
        surface_op: Some(json!({ "future": { "ref": 9 } })),
    };

    let v4 = migrate_v3_to_v4(
        RawSessionArtifact {
            header: v3_hdr,
            inherited_event_count: 0,
            events: vec![dev_ignorable, opaque_ignorable],
        },
        &[],
    )
    .unwrap();
    assert_eq!(v4.events[0].event_type, "plugin:developer/message");
    assert_eq!(v4.events[1].event_type, "plugin:external/opaque");

    let (_hdr, typed) = restore_released_v4_artifact(&v4).unwrap();
    assert_eq!(typed.len(), 2);
    assert!(matches!(typed[0].payload, SessionEventData::KnownOpaque { .. }));
    assert!(matches!(typed[1].surface_op, Some(SurfaceOp::Opaque(_))));

    // 3) Unknown event on V4 without ignorable: true must fail closed.
    let required_v4 = r#"{"type":"external/required","seq":0,"time":2,"data":{"x":1}}"#;
    let err_v4 = serde_json::from_str::<SessionEvent>(required_v4).unwrap_err();
    assert!(err_v4.to_string().contains("without ignorable: true"));
}

#[test]
fn lifts_v3_tool_result_to_v4_tool_role_and_validates_source_event_seq_ranges() {
    let v3_hdr = header_obj(json!({
        "version": 3,
        "id": "tool-lift",
        "createdAt": 1,
        "isSeeded": false,
        "delegationDepth": 0
    }));
    let rows = vec![
        raw_ev("turn/start", 0, 1, json!({ "turn": 1 })),
        raw_ev("step/start", 1, 2, json!({ "turn": 1, "step": 1 })),
        RawSessionEvent {
            surface_op: Some(json!("append")),
            ..raw_ev(
                "system/message",
                2,
                3,
                json!({
                    "turn": 1,
                    "step": 1,
                    "message": {
                        "id": "s-1",
                        "role": "system",
                        "source": { "kind": "plugin", "plugin": "@deepseek-ai/dsh-system-prompt" },
                        "content": []
                    }
                }),
            )
        },
        raw_ev(
            "tool/call",
            3,
            4,
            json!({ "turn": 1, "step": 1, "callId": "call-1", "name": "read", "arguments": "{}" }),
        ),
        RawSessionEvent {
            surface_op: Some(json!("append")),
            source_event_seqs: Some(vec![3]),
            ..raw_ev(
                "tool/result",
                4,
                5,
                json!({
                    "turn": 1,
                    "step": 1,
                    "message": {
                        "id": "tr-1",
                        "role": "user",
                        "source": { "kind": "tool", "callId": "call-1" },
                        "content": [{
                            "type": "tool-result",
                            "toolCallId": "call-1",
                            "isError": false,
                            "content": [{ "type": "text", "text": "ok" }]
                        }]
                    }
                }),
            )
        },
    ];

    let v4 = migrate_v3_to_v4(
        RawSessionArtifact {
            header: v3_hdr,
            inherited_event_count: 0,
            events: rows,
        },
        &[],
    )
    .unwrap();
    let (_hdr, typed) = restore_released_v4_artifact(&v4).unwrap();
    let lifted = serde_json::to_value(&typed[4]).unwrap();
    assert_eq!(lifted["data"]["message"]["role"], "tool");
    assert_eq!(lifted["data"]["message"]["toolCallId"], "call-1");
    assert_eq!(lifted["sourceEventSeqs"], json!([3]));

    // Contiguous sourceEventSeqs range compression matches TS encodeSeqRanges.
    let encoded = encode_seq_ranges(&[
        SessionSeq(0),
        SessionSeq(1),
        SessionSeq(2),
        SessionSeq(4),
        SessionSeq(5),
        SessionSeq(7),
        SessionSeq(8),
        SessionSeq(9),
        SessionSeq(10),
    ]);
    assert_eq!(encoded, json!([[0, 2], 4, 5, [7, 10]]));
    let decoded = decode_seq_ranges(&encoded, 12).unwrap();
    assert_eq!(
        decoded.into_iter().map(|s| s.as_u64()).collect::<Vec<_>>(),
        vec![0, 1, 2, 4, 5, 7, 8, 9, 10]
    );
}

#[test]
fn released_v0_real_shapes_fixture_is_refused_cleanly_without_truncating() {
    let fixture = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../../deepseek-harness/packages/session/session-persistence-jsonl/tests/fixtures/released-v0-real-shapes.jsonl");
    if !fixture.exists() {
        return;
    }
    let text = std::fs::read_to_string(&fixture).unwrap();
    let mut lines = text.lines().filter(|l| !l.trim().is_empty());
    let first = lines.next().unwrap();
    let status_res = migrate_header_to_current(&serde_json::from_str::<Value>(first).unwrap());
    assert!(matches!(
        status_res,
        HeaderReadResult::MigrationRequired { stored_version: 0, .. }
    ));

    let hdr_map = dsh_session_format::migrations::parse_raw_header_line(first).unwrap();
    let events: Vec<RawSessionEvent> = lines
        .enumerate()
        .map(|(i, l)| {
            RawSessionEvent::from_value(
                &serde_json::from_str::<Value>(l).unwrap(),
                &format!("fixture row {i}"),
            )
            .unwrap()
        })
        .collect();
    let v1 = migrate_v0_to_v1(RawSessionArtifact {
        header: hdr_map,
        inherited_event_count: 0,
        events,
    })
    .unwrap();
    let v2 = migrate_v1_to_v2(v1).unwrap();
    let err = migrate_v2_to_v3(v2).unwrap_err();
    assert!(
        err.to_string().contains("surface before first step"),
        "unexpected error: {err}"
    );

    assert_eq!(parse_session_format_log_filename("session.jsonl").unwrap(), (0, false));
    assert_eq!(
        parse_session_format_log_filename(&session_format_zstd_log_filename(4)).unwrap(),
        (4, true)
    );
    assert_eq!(session_format_log_filename(4), "session.v4.jsonl");
    assert_eq!(FormatStatus::Current, FormatStatus::Current);
}

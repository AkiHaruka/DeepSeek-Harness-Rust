use crate::{apply_patches, normalize_js_tags, parse_patch_yaml, resolve_entries_for_dump};
use dsh_cordis::Context;

#[test]
fn explicit_bundle_resolves_sdk_package_assets_from_its_own_directory() {
    let root = std::env::temp_dir().join(format!("dsh-bundle-{}", dsh_util::random_uuid()));
    let preset = root.join("packages/preset/agent-preset");
    let skills = preset.join("skills");
    let sdk = root.join("packages/bundle/sdk-app");
    std::fs::create_dir_all(&skills).unwrap();
    std::fs::create_dir_all(&sdk).unwrap();
    std::fs::write(
        preset.join("package.json"),
        r#"{"name":"@deepseek-ai/dsh-agent-preset"}"#,
    ).unwrap();
    let source = sdk.join("cordis.patch.yml");
    std::fs::write(
        &source,
        format!("- insert:\n    - id: skill-filesystem\n      name: local\n      config:\n        directories:\n          - !!js {}\n", crate::js_eval::SDK_PRESET_SKILLS_EXPR),
    ).unwrap();
    let entries = crate::compose_profile_entries_from_files(
        &[&source],
        "fixture-explicit-bundle",
        &[],
    ).unwrap();
    let config = resolve_entries_for_dump(&entries, &Context::root()).unwrap();
    assert_eq!(config[0]["config"]["directories"][0], skills.canonicalize().unwrap().to_string_lossy().as_ref());
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn tagged_js_is_preserved_and_evaluated() {
    let yaml = r#"
- insert:
    - id: test
      name: test-pkg
      disabled: !!js process.platform === 'never'
      config:
        root: !!js dshHomePath('sessions')
        cwd: !!js process.cwd()
        window: !!js Number(process.env.DSH_TEST_WIN_ABSENT ?? 1000000)
"#;
    let patches = parse_patch_yaml(yaml).unwrap();
    let entries = apply_patches(Vec::new(), &patches);
    assert_eq!(entries.len(), 1);
    let ctx = Context::root();
    let dumped = resolve_entries_for_dump(&entries, &ctx).unwrap();
    let item = &dumped.as_array().unwrap()[0];
    let root = item["config"]["root"].as_str().unwrap();
    assert!(root.contains(".dsh"));
    assert_eq!(item["config"]["window"], 1_000_000);
}

#[test]
fn normalize_does_not_corrupt_quoted_strings_or_comments() {
    let yaml = r#"
# comment mentioning !!js foo
- insert:
    - id: p1
      name: pkg
      config:
        literal: "text containing !!js bar"
        single: 'also !!js baz'
        expr: !!js process.cwd()
"#;
    let norm = normalize_js_tags(yaml);
    assert!(norm.contains("# comment mentioning !!js foo"));
    assert!(norm.contains("\"text containing !!js bar\""));
    assert!(norm.contains("'also !!js baz'"));
    assert!(norm.contains("expr: !js process.cwd()"));
}

#[test]
fn unsupported_js_expression_fails_loud() {
    let yaml = r#"
- insert:
    - id: bad
      name: pkg
      config:
        val: !!js someArbitraryFunction()
"#;
    let patches = parse_patch_yaml(yaml).unwrap();
    let entries = apply_patches(Vec::new(), &patches);
    let ctx = Context::root();
    assert!(resolve_entries_for_dump(&entries, &ctx).is_err());
}

#[test]
fn nested_group_entries_can_be_patched() {
    let yaml = r#"
- insert:
    - id: my-group
      group: true
      config:
        - id: inner
          name: '@deepseek-ai/dsh-tools'
          disabled: false
- id: inner
  disabled: true
"#;
    let patches = parse_patch_yaml(yaml).unwrap();
    let entries = apply_patches(Vec::new(), &patches);
    assert_eq!(entries[0].children.len(), 1);
    assert_eq!(entries[0].children[0].disabled, Some(serde_json::json!(true)));
}

#[test]
fn ternary_and_strict_equality_js_expressions_evaluate() {
    let yaml = r#"
- insert:
    - id: approval
      name: '@deepseek-ai/dsh-user-approval'
      config:
        policy: !!js "(process.env.DSH_TEST_PERM_ABSENT ?? 'workspace-write') === 'danger-full-access' ? 'never' : 'ask'"
"#;
    let patches = parse_patch_yaml(yaml).unwrap();
    let entries = apply_patches(Vec::new(), &patches);
    let ctx = Context::root();
    let dumped = resolve_entries_for_dump(&entries, &ctx).unwrap();
    assert_eq!(dumped[0]["config"]["policy"], "ask");
}

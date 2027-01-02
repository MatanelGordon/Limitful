//! The README's dependency list against its example. The example itself is
//! compiled and run as a doctest, with this crate's dev-dependencies, so only
//! this test sees a crate that the list forgot.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeSet;

const README: &str = include_str!("../README.md");

/// The body of the first fenced block in `language`.
fn block(language: &str) -> &'static str {
    let open = format!("```{language}\n");
    let start = README.find(&open).expect("the block exists") + open.len();
    let end = README[start..].find("```").expect("the block ends");
    &README[start..start + end]
}

/// The crates that the example names in a `use` or an attribute.
fn crates_used(example: &str) -> BTreeSet<String> {
    let root = |path: &str| {
        let (root, _) = path.split_once("::")?;
        let named = root.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        (named && !["std", "core", "alloc"].contains(&root)).then(|| root.to_owned())
    };
    let lines = example.lines().map(str::trim);
    lines
        .filter_map(|line| line.strip_prefix("use ").or(line.strip_prefix("#[")))
        .filter_map(root)
        .collect()
}

// Review R09-11: the example is a whole program. Copied together with the
// dependency list above it, it must build
#[test]
fn the_dependency_list_names_every_crate_the_example_uses() {
    let listed: BTreeSet<String> = block("toml")
        .lines()
        .filter_map(|line| line.split_once('='))
        .map(|(name, _)| name.trim().replace('-', "_"))
        .collect();
    let used = crates_used(block("rust"));
    assert!(
        used.contains("limitful") && used.contains("tokio"),
        "the example was not read: {used:?}"
    );

    let missing: Vec<_> = used.difference(&listed).collect();
    assert!(
        missing.is_empty(),
        "the example uses {missing:?}, which [dependencies] does not list"
    );
}

// The modules are named after the facades. An example that imports one of them
// hides the reader's own `tracing::info!` or `metrics::counter!` in that file
#[test]
fn the_example_does_not_import_a_name_that_hides_a_facade() {
    for line in block("rust").lines().map(str::trim) {
        let Some(import) = line.strip_prefix("use limitful_telemetry::") else {
            continue;
        };
        let names = import.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == ':'));
        for name in names {
            assert!(
                !["tracing", "metrics"].contains(&name),
                "`{line}` shadows the `{name}` crate"
            );
        }
    }
}

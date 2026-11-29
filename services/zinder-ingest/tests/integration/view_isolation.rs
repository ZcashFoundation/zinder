//! Ingest builds against no Explorer view crate, so no canonical commit can
//! read, write, or wait on materialized-view state.

use std::error::Error;

const VIEW_CRATES: [&str; 2] = ["zinder-materialized-views", "zinder-materializer"];

#[test]
fn ingest_links_no_materialized_view_crate_outside_its_tests() -> Result<(), Box<dyn Error>> {
    let manifest: toml::Table = toml::from_str(include_str!("../../Cargo.toml"))?;
    let mut linked = Vec::new();
    for (section, table) in &manifest {
        let is_dependency_table = section == "dependencies" || section == "build-dependencies";
        let is_target_table = section == "target";
        if is_dependency_table {
            collect_view_crates(table, &mut linked);
        } else if is_target_table && let Some(targets) = table.as_table() {
            for target in targets.values() {
                for key in ["dependencies", "build-dependencies"] {
                    if let Some(dependencies) = target.get(key) {
                        collect_view_crates(dependencies, &mut linked);
                    }
                }
            }
        }
    }
    assert!(
        linked.is_empty(),
        "zinder-ingest must not depend on {linked:?}; views belong to zinder-materializer"
    );
    Ok(())
}

fn collect_view_crates(dependencies: &toml::Value, linked: &mut Vec<String>) {
    let Some(dependencies) = dependencies.as_table() else {
        return;
    };
    linked.extend(
        dependencies
            .keys()
            .filter(|name| VIEW_CRATES.contains(&name.as_str()))
            .cloned(),
    );
}

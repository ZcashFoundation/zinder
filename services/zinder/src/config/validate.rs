use toml::Value as TomlValue;
use zinder_runtime::OpsSection;

use crate::roles::ServiceRole;

use super::{SupervisionPlan, UnifiedConfigError};

/// Collected per-role redacted TOML outputs produced during validation.
#[derive(Clone, Debug, Default)]
pub(crate) struct ValidatedRoleRenderings {
    pub(super) role_tomls: Vec<(ServiceRole, String)>,
}

/// Validates each role's configuration as the role does at startup.
pub(super) fn validate_all_roles(
    plan: &SupervisionPlan,
) -> Result<ValidatedRoleRenderings, UnifiedConfigError> {
    let mut role_tomls = Vec::with_capacity(plan.roles.len());
    for spec in &plan.roles {
        let validate = spec.role.definition().config.validate;
        let rendered = validate(spec.validation_config.clone())
            .map_err(|detail| role_err(spec.role, &detail))?;
        role_tomls.push((spec.role, rendered));
    }
    Ok(ValidatedRoleRenderings { role_tomls })
}

fn role_err(role: ServiceRole, detail: &str) -> UnifiedConfigError {
    UnifiedConfigError::RoleValidation {
        role: role.label(),
        detail: detail.to_owned(),
    }
}

/// Renders one redacted combined TOML document from all active validated roles.
#[must_use]
pub fn render_combined_redacted_toml(plan: &SupervisionPlan) -> String {
    let mut combined = toml::Table::new();
    for (role, role_toml_str) in &plan.redacted_sections.role_tomls {
        if let Ok(parsed) = toml::from_str::<toml::Table>(role_toml_str) {
            merge_role_rendered_table(&mut combined, *role, parsed);
        }
    }
    let ops_section = OpsSection::from_resolved(plan.ops_listen_addr);
    if let Ok(ops_tbl) = toml::Table::try_from(ops_section) {
        combined.insert("ops".to_owned(), TomlValue::Table(ops_tbl));
    }

    toml::to_string_pretty(&combined).unwrap_or_default()
}

fn merge_role_rendered_table(combined: &mut toml::Table, _role: ServiceRole, parsed: toml::Table) {
    for (section, section_val) in parsed {
        match section.as_str() {
            "ops" => {}
            "deployment" | "network" | "security" | "node" | "node_fallbacks" => {
                combined.entry(section).or_insert(section_val);
            }
            "storage" | "wallet" | "ingest_control" => {
                merge_subtable(combined, &section, section_val);
            }
            _ => {
                combined.insert(section, section_val);
            }
        }
    }
}

fn merge_subtable(combined: &mut toml::Table, section: &str, incoming: TomlValue) {
    let TomlValue::Table(incoming_tbl) = incoming else {
        return;
    };
    let entry = combined
        .entry(section.to_owned())
        .or_insert_with(|| TomlValue::Table(toml::Table::new()));
    let TomlValue::Table(target) = entry else {
        return;
    };
    merge_toml_tables(target, incoming_tbl);
}

fn merge_toml_tables(target: &mut toml::Table, incoming: toml::Table) {
    for (field, field_val) in incoming {
        match (target.get_mut(&field), field_val) {
            (Some(TomlValue::Table(existing)), TomlValue::Table(sub_incoming)) => {
                merge_toml_tables(existing, sub_incoming);
            }
            (_, other) => {
                target.entry(field).or_insert(other);
            }
        }
    }
}

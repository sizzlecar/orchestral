//! Interactive permission presets pairing sandbox boundaries with approval policy.

use serde::{Deserialize, Serialize};

use crate::agent_connector::{
    AgentApprovalMode, AgentFilesystemAccess, AgentNetworkAccess, AgentSessionPermissions,
};

/// Built-in permission preset pairing filesystem/network boundaries with approval policy.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(try_from = "String", into = "String")]
pub enum PermissionPreset {
    /// Read workspace files and run read-only sandboxed commands; mutations
    /// and network or escalated execution require approval.
    ReadOnly,
    /// Read and edit workspace files and run workspace-sandboxed commands;
    /// host escalation, ungranted network, and destructive actions require approval.
    #[default]
    Auto,
    /// Unrestricted host filesystem and network access without approval prompts.
    FullAccess,
}

impl PermissionPreset {
    pub const ALL: [Self; 3] = [Self::ReadOnly, Self::Auto, Self::FullAccess];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "read-only",
            Self::Auto => "auto",
            Self::FullAccess => "full-access",
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            Self::ReadOnly => "Read Only",
            Self::Auto => "Default",
            Self::FullAccess => "Full Access",
        }
    }

    pub const fn description(self) -> &'static str {
        match self {
            Self::ReadOnly => {
                "Read files in the current workspace and run read-only commands. Approval is required to edit files, run mutating commands, or access the internet."
            }
            Self::Auto => {
                "Read and edit files in the current workspace, and run commands. Approval is required to access the internet or edit other files."
            }
            Self::FullAccess => {
                "Edit files outside this workspace, run commands, and access the internet without asking for approval. Exercise caution when using."
            }
        }
    }

    pub const fn to_session_permissions(
        self,
        has_restricted_network_targets: bool,
    ) -> AgentSessionPermissions {
        match self {
            Self::ReadOnly => AgentSessionPermissions {
                filesystem: Some(AgentFilesystemAccess::ReadOnly),
                network: Some(if has_restricted_network_targets {
                    AgentNetworkAccess::Restricted
                } else {
                    AgentNetworkAccess::Disabled
                }),
                approvals: Some(AgentApprovalMode::OnRequest),
            },
            Self::Auto => AgentSessionPermissions {
                filesystem: Some(AgentFilesystemAccess::WorkspaceWrite),
                network: Some(if has_restricted_network_targets {
                    AgentNetworkAccess::Restricted
                } else {
                    AgentNetworkAccess::Disabled
                }),
                approvals: Some(AgentApprovalMode::OnRequest),
            },
            Self::FullAccess => AgentSessionPermissions {
                filesystem: Some(AgentFilesystemAccess::FullAccess),
                network: Some(AgentNetworkAccess::Enabled),
                approvals: Some(AgentApprovalMode::Never),
            },
        }
    }
}

impl std::fmt::Display for PermissionPreset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for PermissionPreset {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|preset| preset.as_str() == value)
            .ok_or_else(|| {
                format!(
                    "invalid permission preset '{value}'. Expected read-only, auto, or full-access"
                )
            })
    }
}

impl TryFrom<String> for PermissionPreset {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl From<PermissionPreset> for String {
    fn from(value: PermissionPreset) -> Self {
        value.as_str().to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permission_presets_round_trip_only_canonical_names() {
        for preset in PermissionPreset::ALL {
            let name = preset.as_str();
            assert_eq!(name.parse::<PermissionPreset>().unwrap(), preset);
            let serialized = serde_json::to_value(preset).unwrap();
            assert_eq!(serialized, name);
            assert_eq!(
                serde_json::from_value::<PermissionPreset>(serialized).unwrap(),
                preset
            );
            let config: crate::config::ToolsConfig =
                serde_yaml::from_str(&format!("permissions: {name}")).unwrap();
            assert_eq!(config.permissions, preset);
        }
    }

    #[test]
    fn invalid_permission_values_never_fall_back_or_expand_access() {
        for name in [
            "readonly",
            "read_only",
            "default",
            "workspace-write",
            "workspace_write",
            "full",
            "full_access",
            "danger-full-access",
            "danger_full_access",
            "FULL-ACCESS",
            "unknown",
            "",
        ] {
            assert!(name.parse::<PermissionPreset>().is_err(), "{name}");
            assert!(
                serde_yaml::from_str::<crate::config::ToolsConfig>(&format!(
                    "permissions: '{name}'"
                ))
                .is_err(),
                "{name}"
            );
        }
    }
}

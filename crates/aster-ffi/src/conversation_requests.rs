//! Approval/question capabilities preserve the adapter's complete canonical token.
use crate::{AsterError, ChatField, ChatValue};
use aster_codex_protocol as protocol;

#[derive(Clone, Debug, uniffi::Enum)]
pub enum ChatRequestId {
    String { value: String },
    Integer { value: i64 },
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatRequestToken {
    pub generation: String,
    pub request_id: ChatRequestId,
    pub thread_id: String,
    pub turn_id: String,
    pub item_id: String,
    pub ordinal: u64,
}
impl From<protocol::ServerRequestToken> for ChatRequestToken {
    fn from(v: protocol::ServerRequestToken) -> Self {
        Self {
            generation: v.generation.to_string(),
            request_id: match v.request_id {
                protocol::RequestId::String(value) => ChatRequestId::String { value },
                protocol::RequestId::Integer(value) => ChatRequestId::Integer { value },
            },
            thread_id: v.thread_id,
            turn_id: v.turn_id,
            item_id: v.item_id,
            ordinal: v.ordinal,
        }
    }
}
impl TryFrom<ChatRequestToken> for protocol::ServerRequestToken {
    type Error = AsterError;
    fn try_from(v: ChatRequestToken) -> Result<Self, Self::Error> {
        let token = Self {
            generation: aster_client::execution::wire::generation(v.generation)?,
            request_id: match v.request_id {
                ChatRequestId::String { value } => protocol::RequestId::String(value),
                ChatRequestId::Integer { value } => protocol::RequestId::Integer(value),
            },
            thread_id: v.thread_id,
            turn_id: v.turn_id,
            item_id: v.item_id,
            ordinal: v.ordinal,
        };
        aster_client::execution::command::validate_token(&token)?;
        Ok(token)
    }
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatTurnTarget {
    pub generation: String,
    pub thread_id: String,
    pub turn_id: String,
}
impl From<protocol::TurnTarget> for ChatTurnTarget {
    fn from(value: protocol::TurnTarget) -> Self {
        Self {
            generation: value.generation.to_string(),
            thread_id: value.thread_id,
            turn_id: value.turn_id,
        }
    }
}
impl TryFrom<ChatTurnTarget> for protocol::TurnTarget {
    type Error = AsterError;
    fn try_from(v: ChatTurnTarget) -> Result<Self, Self::Error> {
        Ok(Self {
            generation: aster_client::execution::wire::generation(v.generation)?,
            thread_id: v.thread_id,
            turn_id: v.turn_id,
        })
    }
}
#[derive(Clone, Debug, uniffi::Enum)]
pub enum ChatCommandDecision {
    Accept,
    AcceptForSession,
    Decline,
    Cancel,
    AcceptWithExecpolicyAmendment { amendment: Vec<String> },
    ApplyNetworkPolicyAmendment { host: String, allow: bool },
}
impl From<ChatCommandDecision> for protocol::CommandDecision {
    fn from(v: ChatCommandDecision) -> Self {
        match v {
            ChatCommandDecision::Accept => Self::Accept,
            ChatCommandDecision::AcceptForSession => Self::AcceptForSession,
            ChatCommandDecision::Decline => Self::Decline,
            ChatCommandDecision::Cancel => Self::Cancel,
            ChatCommandDecision::AcceptWithExecpolicyAmendment { amendment } => {
                Self::AcceptWithExecpolicyAmendment {
                    execpolicy_amendment: amendment,
                }
            }
            ChatCommandDecision::ApplyNetworkPolicyAmendment { host, allow } => {
                Self::ApplyNetworkPolicyAmendment {
                    network_policy_amendment: protocol::NetworkPolicyAmendment {
                        host,
                        action: if allow {
                            protocol::NetworkPolicyAction::Allow
                        } else {
                            protocol::NetworkPolicyAction::Deny
                        },
                    },
                }
            }
        }
    }
}
impl From<protocol::CommandDecision> for ChatCommandDecision {
    fn from(v: protocol::CommandDecision) -> Self {
        match v {
            protocol::CommandDecision::Accept => Self::Accept,
            protocol::CommandDecision::AcceptForSession => Self::AcceptForSession,
            protocol::CommandDecision::Decline => Self::Decline,
            protocol::CommandDecision::Cancel => Self::Cancel,
            protocol::CommandDecision::AcceptWithExecpolicyAmendment {
                execpolicy_amendment,
            } => Self::AcceptWithExecpolicyAmendment {
                amendment: execpolicy_amendment,
            },
            protocol::CommandDecision::ApplyNetworkPolicyAmendment {
                network_policy_amendment,
            } => Self::ApplyNetworkPolicyAmendment {
                host: network_policy_amendment.host,
                allow: network_policy_amendment.action == protocol::NetworkPolicyAction::Allow,
            },
        }
    }
}
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatFileDecision {
    Accept,
    AcceptForSession,
    Decline,
    Cancel,
}
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatPermissionScope {
    Turn,
    Session,
}
#[derive(Clone, Debug, uniffi::Enum)]
pub enum ChatApprovalResponse {
    Command {
        decision: ChatCommandDecision,
    },
    FileChange {
        decision: ChatFileDecision,
    },
    DeclinePermissions,
    GrantPermissions {
        scope: ChatPermissionScope,
        strict_auto_review: bool,
    },
}
impl From<ChatApprovalResponse> for aster_client::execution::command::ApprovalResponse {
    fn from(v: ChatApprovalResponse) -> Self {
        match v {
            ChatApprovalResponse::Command { decision } => Self::Command(decision.into()),
            ChatApprovalResponse::FileChange { decision } => Self::FileChange(match decision {
                ChatFileDecision::Accept => protocol::FileChangeDecision::Accept,
                ChatFileDecision::AcceptForSession => {
                    protocol::FileChangeDecision::AcceptForSession
                }
                ChatFileDecision::Decline => protocol::FileChangeDecision::Decline,
                ChatFileDecision::Cancel => protocol::FileChangeDecision::Cancel,
            }),
            ChatApprovalResponse::DeclinePermissions => {
                Self::Permissions(protocol::PermissionDecision::Decline)
            }
            ChatApprovalResponse::GrantPermissions {
                scope,
                strict_auto_review,
            } => Self::Permissions(protocol::PermissionDecision::Grant {
                scope: match scope {
                    ChatPermissionScope::Turn => protocol::PermissionScope::Turn,
                    ChatPermissionScope::Session => protocol::PermissionScope::Session,
                },
                strict_auto_review,
            }),
        }
    }
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatAnswer {
    pub question_id: String,
    pub answers: Vec<String>,
}
pub(crate) fn answers(values: Vec<ChatAnswer>) -> Result<protocol::Answers, AsterError> {
    let mut answers = protocol::Answers::new();
    for value in values {
        if answers
            .insert(
                value.question_id,
                protocol::Answer {
                    answers: value.answers,
                },
            )
            .is_some()
        {
            return Err(
                weft_core::ConnectError::invalid_argument("duplicate question answer").into(),
            );
        }
    }
    Ok(answers)
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatQuestionOption {
    pub label: String,
    pub description: String,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatQuestion {
    pub id: String,
    pub header: String,
    pub question: String,
    pub is_other: bool,
    pub is_secret: bool,
    pub options: Option<Vec<ChatQuestionOption>>,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatNetworkAmendment {
    pub host: String,
    pub allow: bool,
}
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatNetworkProtocol {
    Http,
    Https,
    Socks5Tcp,
    Socks5Udp,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatNetworkContext {
    pub host: String,
    pub protocol: ChatNetworkProtocol,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatNetworkPermissions {
    pub enabled: Option<bool>,
}
#[derive(Clone, Copy, Debug, uniffi::Enum)]
pub enum ChatFileAccess {
    Read,
    Write,
    Deny,
}
#[derive(Clone, Debug, uniffi::Enum)]
pub enum ChatFilePath {
    Path {
        path: String,
    },
    GlobPattern {
        pattern: String,
    },
    Root,
    Minimal,
    ProjectRoots {
        subpath: Option<String>,
    },
    Tmpdir,
    SlashTmp,
    Unknown {
        path: String,
        subpath: Option<String>,
    },
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatFilePermission {
    pub path: ChatFilePath,
    pub access: ChatFileAccess,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatFilePermissions {
    pub entries: Option<Vec<ChatFilePermission>>,
    pub glob_scan_max_depth: Option<u32>,
    pub read: Option<Vec<String>>,
    pub write: Option<Vec<String>>,
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatPermissionProfile {
    pub network: Option<ChatNetworkPermissions>,
    pub file_system: Option<ChatFilePermissions>,
}
impl From<protocol::PermissionProfile> for ChatPermissionProfile {
    fn from(v: protocol::PermissionProfile) -> Self {
        Self {
            network: v
                .network
                .map(|v| ChatNetworkPermissions { enabled: v.enabled }),
            file_system: v.file_system.map(|v| ChatFilePermissions {
                entries: v.entries.map(|v| {
                    v.into_iter()
                        .map(|v| ChatFilePermission {
                            access: match v.access {
                                protocol::FileSystemAccess::Read => ChatFileAccess::Read,
                                protocol::FileSystemAccess::Write => ChatFileAccess::Write,
                                protocol::FileSystemAccess::Deny => ChatFileAccess::Deny,
                            },
                            path: match v.path {
                                protocol::FileSystemPath::Path { path } => {
                                    ChatFilePath::Path { path }
                                }
                                protocol::FileSystemPath::GlobPattern { pattern } => {
                                    ChatFilePath::GlobPattern { pattern }
                                }
                                protocol::FileSystemPath::Special { value } => match value {
                                    protocol::FileSystemSpecialPath::Root => ChatFilePath::Root,
                                    protocol::FileSystemSpecialPath::Minimal => {
                                        ChatFilePath::Minimal
                                    }
                                    protocol::FileSystemSpecialPath::ProjectRoots { subpath } => {
                                        ChatFilePath::ProjectRoots { subpath }
                                    }
                                    protocol::FileSystemSpecialPath::Tmpdir => ChatFilePath::Tmpdir,
                                    protocol::FileSystemSpecialPath::SlashTmp => {
                                        ChatFilePath::SlashTmp
                                    }
                                    protocol::FileSystemSpecialPath::Unknown { path, subpath } => {
                                        ChatFilePath::Unknown { path, subpath }
                                    }
                                },
                            },
                        })
                        .collect()
                }),
                glob_scan_max_depth: v.glob_scan_max_depth,
                read: v.read,
                write: v.write,
            }),
        }
    }
}
#[derive(Clone, Debug, uniffi::Enum)]
pub enum ChatRequestContent {
    CommandApproval {
        started_at_ms: i64,
        approval_id: Option<String>,
        reason: Option<String>,
        command: Option<String>,
        cwd: Option<String>,
        available_decisions: Option<Vec<ChatCommandDecision>>,
        proposed_execpolicy_amendment: Option<Vec<String>>,
        proposed_network_policy_amendments: Option<Vec<ChatNetworkAmendment>>,
        network_approval_context: Option<ChatNetworkContext>,
        additional_permissions: Option<ChatPermissionProfile>,
        fields: Vec<ChatField>,
    },
    FileChangeApproval {
        started_at_ms: i64,
        reason: Option<String>,
        grant_root: Option<String>,
    },
    UserInput {
        questions: Vec<ChatQuestion>,
        auto_resolution_ms: Option<u64>,
    },
    PermissionsApproval {
        started_at_ms: i64,
        cwd: String,
        reason: Option<String>,
        permissions: ChatPermissionProfile,
        environment_id: Option<String>,
    },
}
#[derive(Clone, Debug, uniffi::Record)]
pub struct ChatPendingRequest {
    pub conversation_id: String,
    pub token: ChatRequestToken,
    pub content: ChatRequestContent,
    pub responding: bool,
}
impl From<aster_client::execution::PendingRequest> for ChatPendingRequest {
    fn from(v: aster_client::execution::PendingRequest) -> Self {
        Self {
            conversation_id: v.conversation_id,
            token: v.token.into(),
            responding: v.responding,
            content: match v.request.as_ref().clone() {
                protocol::ServerRequest::CommandApproval(v) => {
                    ChatRequestContent::CommandApproval {
                        started_at_ms: v.started_at_ms,
                        approval_id: v.approval_id,
                        reason: v.reason,
                        command: v.command,
                        cwd: v.cwd,
                        available_decisions: v
                            .available_decisions
                            .map(|v| v.into_iter().map(Into::into).collect()),
                        proposed_execpolicy_amendment: v.proposed_execpolicy_amendment,
                        proposed_network_policy_amendments: v
                            .proposed_network_policy_amendments
                            .map(|v| {
                                v.into_iter()
                                    .map(|v| ChatNetworkAmendment {
                                        host: v.host,
                                        allow: v.action == protocol::NetworkPolicyAction::Allow,
                                    })
                                    .collect()
                            }),
                        network_approval_context: v.network_approval_context.map(|v| {
                            ChatNetworkContext {
                                host: v.host,
                                protocol: match v.protocol {
                                    protocol::NetworkProtocol::Http => ChatNetworkProtocol::Http,
                                    protocol::NetworkProtocol::Https => ChatNetworkProtocol::Https,
                                    protocol::NetworkProtocol::Socks5Tcp => {
                                        ChatNetworkProtocol::Socks5Tcp
                                    }
                                    protocol::NetworkProtocol::Socks5Udp => {
                                        ChatNetworkProtocol::Socks5Udp
                                    }
                                },
                            }
                        }),
                        additional_permissions: v.additional_permissions.map(Into::into),
                        fields: v
                            .fields
                            .into_iter()
                            .map(|(key, value)| ChatField {
                                key,
                                value: json(value),
                            })
                            .collect(),
                    }
                }
                protocol::ServerRequest::FileChangeApproval(v) => {
                    ChatRequestContent::FileChangeApproval {
                        started_at_ms: v.started_at_ms,
                        reason: v.reason,
                        grant_root: v.grant_root,
                    }
                }
                protocol::ServerRequest::UserInput(v) => ChatRequestContent::UserInput {
                    auto_resolution_ms: v.auto_resolution_ms,
                    questions: v
                        .questions
                        .into_iter()
                        .map(|v| ChatQuestion {
                            id: v.id,
                            header: v.header,
                            question: v.question,
                            is_other: v.is_other,
                            is_secret: v.is_secret,
                            options: v.options.map(|v| {
                                v.into_iter()
                                    .map(|v| ChatQuestionOption {
                                        label: v.label,
                                        description: v.description,
                                    })
                                    .collect()
                            }),
                        })
                        .collect(),
                },
                protocol::ServerRequest::PermissionsApproval(v) => {
                    ChatRequestContent::PermissionsApproval {
                        started_at_ms: v.started_at_ms,
                        cwd: v.cwd,
                        reason: v.reason,
                        permissions: v.permissions.into(),
                        environment_id: v.environment_id,
                    }
                }
            },
        }
    }
}

fn json(v: serde_json::Value) -> ChatValue {
    match v {
        serde_json::Value::Null => ChatValue::Null,
        serde_json::Value::Bool(value) => ChatValue::Bool { value },
        serde_json::Value::Number(value) => match value.as_i64() {
            Some(value) => ChatValue::Integer { value },
            None => ChatValue::Number {
                decimal: value.to_string(),
            },
        },
        serde_json::Value::String(value) => ChatValue::Text { value },
        serde_json::Value::Array(values) => ChatValue::List {
            values: values.into_iter().map(json).collect(),
        },
        serde_json::Value::Object(fields) => ChatValue::Map {
            fields: fields
                .into_iter()
                .map(|(key, value)| ChatField {
                    key,
                    value: json(value),
                })
                .collect(),
        },
    }
}

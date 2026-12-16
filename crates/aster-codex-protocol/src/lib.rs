//! Typed subset of the installed 0.142.5 schema. Unmodeled response fields are
//! retained verbatim; they are never reinterpreted as successful execution.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

mod notifications;
pub use notifications::*;

pub type Fields = BTreeMap<String, Value>;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(transparent)]
pub struct Generation(pub Uuid);

impl std::fmt::Display for Generation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(untagged)]
pub enum RequestId {
    String(String),
    Integer(i64),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct RequestKey {
    pub generation: Generation,
    pub id: RequestId,
}

/// Persist this complete token with an approval/question. Its ordinal also
/// rejects an old answer if the server reuses an ID within the same process.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ServerRequestToken {
    pub generation: Generation,
    pub request_id: RequestId,
    pub thread_id: String,
    pub turn_id: String,
    pub item_id: String,
    pub ordinal: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TurnTarget {
    pub generation: Generation,
    pub thread_id: String,
    pub turn_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeResponse {
    pub user_agent: String,
    pub codex_home: String,
    pub platform_family: String,
    pub platform_os: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum ApprovalPolicy {
    Untrusted,
    OnFailure,
    OnRequest,
    Never,
    Granular {
        sandbox_approval: bool,
        rules: bool,
        mcp_elicitations: bool,
        #[serde(default)]
        request_permissions: bool,
        #[serde(default)]
        skill_approval: bool,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum SandboxMode {
    ReadOnly,
    WorkspaceWrite,
    DangerFullAccess,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadStartParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model_provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_policy: Option<ApprovalPolicy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<SandboxMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base_instructions: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub developer_instructions: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ephemeral: Option<bool>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadResumeParams {
    pub thread_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_policy: Option<ApprovalPolicy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<SandboxMode>,
    #[serde(default)]
    pub exclude_turns: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadReadParams {
    pub thread_id: String,
    #[serde(default)]
    pub include_turns: bool,
}

/// Text is the only outgoing input supported by Aster's first product scope.
/// Other Codex input kinds are retained on incoming items in `fields`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum UserInput {
    Text { text: String },
}

impl UserInput {
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text { text: text.into() }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnStartParams {
    pub thread_id: String,
    pub input: Vec<UserInput>,
    /// Correlation only: Codex does not promise idempotent turn/start for this ID.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_user_message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnSteerParams {
    pub thread_id: String,
    pub expected_turn_id: String,
    pub input: Vec<UserInput>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_user_message_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnInterruptParams {
    pub thread_id: String,
    pub turn_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadResponse {
    pub thread: Thread,
    pub model: String,
    pub model_provider: String,
    pub cwd: String,
    pub approval_policy: ApprovalPolicy,
    pub approvals_reviewer: String,
    pub sandbox: Value,
    #[serde(flatten)]
    pub fields: Fields,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ThreadReadResponse {
    pub thread: Thread,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Thread {
    pub id: String,
    pub session_id: String,
    pub cli_version: String,
    pub cwd: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub ephemeral: bool,
    pub model_provider: String,
    pub preview: String,
    pub source: Value,
    pub status: ThreadStatus,
    pub turns: Vec<Turn>,
    #[serde(flatten)]
    pub fields: Fields,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ThreadStatus {
    NotLoaded,
    Idle,
    SystemError,
    Active {
        #[serde(rename = "activeFlags")]
        active_flags: Vec<ThreadActiveFlag>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ThreadActiveFlag {
    WaitingOnApproval,
    WaitingOnUserInput,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TurnResponse {
    pub turn: Turn,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnSteerResponse {
    pub turn_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Turn {
    pub id: String,
    pub status: TurnStatus,
    pub items: Vec<ThreadItem>,
    pub error: Option<TurnError>,
    #[serde(flatten)]
    pub fields: Fields,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum TurnStatus {
    Completed,
    Interrupted,
    Failed,
    InProgress,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnError {
    pub message: String,
    pub additional_details: Option<String>,
    pub codex_error_info: Option<Value>,
}

/// All item content is preserved. Interpretation/persistence of each tool's
/// fields belongs to the conversation owner, not the transport adapter.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ThreadItem {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: ThreadItemKind,
    #[serde(flatten)]
    pub fields: Fields,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ThreadItemKind {
    UserMessage,
    HookPrompt,
    AgentMessage,
    Plan,
    Reasoning,
    CommandExecution,
    FileChange,
    McpToolCall,
    DynamicToolCall,
    CollabAgentToolCall,
    SubAgentActivity,
    WebSearch,
    ImageView,
    Sleep,
    ImageGeneration,
    EnteredReviewMode,
    ExitedReviewMode,
    ContextCompaction,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum CommandDecision {
    Accept,
    AcceptForSession,
    Decline,
    Cancel,
    AcceptWithExecpolicyAmendment {
        execpolicy_amendment: Vec<String>,
    },
    ApplyNetworkPolicyAmendment {
        network_policy_amendment: NetworkPolicyAmendment,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct NetworkPolicyAmendment {
    pub host: String,
    pub action: NetworkPolicyAction,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum NetworkPolicyAction {
    Allow,
    Deny,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum FileChangeDecision {
    Accept,
    AcceptForSession,
    Decline,
    Cancel,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestContext {
    pub thread_id: String,
    pub turn_id: String,
    pub item_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandApproval {
    #[serde(flatten)]
    pub context: RequestContext,
    pub started_at_ms: i64,
    pub approval_id: Option<String>,
    pub reason: Option<String>,
    pub command: Option<String>,
    pub cwd: Option<String>,
    pub available_decisions: Option<Vec<CommandDecision>>,
    pub proposed_execpolicy_amendment: Option<Vec<String>>,
    pub proposed_network_policy_amendments: Option<Vec<NetworkPolicyAmendment>>,
    pub network_approval_context: Option<NetworkApprovalContext>,
    pub additional_permissions: Option<PermissionProfile>,
    #[serde(flatten)]
    pub fields: Fields,
}

impl CommandApproval {
    fn matches_proposal(&self, choice: &CommandDecision) -> bool {
        match choice {
            CommandDecision::AcceptWithExecpolicyAmendment {
                execpolicy_amendment,
            } => self.proposed_execpolicy_amendment.as_ref() == Some(execpolicy_amendment),
            CommandDecision::ApplyNetworkPolicyAmendment {
                network_policy_amendment,
            } => self
                .proposed_network_policy_amendments
                .as_ref()
                .is_some_and(|values| values.contains(network_policy_amendment)),
            _ => true,
        }
    }

    pub fn allows(&self, choice: &CommandDecision) -> bool {
        self.available_decisions
            .as_ref()
            .is_none_or(|values| values.contains(choice))
            && self.matches_proposal(choice)
    }

    /// An explicit list, including an empty one, restricts the protocol choices.
    /// A policy change must also match a proposal from this request.
    pub fn decisions(&self) -> Vec<CommandDecision> {
        use CommandDecision::*;
        if let Some(choices) = &self.available_decisions {
            return choices
                .iter()
                .filter(|choice| self.matches_proposal(choice))
                .cloned()
                .collect();
        }
        let mut choices = vec![Accept, AcceptForSession, Decline, Cancel];
        if let Some(value) = &self.proposed_execpolicy_amendment {
            choices.push(AcceptWithExecpolicyAmendment {
                execpolicy_amendment: value.clone(),
            });
        }
        if let Some(values) = &self.proposed_network_policy_amendments {
            choices.extend(values.iter().cloned().map(|network_policy_amendment| {
                ApplyNetworkPolicyAmendment {
                    network_policy_amendment,
                }
            }));
        }
        choices
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NetworkApprovalContext {
    pub host: String,
    pub protocol: NetworkProtocol,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NetworkProtocol {
    Http,
    Https,
    Socks5Tcp,
    Socks5Udp,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileChangeApproval {
    #[serde(flatten)]
    pub context: RequestContext,
    pub started_at_ms: i64,
    pub reason: Option<String>,
    pub grant_root: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserInputRequest {
    #[serde(flatten)]
    pub context: RequestContext,
    pub questions: Vec<Question>,
    pub auto_resolution_ms: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Question {
    pub id: String,
    pub header: String,
    pub question: String,
    #[serde(default)]
    pub is_other: bool,
    #[serde(default)]
    pub is_secret: bool,
    pub options: Option<Vec<QuestionOption>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QuestionOption {
    pub label: String,
    pub description: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Answer {
    pub answers: Vec<String>,
}

pub type Answers = BTreeMap<String, Answer>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionsApproval {
    #[serde(flatten)]
    pub context: RequestContext,
    pub started_at_ms: i64,
    pub cwd: String,
    pub reason: Option<String>,
    pub permissions: PermissionProfile,
    pub environment_id: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionProfile {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network: Option<NetworkPermissions>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_system: Option<FileSystemPermissions>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NetworkPermissions {
    pub enabled: Option<bool>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSystemPermissions {
    pub entries: Option<Vec<FileSystemEntry>>,
    pub glob_scan_max_depth: Option<u32>,
    pub read: Option<Vec<String>>,
    pub write: Option<Vec<String>>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FileSystemEntry {
    pub path: FileSystemPath,
    pub access: FileSystemAccess,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileSystemAccess {
    Read,
    Write,
    Deny,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FileSystemPath {
    Path { path: String },
    GlobPattern { pattern: String },
    Special { value: FileSystemSpecialPath },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FileSystemSpecialPath {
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

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PermissionScope {
    Turn,
    Session,
}

/// Grants can only copy the requested profile; the response cannot widen it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PermissionDecision {
    Decline,
    Grant {
        scope: PermissionScope,
        strict_auto_review: bool,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ServerRequest {
    CommandApproval(CommandApproval),
    FileChangeApproval(FileChangeApproval),
    UserInput(UserInputRequest),
    PermissionsApproval(PermissionsApproval),
}

impl ServerRequest {
    pub fn context(&self) -> &RequestContext {
        match self {
            Self::CommandApproval(p) => &p.context,
            Self::FileChangeApproval(p) => &p.context,
            Self::UserInput(p) => &p.context,
            Self::PermissionsApproval(p) => &p.context,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub enum ServerResponse {
    Command(CommandDecision),
    FileChange(FileChangeDecision),
    UserInput(Answers),
    Permissions(PermissionDecision),
}

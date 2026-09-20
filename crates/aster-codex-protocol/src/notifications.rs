use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Fields, RequestContext, RequestId, Thread, ThreadItem, Turn, TurnError};

#[derive(Clone, Debug)]
pub enum Notification {
    ThreadStarted(ThreadStarted),
    TurnStarted(TurnNotification),
    TurnCompleted(TurnNotification),
    ItemStarted(ItemNotification),
    ItemCompleted(ItemNotification),
    AgentMessageDelta(TextDelta),
    ReasoningTextDelta(TextDelta),
    ReasoningSummaryDelta(TextDelta),
    PlanDelta(TextDelta),
    CommandOutputDelta(TextDelta),
    FileChangeOutputDelta(TextDelta),
    Error(ErrorNotification),
    ServerRequestResolved(ServerRequestResolved),
    /// Other installed protocol events are delivered intact, within the same
    /// resource bounds. They do not imply turn completion or a successful RPC.
    Other {
        method: String,
        params: Value,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ThreadStarted {
    pub thread: Thread,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnNotification {
    pub thread_id: String,
    pub turn: Turn,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemNotification {
    pub thread_id: String,
    pub turn_id: String,
    pub item: ThreadItem,
    #[serde(flatten)]
    pub fields: Fields,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TextDelta {
    #[serde(flatten)]
    pub context: RequestContext,
    pub delta: String,
    #[serde(flatten)]
    pub fields: Fields,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorNotification {
    pub thread_id: String,
    pub turn_id: String,
    pub error: TurnError,
    pub will_retry: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerRequestResolved {
    pub thread_id: String,
    pub request_id: RequestId,
}

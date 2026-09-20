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

pub(crate) fn decode_notification(
    method: String,
    params: Value,
) -> Result<Notification, crate::Failure> {
    use Notification::*;
    macro_rules! decode {
        ($variant:ident) => {
            serde_json::from_value(params)
                .map($variant)
                .map_err(|_| crate::Failure::Protocol("invalid notification payload"))
        };
    }
    match method.as_str() {
        "thread/started" => decode!(ThreadStarted),
        "turn/started" => decode!(TurnStarted),
        "turn/completed" => decode!(TurnCompleted),
        "item/started" => decode!(ItemStarted),
        "item/completed" => decode!(ItemCompleted),
        "item/agentMessage/delta" => decode!(AgentMessageDelta),
        "item/reasoning/textDelta" => decode!(ReasoningTextDelta),
        "item/reasoning/summaryTextDelta" => decode!(ReasoningSummaryDelta),
        "item/plan/delta" => decode!(PlanDelta),
        "item/commandExecution/outputDelta" => decode!(CommandOutputDelta),
        "item/fileChange/outputDelta" => decode!(FileChangeOutputDelta),
        "error" => decode!(Error),
        "serverRequest/resolved" => decode!(ServerRequestResolved),
        _ => Ok(Other { method, params }),
    }
}

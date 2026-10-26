//! A local execution binding is not a LAN route or a RouteSession.
use super::*;
use futures::{StreamExt, stream::BoxStream};
use weft_core::peer::{RouteKind, RouteLease};

pub(super) enum Connection {
    Direct(ExecutionClient),
    Routed(Arc<RouteSession>),
}

pub(super) enum Lease {
    Direct(ExecutionClient),
    Routed(RouteLease),
}

impl Connection {
    pub fn current(&self) -> Option<Lease> {
        match self {
            Self::Direct(execution) => Some(Lease::Direct(execution.clone())),
            Self::Routed(route) => route.current().map(Lease::Routed),
        }
    }
    pub fn status(&self) -> Option<RouteStatus> {
        match self {
            Self::Direct(_) => None,
            Self::Routed(route) => Some(route.status()),
        }
    }
    pub fn changes(&self) -> BoxStream<'static, ()> {
        match self {
            Self::Direct(_) => Box::pin(futures::stream::pending()),
            Self::Routed(route) => Box::pin(route.watch().map(|_| ())),
        }
    }
}
impl Lease {
    // Zero denotes the single daemon-owned binding, never a RouteSession generation.
    pub fn generation(&self) -> u64 {
        match self {
            Self::Direct(_) => 0,
            Self::Routed(lease) => lease.generation,
        }
    }
    pub fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Direct(a), Self::Direct(b)) => a.target() == b.target(),
            (Self::Routed(a), Self::Routed(b)) => {
                a.generation == b.generation
                    && a.kind == b.kind
                    && a.target_node_id == b.target_node_id
            }
            _ => false,
        }
    }
    pub fn execution(&self, target: &RelayTarget) -> Result<ExecutionClient> {
        match self {
            Self::Direct(execution) => Ok(execution.clone()),
            Self::Routed(lease) => Ok(ExecutionClient::connect(
                lease.client(),
                target.workspace_id.clone(),
                target.node_id.clone(),
            )?),
        }
    }
    pub fn cloud(&self) -> Option<&RouteLease> {
        match self {
            Self::Routed(lease) if lease.kind == RouteKind::Cloud => Some(lease),
            _ => None,
        }
    }
}

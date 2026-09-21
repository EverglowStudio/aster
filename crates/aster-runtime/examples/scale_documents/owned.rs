use super::report::{
    Context, Failure, Result, closed_resources, elapsed, emit, require, resources,
};
use aster_core::publisher::Publisher;
use serde_json::{Value, json};
use std::{sync::Arc, time::Instant};
use weft_core::service::Owner;

#[derive(Default)]
pub struct Owned {
    pub owner: Option<Arc<Owner>>,
    pub publisher: Option<Publisher>,
}

impl Owned {
    pub fn owner(&self) -> Result<&Arc<Owner>> {
        self.owner
            .as_ref()
            .ok_or_else(|| Failure::check("driver", "owner_not_open"))
    }

    pub fn publisher(&self) -> Result<&Publisher> {
        self.publisher
            .as_ref()
            .ok_or_else(|| Failure::check("driver", "publisher_not_open"))
    }

    pub fn publisher_mut(&mut self) -> Result<&mut Publisher> {
        self.publisher
            .as_mut()
            .ok_or_else(|| Failure::check("driver", "publisher_not_open"))
    }

    pub async fn open(
        &mut self,
        url: &str,
        existing: bool,
        phase: &'static str,
        cycle: Option<usize>,
    ) -> Result<()> {
        require(
            self.owner.is_none() && self.publisher.is_none(),
            phase,
            "already_open",
        )?;
        let start = Instant::now();
        // Retain each acquired handle immediately so the outer error path can close it.
        self.owner = Some(if existing {
            Box::pin(Owner::open_existing(url)).await.at(phase)?
        } else {
            Box::pin(Owner::open(url)).await.at(phase)?
        });
        let owner_ns = elapsed(start);
        let publisher_start = Instant::now();
        self.publisher = Some(
            Box::pin(Publisher::open(
                self.owner()?.clone(),
                super::measure::WORKSPACE.into(),
            ))
            .await
            .at(phase)?,
        );
        let publisher_ns = elapsed(publisher_start);
        emit(
            "phase",
            phase,
            json!({
                "elapsed_ns": elapsed(start), "owner_open_ns": owner_ns,
                "publisher_open_ns": publisher_ns, "strict_existing": existing,
                "cycle": cycle, "resources": resources(self.owner()?),
            }),
        )
    }

    pub async fn close(&mut self, phase: &'static str, cycle: Option<usize>) -> Result<()> {
        if self.owner.is_none() && self.publisher.is_none() {
            return Ok(());
        }
        let start = Instant::now();
        let mut first: Option<Failure> = None;
        let mut publisher_closed = None;
        let mut owner_closed = None;
        let mut publisher_ns = None;
        let mut owner_ns = None;
        let mut before = Value::Null;
        let mut after = Value::Null;
        let mut released = None;
        if let Some(mut publisher) = self.publisher.take() {
            let start = Instant::now();
            let result = publisher.close().await.at(phase);
            publisher_ns = Some(elapsed(start));
            publisher_closed = Some(result.is_ok());
            retain(&mut first, result);
            drop(publisher);
        }
        if let Some(owner) = self.owner.take() {
            before = resources(&owner);
            let start = Instant::now();
            let result = owner.close().await.at(phase);
            owner_ns = Some(elapsed(start));
            owner_closed = Some(result.is_ok());
            retain(&mut first, result);
            after = resources(&owner);
            retain(
                &mut first,
                require(
                    closed_resources(&owner),
                    phase,
                    "owner_resources_after_close",
                ),
            );
            let weak = Arc::downgrade(&owner);
            drop(owner);
            let is_released = weak.upgrade().is_none();
            released = Some(is_released);
            retain(
                &mut first,
                require(is_released, phase, "owner_handle_retained"),
            );
        }
        retain(
            &mut first,
            emit(
                "close",
                phase,
                json!({
                    "elapsed_ns": elapsed(start), "cycle": cycle,
                    "publisher_close_ns": publisher_ns, "owner_close_ns": owner_ns,
                    "publisher_close_succeeded": publisher_closed, "owner_close_succeeded": owner_closed,
                    "owner_handle_released": released, "before_owner_close": before, "after_owner_close": after,
                }),
            ),
        );
        first.map_or(Ok(()), Err)
    }
}

fn retain(first: &mut Option<Failure>, result: Result<()>) {
    if let Err(error) = result {
        match first {
            Some(first) => first.cleanup.push(error),
            None => *first = Some(error),
        }
    }
}

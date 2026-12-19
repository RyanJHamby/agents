use a2a::{JsonRpcId, StreamResponse};
use lk_agents_abi::a2a::door::{DoorError, DoorFrame};
use lk_agents_abi::a2a::turn::TurnEvent;
use lk_agents_core::a2a::wire::{self, Delivery, Publication};
use lk_agents_storage::thread::schema::TaskRow;
use std::sync::{Arc, Weak};
use tokio::sync::Mutex;

use lk_agents_net::clock::unix_now_ms;
use lk_agents_storage::shortuuid;

/// A response's frames; a client that stopped reading needs none of them.
pub type Sender = lk_agents_net::outbox::Outbox<Result<DoorFrame, DoorError>>;

/// Only fresh, server-assigned tasks on this door have a route. A second
/// request can own the lease and execute their handlers in the same context.
#[derive(Default)]
pub(super) struct Observers(parking_lot::Mutex<std::collections::HashMap<String, Weak<Publisher>>>);

pub struct Publisher {
    observers: Option<(Arc<Observers>, String)>,
    request_id: JsonRpcId,
    context: String,
    /// The task a continuation names, announced in place of its receipt.
    continuing: Option<String>,
    state: Mutex<(Publication, Option<Sender>)>,
}

impl Drop for Publisher {
    fn drop(&mut self) {
        if let Some((observers, id)) = &self.observers {
            observers.0.lock().remove(id);
        }
    }
}

impl Publisher {
    pub(super) fn register(mut self, observers: Arc<Observers>, id: String) -> Arc<Self> {
        self.observers = Some((observers.clone(), id.clone()));
        let publisher = Arc::new(self);
        observers.0.lock().insert(id, Arc::downgrade(&publisher));
        publisher
    }

    pub(crate) fn for_task(self: &Arc<Self>, id: &str) -> Arc<Self> {
        if let Some((observers, own)) = &self.observers
            && id != own
        {
            let peer = observers.0.lock().get(id).and_then(Weak::upgrade);
            if let Some(peer) = peer
                && peer.context == self.context
            {
                return peer;
            }
        }
        self.clone()
    }

    pub fn new(
        request_id: JsonRpcId,
        context: String,
        continuing: Option<String>,
        sender: Option<Sender>,
    ) -> Self {
        let publication = Publication::new(shortuuid("art_"));
        Self {
            observers: None,
            request_id,
            context,
            continuing,
            state: Mutex::new((publication, sender)),
        }
    }

    fn emit(
        &self,
        sender: &mut Option<Sender>,
        events: impl IntoIterator<Item = StreamResponse>,
        task_id: &str,
    ) {
        for event in events {
            let frame = wire::success(self.request_id.clone(), event, None);
            let Some(outbox) = sender.as_ref() else { break };
            let attached = match wire::deliver(self.request_id.clone(), frame, outbox.capacity()) {
                Delivery::Send(frame) => outbox.try_send(Ok(frame)),
                Delivery::Detach(failure) => {
                    let sent = outbox.try_send(Ok(failure));
                    debug_assert!(sent, "the last slot is kept for the detaching error");
                    log::warn!(target: lk_agents_abi::LOG_TARGET, taskId = task_id; "detached a slow A2A observer");
                    false
                }
            };
            if !attached {
                *sender = None;
            }
        }
    }

    /// The turn's answer and final status.
    pub async fn finish(&self, task: &TaskRow) {
        let mut state = self.state.lock().await;
        // A live handler can finish while its lease still serves other tasks.
        let mut sender = state.1.take();
        if sender.is_some() {
            let events = state.0.finish_task(task, &self.context, unix_now_ms());
            self.emit(&mut sender, events, &task.task_id);
        }
    }

    /// The message's task is durable, before admission waits or application work.
    pub async fn accepted(&self, task: &TaskRow) {
        let task_id = self.continuing.as_deref().unwrap_or(&task.task_id);
        self.announce(&mut *self.state.lock().await, task_id);
    }

    fn announce(&self, state: &mut (Publication, Option<Sender>), task_id: &str) {
        let announced = state.0.announce(task_id, &self.context, unix_now_ms());
        self.emit(&mut state.1, announced, task_id);
    }

    // A peer can pick up the durable inbox row before this request reads its
    // acceptance. Serialize the announcement and first frame on the same lock.
    fn announce_registered(&self, state: &mut (Publication, Option<Sender>), task_id: &str) {
        if self.observers.as_ref().is_some_and(|(_, own)| own == task_id) {
            self.announce(state, task_id);
        }
    }

    /// A source-owned exact output. Success means this local A2A observer boundary accepted
    /// the frame, not that a frontend spoke it. Missing or detached observers are failures.
    pub async fn exact(
        &self,
        task_id: &str,
        message: &lk_agents_abi::ChatMessage,
    ) -> Result<(), lk_agents_abi::errors::HostError> {
        let event =
            TurnEvent::Exact { task_id: task_id.into(), message: Box::new(message.clone()) };
        let mut state = self.state.lock().await;
        self.announce_registered(&mut state, task_id);
        let published = state
            .0
            .event(&event, &self.context, shortuuid("msg_"), unix_now_ms())
            .ok_or_else(|| {
                lk_agents_abi::errors::HostError::new(
                    "the exact A2A output is not admitted for this task",
                )
            })?;
        let frame = wire::success(self.request_id.clone(), published, None);
        let Some(sender) = state.1.as_ref() else {
            return Err(lk_agents_abi::errors::HostError::new(
                "the exact A2A output has no live observer",
            ));
        };
        let delivered = match wire::deliver(self.request_id.clone(), frame, sender.capacity()) {
            Delivery::Send(frame) => sender.try_handoff(Ok(frame)),
            Delivery::Detach(failure) => {
                let sent = sender.try_send(Ok(failure));
                debug_assert!(sent, "the last slot is kept for the detaching error");
                false
            }
        };
        if delivered {
            Ok(())
        } else {
            state.1 = None;
            Err(lk_agents_abi::errors::HostError::new(
                "the exact A2A output observer detached before handoff",
            ))
        }
    }

    /// A handler's progress or answer token.
    pub async fn event(&self, event: &TurnEvent) {
        let (TurnEvent::Progress { task_id, .. }
        | TurnEvent::Exact { task_id, .. }
        | TurnEvent::Token { task_id, .. }) = event;
        let mut state = self.state.lock().await;
        self.announce_registered(&mut state, task_id);
        let published = state.0.event(event, &self.context, shortuuid("msg_"), unix_now_ms());
        self.emit(&mut state.1, published, task_id);
    }
}

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;

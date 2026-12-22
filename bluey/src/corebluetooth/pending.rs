use std::collections::{HashMap, VecDeque};

use tokio::sync::oneshot;

use crate::Result;

type Sender<T> = oneshot::Sender<Result<T>>;

/// Requests waiting for a CoreBluetooth delegate callback.
///
/// Callbacks only identify the object they relate to, not the request, so
/// overlapping requests for one object are queued and answered in order.
///
/// Keys start with the peripheral identifier, optionally followed by
/// `:`-separated UUIDs.
#[derive(Debug)]
pub struct PendingRequests<T>(HashMap<String, VecDeque<Sender<T>>>);

impl<T> Default for PendingRequests<T> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<T> PendingRequests<T> {
    pub fn push(&mut self, key: String, response_tx: Sender<T>) {
        self.0.entry(key).or_default().push_back(response_tx);
    }

    /// Takes the oldest request for `key`.
    ///
    /// Requests whose caller has gone away are still returned, since they will
    /// still get a callback.
    pub fn take_next(&mut self, key: &str) -> Option<Sender<T>> {
        let queue = self.0.get_mut(key)?;
        let response_tx = queue.pop_front();
        if queue.is_empty() {
            self.0.remove(key);
        }
        response_tx
    }

    /// Takes every request for exactly `key`.
    pub fn take_all(&mut self, key: &str) -> VecDeque<Sender<T>> {
        self.0.remove(key).unwrap_or_default()
    }

    /// Fails every request relating to a peripheral.
    pub fn fail_peripheral(&mut self, identifier: &str, error: impl Fn() -> crate::Error) {
        self.0.retain(|key, queue| {
            if key.split(':').next() != Some(identifier) {
                return true;
            }
            for response_tx in queue.drain(..) {
                let _ = response_tx.send(Err(error()));
            }
            false
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;

    #[test]
    fn overlapping_requests_are_answered_in_order() {
        let mut pending = PendingRequests::default();
        let (tx1, mut rx1) = oneshot::channel();
        let (tx2, mut rx2) = oneshot::channel();
        pending.push("a:1".into(), tx1);
        pending.push("a:1".into(), tx2);

        pending.take_next("a:1").unwrap().send(Ok(1)).unwrap();
        pending.take_next("a:1").unwrap().send(Ok(2)).unwrap();
        assert!(pending.take_next("a:1").is_none());

        assert_eq!(rx1.try_recv().unwrap().unwrap(), 1);
        assert_eq!(rx2.try_recv().unwrap().unwrap(), 2);
    }

    #[test]
    fn failing_a_peripheral_leaves_others_waiting() {
        let mut pending = PendingRequests::<()>::default();
        let (tx1, mut rx1) = oneshot::channel();
        let (tx2, mut rx2) = oneshot::channel();
        let (tx3, mut rx3) = oneshot::channel();
        pending.push("a".into(), tx1);
        pending.push("a:1".into(), tx2);
        pending.push("ab:1".into(), tx3);

        pending.fail_peripheral("a", || Error::PeripheralUnreachable);

        assert!(matches!(
            rx1.try_recv(),
            Ok(Err(Error::PeripheralUnreachable))
        ));
        assert!(matches!(
            rx2.try_recv(),
            Ok(Err(Error::PeripheralUnreachable))
        ));
        assert!(rx3.try_recv().is_err());
        assert!(pending.take_next("ab:1").is_some());
    }
}

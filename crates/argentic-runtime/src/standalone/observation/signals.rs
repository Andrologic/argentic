//! Commit hooks only signal that *some* write is about to commit. Let one
//! waiting client check the affected run heads on behalf of the others.
//! These hints never supply a cursor or replace a committed observation.
use sqlx::SqlitePool;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};

#[derive(Default)]
pub(in crate::standalone) struct Signals {
    pub(in crate::standalone) committed: Arc<Notify>,
    waiting: Mutex<BTreeMap<String, Vec<Arc<Interest>>>>,
    // A cancelled reader passes the commit hint and its original deadline
    // to the next reader, even if several disconnect before dispatch.
    pending: tokio::sync::Mutex<Option<Instant>>,
}

struct Interest {
    sequence: String,
    stamp: String,
    changed: Notify,
}

pub(super) struct Listener<'a> {
    signals: &'a Signals,
    system: &'a str,
    interest: Arc<Interest>,
}

impl Signals {
    pub(super) fn listen<'a>(
        &'a self,
        system: &'a str,
        sequence: &str,
        stamp: &str,
    ) -> Listener<'a> {
        let interest = Arc::new(Interest {
            sequence: sequence.to_owned(),
            stamp: stamp.to_owned(),
            changed: Notify::new(),
        });
        self.waiting
            .lock()
            .expect("observation listeners")
            .entry(system.to_owned())
            .or_default()
            .push(interest.clone());
        Listener {
            signals: self,
            system,
            interest,
        }
    }

    async fn dispatch(&self, pool: &SqlitePool) -> super::Result<()> {
        let systems = {
            let waiting = self.waiting.lock().expect("observation listeners");
            let mut listeners = waiting.values().flatten();
            if let (Some(only), None) = (listeners.next(), listeners.next()) {
                // For a sole reader the authoritative read is cheaper
                // than checking whether to issue that same read.
                only.changed.notify_one();
                return Ok(());
            }
            waiting.keys().cloned().collect::<Vec<_>>()
        };
        // Drive the join from the waiting runs. For each, the primary key
        // supports a seek to its last retained sequence, regardless of age.
        let heads: Vec<(String, Option<i64>, Option<String>)> = sqlx::query_as(
            "SELECT id.value,c.sequence,c.stamp FROM json_each(?) id
             LEFT JOIN engine_run_changes c ON c.system_id=id.value AND c.sequence=(
               SELECT max(sequence) FROM engine_run_changes WHERE system_id=id.value)",
        )
        .bind(serde_json::to_string(&systems)?)
        .fetch_all(pool)
        .await?;
        let waiting = self.waiting.lock().expect("observation listeners");
        for (system, sequence, stamp) in heads {
            if let Some(interests) = waiting.get(&system) {
                let sequence = sequence.map(|n| n.to_string());
                for interest in interests {
                    if sequence.as_ref() != Some(&interest.sequence)
                        || stamp.as_ref() != Some(&interest.stamp)
                    {
                        interest.changed.notify_one();
                    }
                }
            }
        }
        Ok(())
    }

    async fn drive(&self, pool: &SqlitePool) {
        let mut pending = self.pending.lock().await;
        loop {
            let deadline = match *pending {
                Some(deadline) => deadline,
                None => {
                    self.committed.notified().await;
                    let deadline = Instant::now() + Duration::from_millis(10);
                    *pending = Some(deadline);
                    deadline
                }
            };
            tokio::time::sleep_until(deadline).await;
            if self.dispatch(pool).await.is_err() {
                // Let the regular per-run read return a scoped failure, if any.
                for interest in self
                    .waiting
                    .lock()
                    .expect("observation listeners")
                    .values()
                    .flatten()
                {
                    interest.changed.notify_one();
                }
            }
            *pending = None;
        }
    }
}

impl Listener<'_> {
    pub(super) async fn wait(&self, pool: &SqlitePool) {
        // The driver is borrowed by a listener. No background task, pool
        // connection or database ownership is kept alive after detachment.
        tokio::select! {
            biased;
            _ = self.interest.changed.notified() => {}
            _ = self.signals.drive(pool) => {}
        }
    }
}

impl Drop for Listener<'_> {
    fn drop(&mut self) {
        let mut waiting = self.signals.waiting.lock().expect("observation listeners");
        if let Some(interests) = waiting.get_mut(self.system) {
            interests.retain(|entry| !Arc::ptr_eq(entry, &self.interest));
            if interests.is_empty() {
                waiting.remove(self.system);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

    async fn fixture() -> SqlitePool {
        let pool = crate::sqlite::memory().await.unwrap();
        sqlx::query(
            "INSERT INTO engine_run_changes(system_id,sequence,stamp,kind) VALUES
             ('idle',1,'initial','started'),('busy',1,'initial','started'),('busy',2,'last','work')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool
    }

    #[tokio::test]
    async fn only_changed_missing_or_replaced_heads_wake_their_waiters() {
        let pool = fixture().await;
        let signals = Signals::default();
        {
            let idle = signals.listen("idle", "1", "initial");
            let caught_up = signals.listen("busy", "2", "last");
            let behind = signals.listen("busy", "1", "initial");
            let also_behind = signals.listen("busy", "1", "initial");
            let replaced = signals.listen("busy", "2", "another");
            let missing = signals.listen("missing", "1", "initial");
            signals.dispatch(&pool).await.unwrap();
            for listener in [idle, caught_up] {
                assert!(listener
                    .interest
                    .changed
                    .notified()
                    .now_or_never()
                    .is_none());
            }
            for listener in [behind, also_behind, replaced, missing] {
                assert!(listener
                    .interest
                    .changed
                    .notified()
                    .now_or_never()
                    .is_some());
            }
        }
        assert!(signals.waiting.lock().unwrap().is_empty());
        pool.close().await;
    }

    #[tokio::test]
    async fn a_cancelled_reader_hands_off_its_unprocessed_commit() {
        let pool = fixture().await;
        let signals = Signals::default();
        let idle = signals.listen("idle", "1", "initial");
        let behind = signals.listen("busy", "1", "initial");
        signals.committed.notify_one();
        // Only the first reader can consume the hint. Each successor must
        // keep its deadline instead of starting another coalescing window.
        tokio::time::pause();
        let deadline = Instant::now() + Duration::from_millis(10);
        for _ in 0..3 {
            let reader = signals.listen("idle", "1", "initial");
            assert!(reader.wait(&pool).now_or_never().is_none());
            drop(reader);
            assert_eq!(*signals.pending.try_lock().unwrap(), Some(deadline));
            tokio::time::advance(Duration::from_millis(3)).await;
        }
        tokio::time::resume();
        tokio::time::timeout(Duration::from_secs(5), behind.wait(&pool))
            .await
            .expect("another waiter must dispatch the retained commit");
        assert!(signals.pending.try_lock().unwrap().is_none());
        assert!(idle.interest.changed.notified().now_or_never().is_none());
        drop((idle, behind));
        assert!(signals.waiting.lock().unwrap().is_empty());
        pool.close().await;
    }
}

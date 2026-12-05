use std::future::Future;
use std::pin::Pin;

use super::*;

struct LimitedReader {
    inner: BlankLogReader,
    prefix: u64,
}

impl RaftLogReader<UTConfig> for LimitedReader {
    fn runtime_apply_batch_size(&self) -> Option<std::num::NonZeroU64> {
        std::num::NonZeroU64::new(4)
    }

    async fn read_vote(&mut self) -> io::Result<Option<<UTConfig as RaftTypeConfig>::Vote>> {
        self.inner.read_vote().await
    }

    async fn try_get_log_entries<RB>(&mut self, range: RB) -> io::Result<Vec<EntryOf<UTConfig>>>
    where RB: RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend {
        self.inner.try_get_log_entries(range).await
    }

    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<EntryOf<UTConfig>>> {
        self.inner.try_get_log_entries(start..end.min(start + self.prefix)).await
    }
}

#[test]
fn bounded_apply_preserves_prefix_limits_and_command_barriers() -> anyhow::Result<()> {
    UTConfig::<()>::run(async {
        // A short prefix models a byte limit; a larger prefix lets the entry limit bind.
        for prefix in [1, 3, 100] {
            let sm = RecordingStateMachine::default();
            let events = sm.events.clone();
            let held = sm.gates.gate("apply", 1);
            let reader = LimitedReader {
                inner: BlankLogReader {
                    events: events.clone(),
                    gates: sm.gates.clone(),
                },
                prefix,
            };
            let (commands, receiver) = UTConfig::<()>::mpsc(16);
            let (notifications, mut results) = UTConfig::<()>::mpsc(32);
            let (first, first_response) = apply_cmd(1, 11);
            commands.send(first).await.unwrap();
            let (snapshot_tx, snapshot_rx) = UTConfig::<()>::oneshot();
            commands.send(Command::GetSnapshot { tx: snapshot_tx }).await.unwrap();
            let (second, second_response) = apply_cmd(12, 14);
            commands.send(second).await.unwrap();
            drop(commands);
            let worker = Worker {
                id: 0,
                state_machine: sm,
                resp_tx: notifications,
            };
            let mut work = Box::pin(worker.worker_loop(reader, CommandReceiver::new(receiver, false)));
            let size = prefix.min(4);
            drive_bounded_until(&mut work, &events, &format!("apply [1,{size}]")).await;
            assert_eq!(events.lock().unwrap().clone(), vec![
                format!("read [1,{size}]"),
                format!("apply [1,{size}]")
            ]);
            drop(held);
            work.await?;
            first_response.await??;
            second_response.await??;
            assert!(snapshot_rx.await?.is_none());
            let batches: Vec<_> = events
                .lock()
                .unwrap()
                .iter()
                .filter_map(|event| event.strip_prefix("apply ["))
                .map(|range| {
                    let (first, last) = range.trim_end_matches(']').split_once(',').unwrap();
                    (first.parse::<u64>().unwrap(), last.parse::<u64>().unwrap())
                })
                .collect();
            let indexes: Vec<_> = batches.iter().flat_map(|(first, last)| *first..=*last).collect();
            assert_eq!(indexes, (1..=14).collect::<Vec<_>>());
            let trace = events.lock().unwrap().clone();
            let barrier = trace.iter().position(|event| event == "snapshot").unwrap();
            assert!(trace[..barrier].iter().any(|event| event.ends_with(",11]")));
            assert!(trace[barrier + 1..].iter().any(|event| event.starts_with("read [12,")));
            let mut next = 1;
            for (first, tail) in batches {
                assert!(tail - first < size);
                let (since, end, last) = recv_applied(&mut results).await?;
                assert_eq!(first, next);
                assert_eq!(since, next);
                assert_eq!(end, tail + 1);
                assert_eq!(last, log_id(1, 0, tail));
                next = end;
            }
            assert_eq!(next, 15);
        }
        Ok(())
    })
}

async fn drive_bounded_until<W>(worker: &mut Pin<Box<W>>, events: &Events, event: &str)
where W: Future<Output = Result<(), StorageError<UTConfig>>> {
    for _ in 0..5_000 {
        let polled = futures_util::poll!(worker.as_mut());
        assert!(polled.is_pending(), "worker ended before the held apply: {polled:?}");
        if events.lock().unwrap().iter().any(|e| e == event) {
            return;
        }
        UTConfig::<()>::sleep(Duration::from_millis(1)).await;
    }
    panic!("timed out driving to {event:?}, got: {:?}", events.lock().unwrap());
}

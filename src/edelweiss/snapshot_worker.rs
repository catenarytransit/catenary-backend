//! Scoped, coalescing provisional renderer. Search remains on the calling
//! thread; only rendering and publication run on the separate pool.
use anyhow::Result;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

const RENDER_WORKERS: usize = 4;

#[derive(Default, Debug)]
pub(crate) struct Stats {
    pub coalesced: usize,
    pub discarded_at_finish: usize,
    pub failed: bool,
    pub drain_ms: f64,
}

struct Mailbox<T> {
    pending: Option<T>,
    scheduled: bool,
    closed: bool,
    stats: Stats,
}

impl<T> Mailbox<T> {
    fn new() -> Self {
        Self {
            pending: None,
            scheduled: false,
            closed: false,
            stats: Stats::default(),
        }
    }

    fn close(&mut self) {
        self.closed = true;
        // The final response supersedes any provisional page not yet started.
        if self.pending.take().is_some() {
            self.stats.discarded_at_finish += 1;
        }
    }
}

pub(crate) fn run<T: Send, R>(
    render: &mut (impl FnMut(T) -> Result<()> + Send),
    search: impl FnOnce(&mut dyn FnMut(T)) -> Result<R>,
) -> Result<(R, Stats)> {
    static POOL: OnceLock<std::result::Result<rayon::ThreadPool, rayon::ThreadPoolBuildError>> =
        OnceLock::new();
    let pool = POOL
        .get_or_init(|| {
            rayon::ThreadPoolBuilder::new()
                .num_threads(RENDER_WORKERS)
                .thread_name(|i| format!("edelweiss-snapshot-{i}"))
                .build()
        })
        .as_ref()
        .map_err(|e| anyhow::anyhow!("creating snapshot workers: {e}"))?;
    run_on_pool(pool, render, search)
}

fn run_on_pool<T: Send, R>(
    pool: &rayon::ThreadPool,
    render: &mut (impl FnMut(T) -> Result<()> + Send),
    search: impl FnOnce(&mut dyn FnMut(T)) -> Result<R>,
) -> Result<(R, Stats)> {
    let mailbox = Mutex::new(Mailbox::<T>::new());
    let renderer = Mutex::new(render);
    let mailbox_ref = &mailbox;
    let renderer_ref = &renderer;

    // Unlike ThreadPool::scope, in_place_scope_fifo runs the producer on
    // this caller, not on a rendering worker. Join only when search returns,
    // including when search fails.
    let (result, finished_at) = pool.in_place_scope_fifo(|scope| {
        let mut submit = |item: T| {
            let mut state = mailbox_ref.lock().expect("snapshot mailbox poisoned");
            if state.closed || state.stats.failed {
                return;
            }
            if state.pending.replace(item).is_some() {
                state.stats.coalesced += 1;
            }
            if state.scheduled {
                return;
            }
            state.scheduled = true;
            drop(state);

            // At most one drain task per request. Never hold the mailbox
            // lock while rendering, waiting on PostgreSQL, or publishing.
            scope.spawn_fifo(move |_| {
                loop {
                    let item = {
                        let mut state = mailbox_ref.lock().expect("snapshot mailbox poisoned");
                        match state.pending.take() {
                            Some(item) => item,
                            None => {
                                state.scheduled = false;
                                break;
                            }
                        }
                    };
                    let result = {
                        let mut render = renderer_ref.lock().expect("snapshot renderer poisoned");
                        (*render)(item)
                    };
                    if let Err(error) = result {
                        // Do not abort search on provisional metadata failure.
                        // The authoritative final render retries independently.
                        eprintln!("Edelweiss provisional snapshot failed: {error:#}");
                        let mut state = mailbox_ref.lock().expect("snapshot mailbox poisoned");
                        state.stats.failed = true;
                        state.pending = None;
                        state.scheduled = false;
                        break;
                    }
                }
            });
        };
        let result = search(&mut submit);
        let finished_at = Instant::now();
        mailbox_ref
            .lock()
            .expect("snapshot mailbox poisoned")
            .close();
        (result, finished_at)
    });

    let mut stats = mailbox
        .into_inner()
        .expect("snapshot mailbox poisoned")
        .stats;
    stats.drain_ms = finished_at.elapsed().as_secs_f64() * 1000.0;
    Ok((result?, stats))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_secs(5);

    fn pool() -> rayon::ThreadPool {
        rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap()
    }

    #[test]
    fn search_progresses_while_render_is_blocked_and_keeps_latest_page() {
        let pool = pool();
        let (seen_tx, seen_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let producer_thread = std::thread::current().id();
        let producer_id = producer_thread.clone();
        let mut render = move |page: u32| -> Result<()> {
            assert_ne!(std::thread::current().id(), producer_id);
            seen_tx.send(page)?;
            if page == 1 {
                release_rx.recv_timeout(TIMEOUT)?;
            }
            Ok(())
        };
        let (answer, stats) = run_on_pool(&pool, &mut render, |submit| {
            assert_eq!(std::thread::current().id(), producer_thread);
            submit(1);
            assert_eq!(seen_rx.recv_timeout(TIMEOUT)?, 1);
            // A synchronous producer would never reach release_tx while the
            // first render was blocked (simulating slow SQL/socket delivery).
            submit(2);
            submit(3);
            release_tx.send(())?;
            assert_eq!(seen_rx.recv_timeout(TIMEOUT)?, 3);
            Ok(42)
        })
        .unwrap();
        assert_eq!(answer, 42);
        assert_eq!(stats.coalesced, 1);
        assert!(!stats.failed);
        assert!(seen_rx.try_recv().is_err());
    }

    #[test]
    fn provisional_failure_does_not_fail_search() {
        let pool = pool();
        let (started_tx, started_rx) = mpsc::channel();
        let mut render = move |_: u32| -> Result<()> {
            started_tx.send(())?;
            anyhow::bail!("synthetic metadata failure")
        };
        let (answer, stats) = run_on_pool(&pool, &mut render, |submit| {
            submit(1);
            started_rx.recv_timeout(TIMEOUT)?;
            Ok("final")
        })
        .unwrap();
        assert_eq!(answer, "final");
        assert!(stats.failed);
    }

    #[test]
    fn final_close_discards_queued_replacement() {
        let mut mailbox = Mailbox::new();
        mailbox.pending = Some(42);
        mailbox.scheduled = true;
        mailbox.close();
        assert!(mailbox.closed);
        assert!(mailbox.pending.is_none());
        assert_eq!(mailbox.stats.discarded_at_finish, 1);
    }

    #[test]
    fn search_error_joins_running_renderer() {
        let pool = pool();
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let finished = std::sync::atomic::AtomicBool::new(false);
        let finished_ref = &finished;
        let mut render = move |_: u32| -> Result<()> {
            started_tx.send(())?;
            release_rx.recv_timeout(TIMEOUT)?;
            finished_ref.store(true, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        };
        let result: Result<((), Stats)> = run_on_pool(&pool, &mut render, |submit| {
            submit(1);
            started_rx.recv_timeout(TIMEOUT)?;
            release_tx.send(())?;
            anyhow::bail!("synthetic search error")
        });
        assert!(result.is_err());
        assert!(finished.load(std::sync::atomic::Ordering::Relaxed));
    }
}

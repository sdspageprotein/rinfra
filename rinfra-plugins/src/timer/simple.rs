use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use chrono::Utc;
use cron::Schedule;
use futures_util::FutureExt;
use rinfra_core::config::SimpleTimerConfig;
use rinfra_core::error::{AppError, ErrorCode};
use rinfra_core::lock::{DistributedLock, LockHandle};
use rinfra_core::timer::{
    TimerEngine, TimerHandler, TimerSchedule, TimerScope, TimerTask, TimerTaskInfo, TimerTaskStatus,
};
use tokio::sync::{Mutex, Semaphore};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// In-process timer engine backed by `tokio::time` + `cron` crate.
///
/// Each scheduled task spawns a lightweight tokio task that sleeps until the
/// next fire time, invokes the handler, and repeats (for recurring schedules).
///
/// Cluster tasks require [`DistributedLock::supports_cluster`] and acquire a
/// shared lock keyed by `timer:{task_id}` before running the handler.
/// The lock excludes concurrent handlers while the lease is valid.
/// A separate expiring claim prevents late peers from running the same
/// occurrence after the handler releases its execution lock.
pub struct SimpleTimerEngine {
    tasks: Mutex<HashMap<String, TaskEntry>>,
    concurrency: Arc<Semaphore>,
    lock: Option<Arc<dyn DistributedLock>>,
    stop: CancellationToken,
    force: CancellationToken,
    shutdown_timeout: Duration,
    startup: Option<super::StartupGate>,
}

struct TaskEntry {
    task: TimerTask,
    state: Arc<Mutex<TaskState>>,
    handle: JoinHandle<()>,
    cancel: CancellationToken,
}

struct TaskState {
    status: TimerTaskStatus,
    last_run: Option<u64>,
    next_run: Option<u64>,
    run_count: u64,
}

impl SimpleTimerEngine {
    pub fn new(config: &SimpleTimerConfig) -> Self {
        Self {
            tasks: Mutex::new(HashMap::new()),
            concurrency: Arc::new(Semaphore::new(config.max_concurrent)),
            lock: None,
            stop: CancellationToken::new(),
            force: CancellationToken::new(),
            shutdown_timeout: Duration::from_secs(10),
            startup: None,
        }
    }

    pub(crate) fn with_startup_gate(mut self, gate: super::StartupGate) -> Self {
        self.startup = Some(gate);
        self
    }

    pub fn with_lock(mut self, lock: Arc<dyn DistributedLock>) -> Self {
        self.lock = Some(lock);
        self
    }

    pub(crate) fn managed_abort_guard(&self) -> Option<tokio_util::sync::DropGuard> {
        self.startup
            .as_ref()
            .map(|_| self.force.clone().drop_guard())
    }

    pub(crate) fn stop_scheduling(&self) {
        self.stop.cancel();
    }

    /// Total drain budget including time reserved for lease release.
    pub fn with_shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }
}

impl Drop for SimpleTimerEngine {
    fn drop(&mut self) {
        // Dropping a JoinHandle detaches its task. Signal the loops so they
        // stop dispatching and can still release any outstanding claims.
        self.stop.cancel();
        self.force.cancel();
    }
}

#[async_trait]
impl TimerEngine for SimpleTimerEngine {
    fn engine_name(&self) -> &str {
        "simple"
    }

    async fn schedule(
        &self,
        task: TimerTask,
        handler: Arc<dyn TimerHandler>,
    ) -> Result<(), AppError> {
        let task_id = task.id.clone();
        let task_name = task.name.clone();

        // Validate immediately. A relative schedule registered during startup
        // begins at readiness, while Once retains its absolute timestamp.
        let initial_next = next_fire(&task.schedule, task.scope, now_ms())?;
        let startup = self
            .startup
            .as_ref()
            .filter(|gate| !*gate.0.borrow())
            .cloned();
        let initial_next = startup.is_none().then_some(initial_next);
        let state = Arc::new(Mutex::new(TaskState {
            status: TimerTaskStatus::Scheduled,
            last_run: None,
            next_run: initial_next,
            run_count: 0,
        }));

        if task.scope == TimerScope::Cluster {
            if !self
                .lock
                .as_ref()
                .is_some_and(|lock| lock.supports_cluster())
            {
                return Err(AppError::new(
                    ErrorCode::TimerInvalidSchedule,
                    "cluster timers require a shared lock with supports_cluster() enabled",
                ));
            }
            if task.id.trim().is_empty()
                || task.effective_lock_ttl() == 0
                || task.effective_lock_ttl() > i64::MAX as u64 / 1000
            {
                return Err(AppError::new(
                    ErrorCode::TimerInvalidSchedule,
                    "cluster timers require a stable ID and a valid positive TTL",
                ));
            }
        }
        let mut tasks = self.tasks.lock().await;
        if self.stop.is_cancelled() {
            return Err(AppError::new(
                ErrorCode::TimerScheduleFailed,
                "timer engine stopped",
            ));
        }
        let previous = tasks.remove(&task_id).map(|entry| {
            entry.cancel.cancel();
            entry.handle
        });
        let cancel = self.force.child_token();
        let handle = spawn_timer_loop(
            task.clone(),
            initial_next,
            handler,
            state.clone(),
            self.concurrency.clone(),
            self.lock.clone(),
            TimerControl {
                startup,
                stop: self.stop.clone(),
                cancel: cancel.clone(),
                previous,
            },
        );

        tracing::info!(
            task_id = %task_id,
            task_name = %task_name,
            schedule = ?task.schedule,
            "timer task scheduled"
        );

        tasks.insert(
            task_id,
            TaskEntry {
                task,
                state,
                handle,
                cancel,
            },
        );
        Ok(())
    }

    async fn cancel(&self, task_id: &str) -> Result<bool, AppError> {
        let entry = self.tasks.lock().await.remove(task_id);
        if let Some(entry) = entry {
            entry.cancel.cancel();
            let _ = entry.handle.await;
            tracing::info!(task_id = %task_id, "timer task cancelled");
            Ok(true)
        } else {
            Ok(false)
        }
    }

    async fn list_tasks(&self) -> Vec<TimerTaskInfo> {
        let tasks = self.tasks.lock().await;
        let mut result = Vec::with_capacity(tasks.len());
        for entry in tasks.values() {
            let state = entry.state.lock().await;
            result.push(TimerTaskInfo {
                id: entry.task.id.clone(),
                name: entry.task.name.clone(),
                schedule: entry.task.schedule.clone(),
                scope: entry.task.scope,
                status: state.status,
                last_run: state.last_run,
                next_run: state.next_run,
                run_count: state.run_count,
            });
        }
        result
    }

    async fn shutdown(&self) -> Result<(), AppError> {
        self.stop_scheduling();
        // If the caller drops this future (e.g. a plugin shutdown timeout),
        // still interrupt handlers and let their loops release owned leases.
        let _force_on_drop = self.force.clone().drop_guard();
        let tasks = std::mem::take(&mut *self.tasks.lock().await);
        let drain = async move {
            for (id, entry) in tasks {
                if let Err(e) = entry.handle.await {
                    tracing::warn!(task_id = %id, error = %e, "timer task failed during shutdown");
                }
            }
        };
        tokio::pin!(drain);
        let cleanup = (self.shutdown_timeout / 4).min(Duration::from_secs(1));
        if tokio::time::timeout(self.shutdown_timeout - cleanup, &mut drain)
            .await
            .is_err()
        {
            self.force.cancel();
            tracing::warn!("timer grace period expired, cancelling active handlers");
            tokio::time::timeout(cleanup, drain).await.map_err(|_| {
                AppError::new(
                    ErrorCode::PluginShutdownTimeout,
                    "timer lease cleanup timed out",
                )
            })?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Internal scheduling logic
// ---------------------------------------------------------------------------

struct TimerControl {
    startup: Option<super::StartupGate>,
    stop: CancellationToken,
    cancel: CancellationToken,
    previous: Option<JoinHandle<()>>,
}

fn spawn_timer_loop(
    task: TimerTask,
    initial_next: Option<u64>,
    handler: Arc<dyn TimerHandler>,
    state: Arc<Mutex<TaskState>>,
    semaphore: Arc<Semaphore>,
    lock: Option<Arc<dyn DistributedLock>>,
    control: TimerControl,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        // Replacement must not race the previous owner's release.
        if let Some(previous) = control.previous {
            let _ = previous.await;
        }
        if let Some(mut gate) = control.startup {
            tokio::select! {
                biased;
                _ = control.stop.cancelled() => return,
                _ = control.cancel.cancelled() => return,
                ready = gate.0.wait_for(|ready| *ready) => {
                    if ready.is_err() {
                        return;
                    }
                }
            }
        }
        let recurring = matches!(
            task.schedule,
            TimerSchedule::Cron { .. } | TimerSchedule::Interval { .. }
        );

        let mut first = initial_next;
        loop {
            let scheduled = match first.take() {
                Some(timestamp) => timestamp,
                None => match next_fire(&task.schedule, task.scope, now_ms()) {
                    Ok(timestamp) => timestamp,
                    Err(e) => {
                        tracing::error!(task_id = %task.id, error = %e, "failed to compute next fire time");
                        let mut s = state.lock().await;
                        s.next_run = None;
                        s.status = TimerTaskStatus::Failed;
                        break;
                    }
                },
            };

            {
                let mut s = state.lock().await;
                s.next_run = Some(scheduled);
                s.status = TimerTaskStatus::Scheduled;
            }
            let wait = async {
                tokio::time::sleep(Duration::from_millis(scheduled.saturating_sub(now_ms()))).await;
                semaphore.acquire().await
            };
            let _permit = tokio::select! {
                biased;
                _ = control.stop.cancelled() => break,
                _ = control.cancel.cancelled() => break,
                permit = wait => match permit {
                    Ok(p) => p,
                    Err(_) => break,
                },
            };

            let claim = if task.scope == TimerScope::Cluster {
                let dlock = lock.as_ref().expect("validated at scheduling");
                match claim_trigger(dlock.as_ref(), &task, scheduled).await {
                    Ok(Some(h)) => Some(h),
                    Ok(None) => {
                        tracing::debug!(
                            task_id = %task.id,
                            "cluster trigger already claimed or busy"
                        );
                        if !recurring {
                            let mut skipped = state.lock().await;
                            skipped.next_run = None;
                            skipped.status = TimerTaskStatus::Completed;
                            break;
                        }
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!(
                            task_id = %task.id,
                            error = %e,
                            "failed to acquire cluster timer lock, skipping execution"
                        );
                        if !recurring {
                            let mut skipped = state.lock().await;
                            skipped.next_run = None;
                            skipped.status = TimerTaskStatus::Failed;
                            break;
                        }
                        continue;
                    }
                }
            } else {
                None
            };

            {
                let mut s = state.lock().await;
                s.status = TimerTaskStatus::Running;
                s.next_run = None;
            }

            let timer_start = std::time::Instant::now();
            // Drop only the handler on cancellation. Keep the release path
            // outside the select so the running lock never waits for its TTL.
            // Only the first poll of the handler commits this occurrence.
            // Cancellation can win while an acquisition reply is in flight.
            let mut started = false;
            let result = if control.stop.is_cancelled() {
                None
            } else {
                let run = async {
                    started = true;
                    handler.handle(&task).await
                };
                tokio::select! {
                    biased;
                    _ = control.cancel.cancelled() => None,
                    result = std::panic::AssertUnwindSafe(run).catch_unwind() => {
                        Some(result.unwrap_or_else(|_| Err(AppError::new(
                            ErrorCode::Internal, "timer handler panicked",
                        ))))
                    }
                }
            };
            let elapsed = timer_start.elapsed().as_secs_f64();

            let labels = [
                ("task_id", task.id.clone()),
                ("task_name", task.name.clone()),
            ];
            metrics::histogram!("timer_execution_duration_seconds", &labels).record(elapsed);

            if let (Some(dlock), Some(claim)) = (&lock, &claim) {
                // Release by owner token before dropping the execution lock.
                // After any handler poll the marker must survive to prevent
                // duplicate effects, even on cancellation or failure.
                if !started && let Err(e) = dlock.release(&claim.occurrence).await {
                    tracing::warn!(task_id = %task.id, error = %e, "failed to release unused trigger");
                }
                if let Err(e) = dlock.release(&claim.running).await {
                    tracing::warn!(task_id = %task.id, error = %e, "failed to release cluster timer lock");
                }
            }
            let Some(result) = result else { break };

            {
                let mut s = state.lock().await;
                s.run_count += 1;
                s.last_run = Some(now_ms());

                match result {
                    Ok(()) => {
                        metrics::counter!("timer_executions_total", &labels).increment(1);
                        s.status = if recurring {
                            TimerTaskStatus::Scheduled
                        } else {
                            TimerTaskStatus::Completed
                        };
                    }
                    Err(e) => {
                        metrics::counter!("timer_execution_errors_total", &labels).increment(1);
                        tracing::warn!(
                            task_id = %task.id,
                            task_name = %task.name,
                            error = %e,
                            "timer handler returned error"
                        );
                        s.status = if recurring {
                            TimerTaskStatus::Scheduled
                        } else {
                            TimerTaskStatus::Failed
                        };
                    }
                }
            }

            if !recurring {
                break;
            }
        }
    })
}

struct TriggerClaim {
    running: LockHandle,
    occurrence: LockHandle,
}

async fn claim_trigger(
    lock: &dyn DistributedLock,
    task: &TimerTask,
    scheduled: u64,
) -> Result<Option<TriggerClaim>, AppError> {
    let ttl = task.effective_lock_ttl();
    let Some(running) = lock.try_acquire(&format!("timer:{}", task.id), ttl).await? else {
        return Ok(None);
    };
    // A relative delay is a single logical trigger per task ID. Its local
    // deadline varies with process startup time. Absolute and recurring
    // schedules use the planned timestamp, even if a worker wakes up late.
    let slot = match task.schedule {
        TimerSchedule::Delay { .. } => "delay".to_owned(),
        _ => scheduled.to_string(),
    };
    let key = format!("timer-fire:{}:{slot}", task.id);
    match lock.try_acquire(&key, ttl).await {
        Ok(Some(occurrence)) => Ok(Some(TriggerClaim {
            running,
            occurrence,
        })),
        other => {
            lock.release(&running).await?;
            other.map(|_| None)
        }
    }
}

fn next_fire(schedule: &TimerSchedule, scope: TimerScope, now: u64) -> Result<u64, AppError> {
    let overflow = || {
        AppError::new(
            ErrorCode::TimerInvalidSchedule,
            "timer deadline out of range",
        )
    };
    match schedule {
        TimerSchedule::Cron { expr } => {
            let sched: Schedule = expr.parse().map_err(|e| {
                AppError::new(
                    ErrorCode::TimerInvalidSchedule,
                    format!("invalid cron expression '{expr}': {e}"),
                )
            })?;
            let after = chrono::DateTime::<Utc>::from_timestamp_millis(
                i64::try_from(now).map_err(|_| overflow())?,
            )
            .ok_or_else(overflow)?;
            let next = sched.after(&after).next().ok_or_else(|| {
                AppError::new(
                    ErrorCode::TimerInvalidSchedule,
                    format!("cron expression '{expr}' has no upcoming fire time"),
                )
            })?;
            Ok(next.timestamp_millis() as u64)
        }
        TimerSchedule::Interval { secs: 0 } => Err(AppError::new(
            ErrorCode::TimerInvalidSchedule,
            "timer interval must be positive",
        )),
        TimerSchedule::Interval { secs } | TimerSchedule::Delay { secs } => {
            let duration = secs.checked_mul(1000).ok_or_else(overflow)?;
            let base = if scope == TimerScope::Cluster
                && matches!(schedule, TimerSchedule::Interval { .. })
            {
                // Align all nodes to the same UTC interval boundaries.
                now - now % duration
            } else {
                now
            };
            base.checked_add(duration).ok_or_else(overflow)
        }
        TimerSchedule::Once { at_unix_ms } => Ok(*at_unix_ms),
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    fn default_config() -> SimpleTimerConfig {
        SimpleTimerConfig { max_concurrent: 4 }
    }

    struct CountHandler {
        count: Arc<AtomicU32>,
    }

    #[async_trait]
    impl TimerHandler for CountHandler {
        async fn handle(&self, _task: &TimerTask) -> Result<(), AppError> {
            self.count.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    #[cfg(feature = "redis")]
    #[tokio::test]
    async fn unavailable_cluster_lock_never_runs_the_handler() {
        let lock = crate::lock::RedisLock::new(&Default::default());
        let engine = SimpleTimerEngine::new(&default_config()).with_lock(Arc::new(lock));
        let count = Arc::new(AtomicU32::new(0));
        let task = TimerTask::new("locked", TimerSchedule::Delay { secs: 0 }, vec![])
            .scope(TimerScope::Cluster);
        engine
            .schedule(
                task,
                Arc::new(CountHandler {
                    count: count.clone(),
                }),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while engine.list_tasks().await[0].status == TimerTaskStatus::Scheduled {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(engine.list_tasks().await[0].status, TimerTaskStatus::Failed);
        assert_eq!(count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn dropping_a_standalone_engine_stops_its_jobs() {
        let engine = SimpleTimerEngine::new(&default_config());
        let count = Arc::new(AtomicU32::new(0));
        let handler = Arc::new(CountHandler {
            count: count.clone(),
        });
        let task = TimerTask::new("pending", TimerSchedule::Delay { secs: 0 }, vec![]);
        engine.schedule(task, handler.clone()).await.unwrap();
        let recurring = TimerTask::new("recurring", TimerSchedule::Interval { secs: 60 }, vec![]);
        engine.schedule(recurring, handler.clone()).await.unwrap();
        drop(engine);
        tokio::time::timeout(Duration::from_secs(1), async {
            while Arc::strong_count(&handler) > 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn local_locks_reject_cluster_tasks_even_without_discovery() {
        let mut config = rinfra_core::RinfraConfig::default();
        config.plugins.timer.enabled = true;
        config.plugins.lock.enabled = true;
        let infra = crate::Infrastructure::builder()
            .config(config)
            .build()
            .await
            .unwrap();
        let state = infra.state();
        let direct = SimpleTimerEngine::new(&default_config())
            .with_lock(Arc::new(crate::InMemoryLock::new()));
        let task = TimerTask::new("billing", TimerSchedule::Delay { secs: 0 }, vec![]);
        let handler = Arc::new(CountHandler {
            count: Arc::default(),
        });
        for engine in [state.timer().unwrap().as_ref(), &direct as &dyn TimerEngine] {
            let err = engine
                .schedule(task.clone().cluster_id("billing"), handler.clone())
                .await
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::TimerInvalidSchedule);
            assert!(err.message.contains("shared lock"));
            assert!(engine.list_tasks().await.is_empty());
            engine
                .schedule(task.clone(), handler.clone())
                .await
                .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while handler.count.load(Ordering::SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        direct.shutdown().await.unwrap();
        infra.shutdown().await.unwrap();
        assert_eq!(handler.count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn duplicate_id_replaces_old_loop_and_cluster_requires_lock() {
        let engine = SimpleTimerEngine::new(&default_config());
        let count = Arc::new(AtomicU32::new(0));
        let handler = Arc::new(CountHandler {
            count: count.clone(),
        });
        let task = TimerTask::new("once", TimerSchedule::Delay { secs: 0 }, vec![]);
        engine
            .schedule(task.clone(), handler.clone())
            .await
            .unwrap();
        engine
            .schedule(task.clone(), handler.clone())
            .await
            .unwrap();
        assert!(
            engine
                .schedule(task.scope(TimerScope::Cluster), handler)
                .await
                .is_err()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(next_fire(&TimerSchedule::Interval { secs: 0 }, TimerScope::Node, 0).is_err());
    }

    #[tokio::test]
    async fn test_schedule_delay_fires_once() {
        let engine = SimpleTimerEngine::new(&default_config());
        let counter = Arc::new(AtomicU32::new(0));
        let handler = Arc::new(CountHandler {
            count: counter.clone(),
        });

        let task = TimerTask::new("test-delay", TimerSchedule::Delay { secs: 0 }, vec![]);
        engine.schedule(task, handler).await.unwrap();

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_schedule_interval_fires_multiple() {
        let engine = SimpleTimerEngine::new(&default_config());
        let counter = Arc::new(AtomicU32::new(0));
        let handler = Arc::new(CountHandler {
            count: counter.clone(),
        });

        let task = TimerTask::new("test-interval", TimerSchedule::Interval { secs: 1 }, vec![]);
        let task_id = task.id.clone();
        engine.schedule(task, handler).await.unwrap();

        tokio::time::sleep(Duration::from_millis(2300)).await;
        let count = counter.load(Ordering::Relaxed);
        assert!(count >= 2, "expected at least 2 fires, got {count}");

        engine.cancel(&task_id).await.unwrap();
    }

    #[tokio::test]
    async fn test_cancel_stops_task() {
        let engine = SimpleTimerEngine::new(&default_config());
        let counter = Arc::new(AtomicU32::new(0));
        let handler = Arc::new(CountHandler {
            count: counter.clone(),
        });

        let task = TimerTask::new("test-cancel", TimerSchedule::Delay { secs: 100 }, vec![]);
        let task_id = task.id.clone();
        engine.schedule(task, handler).await.unwrap();

        let cancelled = engine.cancel(&task_id).await.unwrap();
        assert!(cancelled);
        assert_eq!(counter.load(Ordering::Relaxed), 0);

        let cancelled_again = engine.cancel(&task_id).await.unwrap();
        assert!(!cancelled_again);
    }

    #[tokio::test]
    async fn test_list_tasks() {
        let engine = SimpleTimerEngine::new(&default_config());
        let handler = Arc::new(CountHandler {
            count: Arc::new(AtomicU32::new(0)),
        });

        let task = TimerTask::new("list-me", TimerSchedule::Delay { secs: 100 }, vec![]);
        let task_id = task.id.clone();
        engine.schedule(task, handler).await.unwrap();

        let infos = engine.list_tasks().await;
        assert_eq!(infos.len(), 1);
        assert_eq!(infos[0].id, task_id);
        assert_eq!(infos[0].name, "list-me");

        engine.shutdown().await.unwrap();
        let infos = engine.list_tasks().await;
        assert!(infos.is_empty());
    }

    #[tokio::test]
    async fn test_shutdown_clears_all() {
        let engine = SimpleTimerEngine::new(&default_config());
        let handler: Arc<dyn TimerHandler> = Arc::new(CountHandler {
            count: Arc::new(AtomicU32::new(0)),
        });

        for i in 0..5 {
            let task = TimerTask::new(
                format!("task-{i}"),
                TimerSchedule::Delay { secs: 100 },
                vec![],
            );
            engine.schedule(task, handler.clone()).await.unwrap();
        }

        assert_eq!(engine.list_tasks().await.len(), 5);
        engine.shutdown().await.unwrap();
        assert!(engine.list_tasks().await.is_empty());
    }

    #[tokio::test]
    async fn test_handler_error_does_not_crash() {
        let engine = SimpleTimerEngine::new(&default_config());

        struct FailHandler;
        #[async_trait]
        impl TimerHandler for FailHandler {
            async fn handle(&self, _task: &TimerTask) -> Result<(), AppError> {
                Err(AppError::new(ErrorCode::Internal, "boom"))
            }
        }

        let task = TimerTask::new("fail-task", TimerSchedule::Delay { secs: 0 }, vec![]);
        let task_id = task.id.clone();
        engine.schedule(task, Arc::new(FailHandler)).await.unwrap();

        tokio::time::sleep(Duration::from_millis(200)).await;

        let infos = engine.list_tasks().await;
        let info = infos.iter().find(|t| t.id == task_id).unwrap();
        assert_eq!(info.status, TimerTaskStatus::Failed);
        assert_eq!(info.run_count, 1);
    }

    #[test]
    fn stable_slots_for_cluster_timers_and_relative_node_deadlines() {
        let invalid = TimerSchedule::Cron {
            expr: "bad expr".into(),
        };
        assert!(next_fire(&invalid, TimerScope::Node, 1).is_err());
        let cron = TimerSchedule::Cron {
            expr: "0 * * * * *".into(),
        };
        let interval = TimerSchedule::Interval { secs: 60 };
        for now in [1_001, 59_999] {
            for schedule in [&cron, &interval] {
                assert_eq!(
                    next_fire(schedule, TimerScope::Cluster, now).unwrap(),
                    60_000
                );
            }
            assert_eq!(
                next_fire(&interval, TimerScope::Node, now).unwrap(),
                now + 60_000
            );
            assert_eq!(
                next_fire(&TimerSchedule::Delay { secs: 5 }, TimerScope::Cluster, now).unwrap(),
                now + 5_000
            );
            assert_eq!(
                next_fire(
                    &TimerSchedule::Once { at_unix_ms: 30_000 },
                    TimerScope::Cluster,
                    now
                )
                .unwrap(),
                30_000
            );
        }
    }

    #[tokio::test]
    async fn shutdown_finishes_running_handler_and_preserves_only_its_trigger_claim() {
        let lock = Arc::new(SharedTestLock::default());
        verify_shutdown(lock.clone(), lock, false).await;
    }

    #[tokio::test]
    async fn forced_shutdown_cancels_handler_before_releasing_running_lock() {
        let lock = Arc::new(SharedTestLock::default());
        verify_shutdown(lock.clone(), lock, true).await;
    }

    async fn verify_shutdown(
        owner: Arc<dyn DistributedLock>,
        peer: Arc<dyn DistributedLock>,
        stuck: bool,
    ) {
        struct Running {
            entered: tokio::sync::Notify,
            dropped: CancellationToken,
            completed: AtomicU32,
            stuck: bool,
        }
        #[async_trait]
        impl TimerHandler for Running {
            async fn handle(&self, _: &TimerTask) -> Result<(), AppError> {
                let _guard = self.dropped.clone().drop_guard();
                self.entered.notify_one();
                if self.stuck {
                    std::future::pending::<()>().await;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
                self.completed.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }
        let engine = SimpleTimerEngine::new(&default_config())
            .with_lock(owner)
            .with_shutdown_timeout(Duration::from_millis(600));
        let handler = Arc::new(Running {
            entered: tokio::sync::Notify::new(),
            dropped: CancellationToken::new(),
            completed: AtomicU32::new(0),
            stuck,
        });
        let task = TimerTask::new("job", TimerSchedule::Once { at_unix_ms: 1 }, vec![])
            .cluster_id(format!("shutdown-{stuck}"));
        engine
            .schedule(task.clone(), handler.clone())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), handler.entered.notified())
            .await
            .unwrap();
        engine.shutdown().await.unwrap();
        assert!(handler.dropped.is_cancelled());
        assert_eq!(handler.completed.load(Ordering::SeqCst), u32::from(!stuck));
        assert!(engine.schedule(task.clone(), handler).await.is_err());
        assert!(
            claim_trigger(peer.as_ref(), &task, 1)
                .await
                .unwrap()
                .is_none()
        );
        let next = claim_trigger(peer.as_ref(), &task, 2)
            .await
            .unwrap()
            .unwrap();
        assert!(peer.release(&next.running).await.unwrap());
    }

    // Simulate a single backend shared by every engine in a test.
    #[derive(Default)]
    struct SharedTestLock {
        lock: crate::InMemoryLock,
        delay_first_claim: bool,
        claimed: tokio::sync::Notify,
        resume: tokio::sync::Notify,
        claims: AtomicU32,
    }

    #[async_trait]
    impl DistributedLock for SharedTestLock {
        fn lock_name(&self) -> &str {
            "test"
        }

        fn supports_cluster(&self) -> bool {
            true
        }

        async fn try_acquire(&self, key: &str, ttl: u64) -> Result<Option<LockHandle>, AppError> {
            let result = self.lock.try_acquire(key, ttl).await?;
            if self.delay_first_claim
                && key.starts_with("timer-fire:")
                && result.is_some()
                && self.claims.fetch_add(1, Ordering::SeqCst) == 0
            {
                self.claimed.notify_one();
                self.resume.notified().await;
            }
            Ok(result)
        }

        async fn acquire(&self, key: &str, ttl: u64, wait: u64) -> Result<LockHandle, AppError> {
            self.lock.acquire(key, ttl, wait).await
        }

        async fn extend(&self, handle: &LockHandle, ttl: u64) -> Result<bool, AppError> {
            self.lock.extend(handle, ttl).await
        }

        async fn release(&self, handle: &LockHandle) -> Result<bool, AppError> {
            self.lock.release(handle).await
        }
    }

    #[tokio::test]
    async fn replacement_reclaims_an_occurrence_cancelled_before_dispatch() {
        let lock = Arc::new(SharedTestLock {
            delay_first_claim: true,
            ..Default::default()
        });
        let engine = SimpleTimerEngine::new(&default_config()).with_lock(lock.clone());
        let original = Arc::new(CountHandler {
            count: Arc::default(),
        });
        let replacement = Arc::new(CountHandler {
            count: Arc::default(),
        });
        let job =
            TimerTask::new("bill", TimerSchedule::Delay { secs: 0 }, vec![]).cluster_id("billing");
        tokio::time::timeout(Duration::from_secs(2), async {
            engine
                .schedule(job.clone(), original.clone())
                .await
                .unwrap();
            lock.claimed.notified().await;
            engine.schedule(job, replacement.clone()).await.unwrap();
            lock.resume.notify_one();
            while engine.list_tasks().await[0].status != TimerTaskStatus::Completed {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(original.count.load(Ordering::SeqCst), 0);
        assert_eq!(replacement.count.load(Ordering::SeqCst), 1);
        assert_eq!(engine.list_tasks().await[0].run_count, 1);
        assert!(
            lock.lock
                .try_acquire("timer-fire:billing:delay", 1)
                .await
                .unwrap()
                .is_none()
        );
        engine.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn late_peer_skips_a_completed_once_trigger() {
        let lock = Arc::new(SharedTestLock::default());
        verify_late_peer([lock.clone(), lock]).await;
    }

    #[cfg(feature = "redis")]
    #[tokio::test]
    #[ignore = "requires RINFRA_TEST_REDIS_URL"]
    async fn independent_redis_clients_share_trigger_claims() {
        let cfg = rinfra_core::config::RedisLockConfig {
            url: std::env::var("RINFRA_TEST_REDIS_URL").unwrap(),
            key_prefix: format!("timer-test:{}:", uuid::Uuid::new_v4()),
        };
        let first = Arc::new(crate::RedisLock::new(&cfg));
        let second = Arc::new(crate::RedisLock::new(&cfg));
        first.connect().await.unwrap();
        second.connect().await.unwrap();
        verify_shutdown(first.clone(), second.clone(), false).await;
        verify_shutdown(first.clone(), second.clone(), true).await;
        verify_late_peer([first, second]).await;
    }

    async fn verify_late_peer(locks: [Arc<dyn DistributedLock>; 2]) {
        let count = Arc::new(AtomicU32::new(0));
        let handler = Arc::new(CountHandler {
            count: count.clone(),
        });
        for lock in locks {
            let engine = SimpleTimerEngine::new(&default_config()).with_lock(lock);
            let task = TimerTask::new("report", TimerSchedule::Once { at_unix_ms: 123 }, vec![])
                .scope(TimerScope::Cluster);
            assert_eq!(task.id, "report");
            engine.schedule(task, handler.clone()).await.unwrap();
            tokio::time::timeout(Duration::from_secs(1), async {
                while engine.list_tasks().await[0].status != TimerTaskStatus::Completed {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn separate_slots_and_explicit_ids_do_not_suppress_each_other() {
        let lock = crate::InMemoryLock::new();
        let task = TimerTask::new("job", TimerSchedule::Interval { secs: 1 }, vec![])
            .cluster_id("tenant1");
        let first = claim_trigger(&lock, &task, 1000).await.unwrap().unwrap();
        assert!(claim_trigger(&lock, &task, 2000).await.unwrap().is_none());
        lock.release(&first.running).await.unwrap();
        assert!(claim_trigger(&lock, &task, 1000).await.unwrap().is_none());
        assert!(claim_trigger(&lock, &task, 2000).await.unwrap().is_some());
        assert!(
            claim_trigger(&lock, &task.cluster_id("tenant2"), 1000)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn test_engine_name() {
        let engine = SimpleTimerEngine::new(&default_config());
        assert_eq!(engine.engine_name(), "simple");
    }
}

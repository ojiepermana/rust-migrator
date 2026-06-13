//! Bounded scheduling for migrating tables without exceeding runtime limits.
//!
//! Two layers are provided:
//! - [`schedule_ready_tables`] is a pure, synchronous decision helper that picks
//!   which ready tables may start given the configured limits.
//! - [`BoundedScheduler`] is a `tokio` executor that actually runs table and
//!   chunk work behind semaphores so observed parallelism never exceeds the
//!   global, independent, per-class table, and per-class chunk limits.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use migrator_config::MigrationConfig;
use migrator_observability::{ErrorClass, ProgressEvent, ProgressSink};
use thiserror::Error;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SchedulerLimits {
    pub max_parallel_tables: usize,
    pub max_parallel_independent_tables: usize,
    pub max_parallel_chunks: usize,
}

impl SchedulerLimits {
    #[must_use]
    pub const fn bounded(self) -> bool {
        self.max_parallel_tables > 0 && self.max_parallel_chunks > 0
    }

    /// Build global scheduler limits from validated runtime and resource-class config.
    ///
    /// # Errors
    ///
    /// Returns [`SchedulerError`] when runtime limits are missing.
    pub fn from_config(config: &MigrationConfig) -> Result<Self, SchedulerError> {
        let runtime = config
            .runtime
            .as_ref()
            .ok_or(SchedulerError::MissingRuntimeConfig)?;
        let max_parallel_tables = runtime
            .max_parallel_tables
            .ok_or(SchedulerError::MissingMaxParallelTables)? as usize;
        let max_parallel_independent_tables = match runtime.max_parallel_independent_tables.unwrap_or(-1) {
            -1 => max_parallel_tables,
            value if value >= 0 => value as usize,
            _ => 0,
        };
        let max_parallel_chunks = config
            .resource_classes
            .values()
            .filter_map(|class| class.max_parallel_chunks)
            .max()
            .unwrap_or(0) as usize;

        Ok(Self {
            max_parallel_tables,
            max_parallel_independent_tables,
            max_parallel_chunks,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchedulerCandidate {
    pub table: String,
    pub resource_class: String,
    pub independent: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleDecision {
    pub selected: Vec<String>,
    pub blocked_global: Vec<String>,
    pub blocked_independent: Vec<String>,
    pub blocked_resource_class: Vec<String>,
    pub class_usage: BTreeMap<String, usize>,
}

impl ScheduleDecision {
    #[must_use]
    pub fn blocked(&self) -> Vec<String> {
        let mut blocked = self.blocked_global.clone();
        blocked.extend(self.blocked_independent.clone());
        blocked.extend(self.blocked_resource_class.clone());
        blocked
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SchedulerError {
    #[error("runtime config is required for scheduler limits")]
    MissingRuntimeConfig,
    #[error("runtime.max_parallel_tables is required for scheduler limits")]
    MissingMaxParallelTables,
    #[error("unknown resource class `{resource_class}`")]
    UnknownResourceClass { resource_class: String },
}

/// Select ready tables without exceeding global, independent, or per-class limits.
///
/// # Errors
///
/// Returns [`SchedulerError`] when a candidate references an unknown resource class.
pub fn schedule_ready_tables(
    config: &MigrationConfig,
    limits: SchedulerLimits,
    candidates: &[SchedulerCandidate],
) -> Result<ScheduleDecision, SchedulerError> {
    let mut selected = Vec::new();
    let mut blocked_global = Vec::new();
    let mut blocked_independent = Vec::new();
    let mut blocked_resource_class = Vec::new();
    let mut class_usage = BTreeMap::new();
    let mut independent_selected = 0usize;

    for candidate in candidates {
        let class_limit = config
            .resource_classes
            .get(&candidate.resource_class)
            .ok_or_else(|| SchedulerError::UnknownResourceClass {
                resource_class: candidate.resource_class.clone(),
            })?
            .max_parallel_tables
            .unwrap_or(0) as usize;
        let class_used = class_usage.get(&candidate.resource_class).copied().unwrap_or(0);

        if selected.len() >= limits.max_parallel_tables {
            blocked_global.push(candidate.table.clone());
            continue;
        }
        if candidate.independent && independent_selected >= limits.max_parallel_independent_tables {
            blocked_independent.push(candidate.table.clone());
            continue;
        }
        if class_limit > 0 && class_used >= class_limit {
            blocked_resource_class.push(candidate.table.clone());
            continue;
        }

        selected.push(candidate.table.clone());
        *class_usage.entry(candidate.resource_class.clone()).or_insert(0) += 1;
        if candidate.independent {
            independent_selected += 1;
        }
    }

    Ok(ScheduleDecision {
        selected,
        blocked_global,
        blocked_independent,
        blocked_resource_class,
        class_usage,
    })
}

/// One table to run, tagged with the resource class whose limits govern it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSpec {
    pub table: String,
    pub resource_class: String,
    pub independent: bool,
}

/// Handle passed into each table closure for running that table's chunks under
/// the per-resource-class chunk limit.
///
/// Every chunk must go through [`ChunkScope::run_chunk`]; this is what keeps
/// chunk parallelism bounded and what lets a failure elsewhere short-circuit
/// remaining chunks instead of spawning freely.
#[derive(Clone)]
pub struct ChunkScope {
    resource_class: String,
    chunk: Arc<Semaphore>,
    cancel: Arc<AtomicBool>,
}

impl ChunkScope {
    /// Resource class whose `max_parallel_chunks` limit governs this scope.
    #[must_use]
    pub fn resource_class(&self) -> &str {
        &self.resource_class
    }

    /// `true` once any table has failed under fail-fast, or the run was cancelled.
    #[must_use]
    pub fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::SeqCst)
    }

    /// Run one chunk's work while holding a per-class chunk permit.
    ///
    /// Returns `None` without invoking `work` when the run has already been
    /// cancelled, so callers naturally stop launching new chunk work.
    pub async fn run_chunk<F, Fut, T>(&self, work: F) -> Option<T>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = T>,
    {
        if self.cancelled() {
            return None;
        }
        let _permit = self
            .chunk
            .clone()
            .acquire_owned()
            .await
            .expect("chunk semaphore is never closed");
        if self.cancelled() {
            return None;
        }
        Some(work().await)
    }
}

/// Context handed to a table closure once its table-level permits are held.
pub struct TableContext {
    pub spec: TableSpec,
    pub chunks: ChunkScope,
}

/// Aggregate result of a [`BoundedScheduler::run_plan`] invocation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunOutcome {
    /// Tables whose closure returned `Ok`.
    pub completed: usize,
    /// Tables skipped because the run was already cancelled when they started.
    pub skipped: usize,
}

/// Failure returned by [`BoundedScheduler::run_plan`].
#[derive(Debug)]
pub enum RunFailure<E> {
    /// A table closure returned an error; carries the first failure observed.
    Table { table: String, error: E },
    /// The run could not be scheduled (e.g. an unknown resource class).
    Scheduler(SchedulerError),
}

enum TableResult<E> {
    Done,
    Skipped,
    Failed { table: String, error: E },
}

struct ClassGates {
    table: Arc<Semaphore>,
    chunk: Arc<Semaphore>,
}

/// A `tokio` executor that runs table and chunk work behind semaphores so that
/// observed parallelism never exceeds the configured limits.
pub struct BoundedScheduler {
    global: Arc<Semaphore>,
    independent: Arc<Semaphore>,
    classes: BTreeMap<String, ClassGates>,
    fail_fast: bool,
}

/// Convert an optional limit into a semaphore permit count, treating unset or
/// zero as "unbounded" so a missing class limit never deadlocks the run.
fn permits(limit: Option<u32>) -> usize {
    match limit {
        Some(0) | None => Semaphore::MAX_PERMITS,
        Some(value) => value as usize,
    }
}

impl BoundedScheduler {
    /// Build a scheduler from validated runtime and resource-class config.
    ///
    /// # Errors
    ///
    /// Returns [`SchedulerError`] when the runtime limits are missing.
    pub fn from_config(config: &MigrationConfig) -> Result<Self, SchedulerError> {
        let limits = SchedulerLimits::from_config(config)?;
        let runtime = config
            .runtime
            .as_ref()
            .ok_or(SchedulerError::MissingRuntimeConfig)?;

        let mut classes = BTreeMap::new();
        for (name, class) in &config.resource_classes {
            classes.insert(
                name.clone(),
                ClassGates {
                    table: Arc::new(Semaphore::new(permits(class.max_parallel_tables))),
                    chunk: Arc::new(Semaphore::new(permits(class.max_parallel_chunks))),
                },
            );
        }

        Ok(Self {
            global: Arc::new(Semaphore::new(limits.max_parallel_tables.max(1))),
            independent: Arc::new(Semaphore::new(limits.max_parallel_independent_tables.max(1))),
            classes,
            // Default to stopping the run on the first failure, matching Go.
            fail_fast: runtime.fail_fast.unwrap_or(true),
        })
    }

    /// Run every table concurrently, bounded by the global, independent,
    /// per-class table, and per-class chunk limits.
    ///
    /// Each table's `run_table` closure receives a [`TableContext`] whose
    /// [`ChunkScope`] must be used for chunk work. Under fail-fast the first
    /// failure cancels the run: tables not yet started are skipped and in-flight
    /// chunk work short-circuits.
    ///
    /// # Errors
    ///
    /// Returns [`RunFailure::Scheduler`] if a table names an unknown resource
    /// class, or [`RunFailure::Table`] carrying the first table failure.
    pub async fn run_plan<F, Fut, E>(
        &self,
        run_id: &str,
        tables: Vec<TableSpec>,
        progress: Arc<dyn ProgressSink>,
        run_table: F,
    ) -> Result<RunOutcome, RunFailure<E>>
    where
        F: Fn(TableContext) -> Fut + Send + Sync + Clone + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: std::fmt::Display + Send + 'static,
    {
        // Validate resource classes before spawning so an unknown class is a
        // scheduling error, not a partially executed run.
        for spec in &tables {
            if !self.classes.contains_key(&spec.resource_class) {
                return Err(RunFailure::Scheduler(SchedulerError::UnknownResourceClass {
                    resource_class: spec.resource_class.clone(),
                }));
            }
        }

        let cancel = Arc::new(AtomicBool::new(false));
        let fail_fast = self.fail_fast;
        let mut join_set: JoinSet<TableResult<E>> = JoinSet::new();

        for spec in tables {
            let gates = self.classes.get(&spec.resource_class).expect("class validated above");
            let class_table = gates.table.clone();
            let class_chunk = gates.chunk.clone();
            let global = self.global.clone();
            let independent = self.independent.clone();
            let cancel = cancel.clone();
            let progress = progress.clone();
            let run_table = run_table.clone();
            let run_id = run_id.to_string();

            join_set.spawn(async move {
                // Acquire in a fixed order (class-table -> independent -> global)
                // across every task so the wait graph stays acyclic: a task only
                // ever waits "up" a level, never back down, so no deadlock.
                let _class_permit = class_table
                    .acquire_owned()
                    .await
                    .expect("table semaphore is never closed");
                let _independent_permit = if spec.independent {
                    Some(
                        independent
                            .acquire_owned()
                            .await
                            .expect("independent semaphore is never closed"),
                    )
                } else {
                    None
                };
                let _global_permit = global
                    .acquire_owned()
                    .await
                    .expect("global semaphore is never closed");

                if cancel.load(Ordering::SeqCst) {
                    progress.record(&ProgressEvent::new(&run_id, &spec.table, "skipped"));
                    return TableResult::Skipped;
                }

                progress.record(&ProgressEvent::new(&run_id, &spec.table, "running"));
                let scope = ChunkScope {
                    resource_class: spec.resource_class.clone(),
                    chunk: class_chunk,
                    cancel: cancel.clone(),
                };
                let table = spec.table.clone();
                let ctx = TableContext { spec, chunks: scope };

                match run_table(ctx).await {
                    Ok(()) => {
                        progress.record(&ProgressEvent::new(&run_id, &table, "done"));
                        TableResult::Done
                    }
                    Err(error) => {
                        progress.record(
                            &ProgressEvent::new(&run_id, &table, "failed")
                                .with_error(ErrorClass::Fatal, error.to_string()),
                        );
                        if fail_fast {
                            cancel.store(true, Ordering::SeqCst);
                        }
                        TableResult::Failed { table, error }
                    }
                }
            });
        }

        let mut outcome = RunOutcome::default();
        let mut first_failure: Option<(String, E)> = None;
        while let Some(joined) = join_set.join_next().await {
            match joined.expect("scheduler table task panicked") {
                TableResult::Done => outcome.completed += 1,
                TableResult::Skipped => outcome.skipped += 1,
                TableResult::Failed { table, error } => {
                    if first_failure.is_none() {
                        first_failure = Some((table, error));
                    }
                }
            }
        }

        match first_failure {
            Some((table, error)) => Err(RunFailure::Table { table, error }),
            None => Ok(outcome),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use migrator_config::load_config_str;

    #[test]
    fn builds_limits_from_runtime_and_resource_classes() -> Result<(), Box<dyn std::error::Error>> {
        let config = load_config_str(
            r#"
project: { name: demo }
runtime:
  max_parallel_tables: 4
  max_parallel_independent_tables: 2
resource_classes:
  small: { max_parallel_tables: 2, max_parallel_chunks: 1 }
  huge: { max_parallel_tables: 1, max_parallel_chunks: 8 }
mysql: { dsn_env: MYSQL_DSN }
postgres: { dsn_env: POSTGRES_DSN }
tables:
    users:
        source_table: users
        target_table: users
        mysql_source: default
        mode: direct_copy
        resource_class: small
        columns: [{ source: id, target: id, kind: direct }]
"#,
        )?;

        let limits = SchedulerLimits::from_config(&config)?;
        assert_eq!(limits.max_parallel_tables, 4);
        assert_eq!(limits.max_parallel_independent_tables, 2);
        assert_eq!(limits.max_parallel_chunks, 8);
        assert!(limits.bounded());
        Ok(())
    }

    #[test]
    fn respects_global_independent_and_class_limits() -> Result<(), Box<dyn std::error::Error>> {
                let config = migrator_config::MigrationConfig {
                        runtime: Some(migrator_config::RuntimeConfig {
                                max_parallel_tables: Some(3),
                                max_parallel_independent_tables: Some(1),
                                ..Default::default()
                        }),
                        resource_classes: std::collections::BTreeMap::from([
                                (
                                        "small".to_string(),
                                        migrator_config::ResourceClassConfig {
                                                max_parallel_tables: Some(1),
                                                max_parallel_chunks: Some(1),
                                        },
                                ),
                                (
                                        "medium".to_string(),
                                        migrator_config::ResourceClassConfig {
                                                max_parallel_tables: Some(2),
                                                max_parallel_chunks: Some(2),
                                        },
                                ),
                        ]),
                        ..Default::default()
                };

        let decision = schedule_ready_tables(
            &config,
            SchedulerLimits::from_config(&config)?,
            &[
                SchedulerCandidate {
                    table: "countries".to_string(),
                    resource_class: "small".to_string(),
                    independent: true,
                },
                SchedulerCandidate {
                    table: "users".to_string(),
                    resource_class: "small".to_string(),
                    independent: true,
                },
                SchedulerCandidate {
                    table: "transactions".to_string(),
                    resource_class: "medium".to_string(),
                    independent: false,
                },
                SchedulerCandidate {
                    table: "items".to_string(),
                    resource_class: "medium".to_string(),
                    independent: false,
                },
            ],
        )?;

        assert_eq!(decision.selected, vec!["countries", "transactions", "items"]);
        assert_eq!(decision.blocked_independent, vec!["users"]);
        assert!(decision.blocked_global.is_empty());
        assert!(decision.blocked_resource_class.is_empty());
        assert_eq!(decision.class_usage.get("small"), Some(&1));
        assert_eq!(decision.class_usage.get("medium"), Some(&2));
        Ok(())
    }

    // --- BoundedScheduler executor: limiter gate ---

    use migrator_observability::NoopProgressSink;
    use std::sync::atomic::AtomicUsize;
    use tokio::time::{sleep, Duration};

    /// Build a minimal config carrying just the runtime limits and resource
    /// classes the scheduler needs, bypassing full validation.
    fn scheduler_config(
        runtime: migrator_config::RuntimeConfig,
        classes: &[(&str, u32, u32)],
    ) -> MigrationConfig {
        MigrationConfig {
            runtime: Some(runtime),
            resource_classes: classes
                .iter()
                .map(|(name, tables, chunks)| {
                    (
                        (*name).to_string(),
                        migrator_config::ResourceClassConfig {
                            max_parallel_tables: Some(*tables),
                            max_parallel_chunks: Some(*chunks),
                        },
                    )
                })
                .collect(),
            ..Default::default()
        }
    }

    fn runtime(tables: u32, independent: i32) -> migrator_config::RuntimeConfig {
        migrator_config::RuntimeConfig {
            max_parallel_tables: Some(tables),
            max_parallel_independent_tables: Some(independent),
            ..Default::default()
        }
    }

    /// Increment `active`, record the peak into `peak`, then decrement after the
    /// hold window — capturing the maximum observed concurrency.
    async fn observe_peak(active: &AtomicUsize, peak: &AtomicUsize, hold: Duration) {
        let now = active.fetch_add(1, Ordering::SeqCst) + 1;
        peak.fetch_max(now, Ordering::SeqCst);
        sleep(hold).await;
        active.fetch_sub(1, Ordering::SeqCst);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn global_limit_caps_total_table_parallelism() {
        // Global = 2; independent and class limits set high so only global binds.
        let config = scheduler_config(runtime(2, 10), &[("small", 10, 10)]);
        let scheduler = BoundedScheduler::from_config(&config).expect("scheduler builds");
        let tables = (0..6)
            .map(|i| TableSpec {
                table: format!("t{i}"),
                resource_class: "small".to_string(),
                independent: true,
            })
            .collect();

        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let (a, p) = (active.clone(), peak.clone());

        let result: Result<RunOutcome, RunFailure<String>> = scheduler
            .run_plan("run", tables, Arc::new(NoopProgressSink), move |_ctx| {
                let (a, p) = (a.clone(), p.clone());
                async move {
                    observe_peak(&a, &p, Duration::from_millis(40)).await;
                    Ok(())
                }
            })
            .await;

        assert_eq!(result.expect("run succeeds").completed, 6);
        let observed = peak.load(Ordering::SeqCst);
        assert!(observed <= 2, "global peak {observed} exceeded limit 2");
        assert!(observed >= 2, "global peak {observed} never reached the limit; test not exercising contention");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn independent_limit_caps_only_independent_tables() {
        // Global high so it never binds; independent = 2.
        let config = scheduler_config(runtime(10, 2), &[("small", 10, 10)]);
        let scheduler = BoundedScheduler::from_config(&config).expect("scheduler builds");
        let mut tables: Vec<TableSpec> = (0..4)
            .map(|i| TableSpec {
                table: format!("ind{i}"),
                resource_class: "small".to_string(),
                independent: true,
            })
            .collect();
        tables.extend((0..3).map(|i| TableSpec {
            table: format!("dep{i}"),
            resource_class: "small".to_string(),
            independent: false,
        }));

        let ind_active = Arc::new(AtomicUsize::new(0));
        let ind_peak = Arc::new(AtomicUsize::new(0));
        let (a, p) = (ind_active.clone(), ind_peak.clone());

        let result: Result<RunOutcome, RunFailure<String>> = scheduler
            .run_plan("run", tables, Arc::new(NoopProgressSink), move |ctx| {
                let (a, p) = (a.clone(), p.clone());
                async move {
                    if ctx.spec.independent {
                        observe_peak(&a, &p, Duration::from_millis(40)).await;
                    } else {
                        sleep(Duration::from_millis(40)).await;
                    }
                    Ok(())
                }
            })
            .await;

        assert_eq!(result.expect("run succeeds").completed, 7);
        let observed = ind_peak.load(Ordering::SeqCst);
        assert!(observed <= 2, "independent peak {observed} exceeded limit 2");
        assert!(observed >= 2, "independent peak {observed} never reached the limit");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn per_class_table_limit_is_isolated_per_class() {
        // Global and independent high; class table limits: small=1, big=3.
        let config = scheduler_config(runtime(20, 20), &[("small", 1, 10), ("big", 3, 10)]);
        let scheduler = BoundedScheduler::from_config(&config).expect("scheduler builds");
        let mut tables: Vec<TableSpec> = (0..3)
            .map(|i| TableSpec {
                table: format!("small{i}"),
                resource_class: "small".to_string(),
                independent: false,
            })
            .collect();
        tables.extend((0..4).map(|i| TableSpec {
            table: format!("big{i}"),
            resource_class: "big".to_string(),
            independent: false,
        }));

        let small_peak = Arc::new(AtomicUsize::new(0));
        let small_active = Arc::new(AtomicUsize::new(0));
        let big_peak = Arc::new(AtomicUsize::new(0));
        let big_active = Arc::new(AtomicUsize::new(0));
        let (sp, sa, bp, ba) = (
            small_peak.clone(),
            small_active.clone(),
            big_peak.clone(),
            big_active.clone(),
        );

        let result: Result<RunOutcome, RunFailure<String>> = scheduler
            .run_plan("run", tables, Arc::new(NoopProgressSink), move |ctx| {
                let (sp, sa, bp, ba) = (sp.clone(), sa.clone(), bp.clone(), ba.clone());
                async move {
                    if ctx.spec.resource_class == "small" {
                        observe_peak(&sa, &sp, Duration::from_millis(40)).await;
                    } else {
                        observe_peak(&ba, &bp, Duration::from_millis(40)).await;
                    }
                    Ok(())
                }
            })
            .await;

        assert_eq!(result.expect("run succeeds").completed, 7);
        assert_eq!(small_peak.load(Ordering::SeqCst), 1, "small class table limit must be 1");
        let big = big_peak.load(Ordering::SeqCst);
        assert!(big <= 3, "big class peak {big} exceeded limit 3");
        assert!(big >= 2, "big class peak {big} never reached the limit");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn per_class_chunk_limit_bounds_chunk_parallelism() {
        // Table limits high; chunk limit for the class is 2.
        let config = scheduler_config(runtime(20, 20), &[("small", 10, 2)]);
        let scheduler = BoundedScheduler::from_config(&config).expect("scheduler builds");
        let tables = (0..4)
            .map(|i| TableSpec {
                table: format!("t{i}"),
                resource_class: "small".to_string(),
                independent: false,
            })
            .collect();

        let chunk_active = Arc::new(AtomicUsize::new(0));
        let chunk_peak = Arc::new(AtomicUsize::new(0));
        let (a, p) = (chunk_active.clone(), chunk_peak.clone());

        let result: Result<RunOutcome, RunFailure<String>> = scheduler
            .run_plan("run", tables, Arc::new(NoopProgressSink), move |ctx| {
                let (a, p) = (a.clone(), p.clone());
                async move {
                    for _ in 0..3 {
                        let (a, p) = (a.clone(), p.clone());
                        ctx.chunks
                            .run_chunk(|| async move {
                                observe_peak(&a, &p, Duration::from_millis(40)).await;
                            })
                            .await;
                    }
                    Ok(())
                }
            })
            .await;

        assert_eq!(result.expect("run succeeds").completed, 4);
        let observed = chunk_peak.load(Ordering::SeqCst);
        assert!(observed <= 2, "chunk peak {observed} exceeded class chunk limit 2");
        assert!(observed >= 2, "chunk peak {observed} never reached the limit");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn fail_fast_cancels_remaining_tables() {
        // Serialize with global = 1 so the first table runs and fails before any
        // other acquires its permit; default fail_fast skips the rest.
        let config = scheduler_config(runtime(1, 10), &[("small", 10, 10)]);
        let scheduler = BoundedScheduler::from_config(&config).expect("scheduler builds");
        let tables = (0..4)
            .map(|i| TableSpec {
                table: format!("t{i}"),
                resource_class: "small".to_string(),
                independent: true,
            })
            .collect();

        let ran = Arc::new(AtomicUsize::new(0));
        let r = ran.clone();

        let result: Result<RunOutcome, RunFailure<String>> = scheduler
            .run_plan("run", tables, Arc::new(NoopProgressSink), move |ctx| {
                let r = r.clone();
                async move {
                    r.fetch_add(1, Ordering::SeqCst);
                    if ctx.spec.table == "t0" {
                        sleep(Duration::from_millis(10)).await;
                        return Err("boom".to_string());
                    }
                    sleep(Duration::from_millis(40)).await;
                    Ok(())
                }
            })
            .await;

        match result {
            Err(RunFailure::Table { table, error }) => {
                assert_eq!(table, "t0");
                assert_eq!(error, "boom");
            }
            other => panic!("expected table failure, got {other:?}"),
        }
        assert_eq!(ran.load(Ordering::SeqCst), 1, "fail-fast should stop after the first table");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn without_fail_fast_other_tables_still_run() {
        let config = scheduler_config(
            migrator_config::RuntimeConfig {
                max_parallel_tables: Some(1),
                max_parallel_independent_tables: Some(10),
                fail_fast: Some(false),
                ..Default::default()
            },
            &[("small", 10, 10)],
        );
        let scheduler = BoundedScheduler::from_config(&config).expect("scheduler builds");
        let tables = (0..4)
            .map(|i| TableSpec {
                table: format!("t{i}"),
                resource_class: "small".to_string(),
                independent: true,
            })
            .collect();

        let ran = Arc::new(AtomicUsize::new(0));
        let r = ran.clone();

        let result: Result<RunOutcome, RunFailure<String>> = scheduler
            .run_plan("run", tables, Arc::new(NoopProgressSink), move |ctx| {
                let r = r.clone();
                async move {
                    r.fetch_add(1, Ordering::SeqCst);
                    if ctx.spec.table == "t0" {
                        return Err("boom".to_string());
                    }
                    Ok(())
                }
            })
            .await;

        assert!(matches!(result, Err(RunFailure::Table { .. })));
        assert_eq!(ran.load(Ordering::SeqCst), 4, "without fail-fast every table still runs");
    }

    #[tokio::test]
    async fn unknown_resource_class_is_a_scheduler_error() {
        let config = scheduler_config(runtime(2, 2), &[("small", 1, 1)]);
        let scheduler = BoundedScheduler::from_config(&config).expect("scheduler builds");
        let tables = vec![TableSpec {
            table: "t0".to_string(),
            resource_class: "ghost".to_string(),
            independent: true,
        }];

        let result: Result<RunOutcome, RunFailure<String>> = scheduler
            .run_plan("run", tables, Arc::new(NoopProgressSink), move |_ctx| async move { Ok(()) })
            .await;

        assert!(matches!(
            result,
            Err(RunFailure::Scheduler(SchedulerError::UnknownResourceClass { .. }))
        ));
    }
}
#![forbid(unsafe_code)]

use super::*;
use crate::{BoxError, Health, Spec};
use std::{
    collections::HashMap,
    sync::{
        LazyLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::sync::Semaphore;

static FIXTURES: LazyLock<Mutex<HashMap<String, Arc<Fixture>>>> = LazyLock::new(Mutex::default);
static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    builds: AtomicUsize,
    created: AtomicUsize,
    drops: AtomicUsize,
    error_drops: AtomicUsize,
    assembly_drops: AtomicUsize,
    cleanup_started: AtomicBool,
    factory_entered: AtomicBool,
    factory_open: Mutex<bool>,
    factory_changed: Condvar,
    cleanup_gate: Semaphore,
    fail_gate: Semaphore,
    blocking_entered: AtomicBool,
    blocking_open: Mutex<bool>,
    blocking_changed: Condvar,
    core_observer: Mutex<Option<(Observer, tokio::runtime::Handle)>>,
}

fn fixture() -> (String, Arc<Fixture>) {
    let key = NEXT.fetch_add(1, Ordering::SeqCst).to_string();
    let fixture = Arc::new(Fixture {
        builds: AtomicUsize::new(0),
        created: AtomicUsize::new(0),
        drops: AtomicUsize::new(0),
        error_drops: AtomicUsize::new(0),
        assembly_drops: AtomicUsize::new(0),
        cleanup_started: AtomicBool::new(false),
        factory_entered: AtomicBool::new(false),
        factory_open: Mutex::new(false),
        factory_changed: Condvar::new(),
        cleanup_gate: Semaphore::new(0),
        fail_gate: Semaphore::new(0),
        blocking_entered: AtomicBool::new(false),
        blocking_open: Mutex::new(false),
        blocking_changed: Condvar::new(),
        core_observer: Mutex::new(None),
    });
    FIXTURES
        .lock()
        .unwrap()
        .insert(key.clone(), fixture.clone());
    (key, fixture)
}

/// Lets the fixture's blocking work end, also when an assertion fails first.
struct Release(Arc<Fixture>);

impl Drop for Release {
    fn drop(&mut self) {
        *self.0.blocking_open.lock().unwrap() = true;
        self.0.blocking_changed.notify_all();
    }
}

struct Resource(Arc<Fixture>);

impl Drop for Resource {
    fn drop(&mut self) {
        self.0.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Debug)]
struct SecretError(Arc<Fixture>);

impl std::fmt::Debug for Fixture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Fixture").finish_non_exhaustive()
    }
}

impl std::fmt::Display for SecretError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("secret-test-credential")
    }
}

impl std::error::Error for SecretError {}

impl Drop for SecretError {
    fn drop(&mut self) {
        self.0.error_drops.fetch_add(1, Ordering::SeqCst);
    }
}

fn factory(args: Vec<String>) -> Result<App, BuildError> {
    let fixture = FIXTURES.lock().unwrap().get(&args[0]).unwrap().clone();
    fixture.builds.fetch_add(1, Ordering::SeqCst);
    let mode = args.get(1).cloned().unwrap_or_default();
    if mode == "factory-block" {
        fixture.factory_entered.store(true, Ordering::SeqCst);
        let mut open = fixture.factory_open.lock().unwrap();
        while !*open {
            open = fixture.factory_changed.wait(open).unwrap();
        }
    }
    if mode == "factory-panic" {
        panic!("private factory diagnostic");
    }
    if mode == "config" {
        return Err(BuildError::new(
            BuildErrorKind::Configuration,
            "safe configuration diagnostic",
        ));
    }
    if mode == "usage" {
        return Err(BuildError::new(
            BuildErrorKind::Usage,
            "safe usage diagnostic",
        ));
    }
    let finite = mode.starts_with("finite");
    let assembly = AssemblyCapture(fixture.clone());
    let spec = if finite {
        Spec::new("root").finite()
    } else {
        Spec::new("root")
    };
    let mut app = App::new();
    if mode.starts_with("hang-cleanup") {
        app.cleanup_grace(Duration::from_millis(50));
    }
    app.service_fn(spec, move |context| async move {
        let _assembly = assembly;
        fixture.created.fetch_add(1, Ordering::SeqCst);
        let resource = Resource(fixture.clone());
        let cleanup_fixture = fixture.clone();
        let slow = mode == "slow-cleanup" || mode == "late-fail-slow";
        let cleanup_failed = mode == "finite-cleanup-fail";
        context
            .defer("resource", async move {
                cleanup_fixture
                    .cleanup_started
                    .store(true, Ordering::SeqCst);
                if slow {
                    cleanup_fixture
                        .cleanup_gate
                        .acquire()
                        .await
                        .unwrap()
                        .forget();
                }
                drop(resource);
                if cleanup_failed {
                    Err::<(), BoxError>(Box::new(SecretError(cleanup_fixture)))
                } else {
                    Ok(())
                }
            })
            .map_err(|_| std::io::Error::other("cleanup registration rejected"))?;
        // Registered last, so it runs before the resource is released.
        if mode == "hang-cleanup" {
            context.defer("hangs", std::future::pending::<crate::Result>())?;
        }
        if mode == "hang-cleanup-blocking" {
            let blocking = fixture.clone();
            context.defer("hangs", async move {
                tokio::task::spawn_blocking(move || {
                    let mut open = blocking.blocking_open.lock().unwrap();
                    while !*open {
                        open = blocking.blocking_changed.wait(open).unwrap();
                    }
                })
                .await
            })?;
        }
        if mode == "blocking" {
            let blocking_fixture = fixture.clone();
            context.spawn_blocking("blocking", move || {
                blocking_fixture
                    .blocking_entered
                    .store(true, Ordering::SeqCst);
                let mut open = blocking_fixture.blocking_open.lock().unwrap();
                while !*open {
                    open = blocking_fixture.blocking_changed.wait(open).unwrap();
                }
                Ok::<(), BoxError>(())
            })?;
        }
        if mode == "runtime-blocking" {
            *fixture.core_observer.lock().unwrap() =
                Some((context.app(), tokio::runtime::Handle::current()));
            let blocking = fixture.clone();
            // Deliberately unmanaged: core drain must precede runtime release.
            tokio::task::spawn_blocking(move || {
                blocking.blocking_entered.store(true, Ordering::SeqCst);
                let mut open = blocking.blocking_open.lock().unwrap();
                while !*open {
                    open = blocking.blocking_changed.wait(open).unwrap();
                }
            });
        }
        if mode == "unknown" {
            context.set_health(Health::Unknown);
        }
        context.ready();
        if mode == "late-fail-slow" {
            // Fails after availability without any stop request from Java.
            fixture.fail_gate.acquire().await.unwrap().forget();
            return Err::<(), BoxError>(Box::new(SecretError(fixture)));
        }
        if mode == "finite-fail" {
            return Err::<(), BoxError>(Box::new(SecretError(fixture)));
        }
        if finite {
            return Ok::<(), BoxError>(());
        }
        context.stopping().await;
        if mode == "post-fail" {
            return Err(Box::new(SecretError(fixture)) as BoxError);
        }
        Ok(())
    });
    Ok(app)
}

fn bridge(timeout: Duration) -> Arc<Bridge> {
    Arc::new(Bridge {
        slot: Mutex::new(None),
        factory,
        timeout,
        version: "test 1".into(),
    })
}

fn until(mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !predicate() {
        assert!(
            Instant::now() < deadline,
            "condition did not become observable"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn ordinary_round_trip_restarts_only_after_resource_release() {
    let (key, fixture) = fixture();
    let bridge = bridge(Duration::from_secs(2));
    assert_eq!(bridge.version(), "test 1");
    assert_eq!(bridge.status(), IDLE);
    assert_eq!(bridge.start(vec![key.clone()]), 0);
    assert_eq!(bridge.status(), RUNNING);
    assert_eq!(bridge.start(vec![key.clone()]), ALREADY_RUNNING);
    assert_eq!(fixture.builds.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.stop(2000), 0);
    assert_eq!(fixture.drops.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.status(), IDLE);
    assert_eq!(bridge.stop(0), NOT_RUNNING);
    assert_eq!(bridge.start(vec![key]), 0);
    assert_eq!(bridge.stop(2000), 0);
    assert_eq!(fixture.drops.load(Ordering::SeqCst), 2);
}

#[test]
fn concurrent_starts_build_only_one_application() {
    let (key, fixture) = fixture();
    let bridge = bridge(Duration::from_secs(2));
    let gate = Arc::new(std::sync::Barrier::new(3));
    let joins: Vec<_> = (0..2)
        .map(|_| {
            let bridge = bridge.clone();
            let key = key.clone();
            let gate = gate.clone();
            thread::spawn(move || {
                gate.wait();
                bridge.start(vec![key])
            })
        })
        .collect();
    gate.wait();
    let mut codes: Vec<_> = joins.into_iter().map(|j| j.join().unwrap()).collect();
    codes.sort();
    assert_eq!(codes, [0, ALREADY_RUNNING]);
    assert_eq!(fixture.builds.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.stop(2000), 0);
}

#[test]
fn stop_waiters_have_independent_budgets_and_cleanup_keeps_slot() {
    let (key, fixture) = fixture();
    let bridge = bridge(Duration::from_secs(2));
    assert_eq!(bridge.start(vec![key.clone(), "slow-cleanup".into()]), 0);
    let long = bridge.clone();
    let long = thread::spawn(move || long.stop(2000));
    until(|| fixture.cleanup_started.load(Ordering::SeqCst));
    assert_eq!(bridge.stop(1), STOP_TIMED_OUT);
    assert_eq!(bridge.start(vec![key]), BUSY);
    assert_eq!(fixture.drops.load(Ordering::SeqCst), 0);
    fixture.cleanup_gate.add_permits(1);
    assert_eq!(long.join().unwrap(), 0);
    assert_eq!(fixture.drops.load(Ordering::SeqCst), 1);
}

#[test]
fn a_cleanup_past_its_limit_frees_the_slot_once_its_blocking_work_has_ended() {
    let (key, fixture) = fixture();
    let release = Release(fixture.clone());
    let bridge = bridge(Duration::from_secs(2));
    assert_eq!(bridge.start(vec![key.clone(), "hang-cleanup".into()]), 0);
    assert_eq!(bridge.stop(2000), FAULT);
    assert_eq!(fixture.drops.load(Ordering::SeqCst), 1);

    // The dropped action left a blocking closure behind: the runtime waits for it.
    assert_eq!(
        bridge.start(vec![key.clone(), "hang-cleanup-blocking".into()]),
        0
    );
    let stopped = bridge.stop(300);
    let drops = fixture.drops.load(Ordering::SeqCst);
    let restarted = bridge.start(vec![key.clone()]);
    drop(release);
    assert_eq!(stopped, STOP_TIMED_OUT);
    assert_eq!(drops, 2, "the next cleanup action never ran");
    assert_eq!(restarted, BUSY);
    until(|| bridge.status() == FAILED);
    assert_eq!(bridge.start(vec![key]), 0);
    assert_eq!(bridge.stop(2000), 0);
}

#[test]
fn a_self_stop_after_availability_is_reported_as_stopping_while_it_drains() {
    let (key, fixture) = fixture();
    let bridge = bridge(Duration::from_secs(2));
    assert_eq!(bridge.start(vec![key, "late-fail-slow".into()]), 0);
    assert_eq!(bridge.status(), RUNNING);
    fixture.fail_gate.add_permits(1);
    // The owner observes the phase asynchronously; the held cleanup keeps it
    // draining, so STOPPING has to appear before the gate opens.
    until(|| fixture.cleanup_started.load(Ordering::SeqCst));
    until(|| bridge.status() == STOPPING);
    fixture.cleanup_gate.add_permits(1);
    until(|| bridge.status() == FAILED);
    assert_eq!(bridge.stop(0), NOT_RUNNING);
    assert!(!bridge.last_error().contains("secret-test"));
}

#[test]
fn stop_during_factory_is_persistent_and_never_publishes_running() {
    let (key, fixture) = fixture();
    let bridge = bridge(Duration::from_secs(2));
    let starting = bridge.clone();
    let start = thread::spawn(move || starting.start(vec![key, "factory-block".into()]));
    until(|| fixture.factory_entered.load(Ordering::SeqCst));
    assert_eq!(bridge.stop(0), STOP_TIMED_OUT);
    assert_eq!(start.join().unwrap(), CANCELLED);
    assert_eq!(bridge.status(), STOPPING);
    *fixture.factory_open.lock().unwrap() = true;
    fixture.factory_changed.notify_all();
    until(|| bridge.status() == IDLE);
    assert!(!fixture.cleanup_started.load(Ordering::SeqCst));
}

#[test]
fn startup_deadline_latches_stop_even_while_factory_is_blocked() {
    let (key, fixture) = fixture();
    let bridge = bridge(Duration::from_millis(30));
    assert_eq!(
        bridge.start(vec![key.clone(), "factory-block".into()]),
        STARTUP_FAILED
    );
    assert_eq!(bridge.start(vec![key]), BUSY);
    *fixture.factory_open.lock().unwrap() = true;
    fixture.factory_changed.notify_all();
    until(|| bridge.status() == FAILED);
    assert_eq!(bridge.stop(100), NOT_RUNNING);
}

#[test]
fn initialized_unknown_health_does_not_satisfy_start() {
    let (key, fixture) = fixture();
    // Long enough for the root to run and initialize first, even emulated;
    // too short a budget would expire before that and test nothing.
    let bridge = bridge(Duration::from_millis(500));
    assert_eq!(bridge.start(vec![key, "unknown".into()]), STARTUP_FAILED);
    until(|| bridge.status() == FAILED);
    assert_eq!(
        fixture.created.load(Ordering::SeqCst),
        1,
        "the service never initialized within the start budget"
    );
    assert_eq!(fixture.drops.load(Ordering::SeqCst), 1);
}

#[test]
fn finite_success_and_cleanup_failure_use_actual_report() {
    let (key, fixture) = fixture();
    let bridge = bridge(Duration::from_secs(2));
    assert_eq!(bridge.start(vec![key.clone(), "finite".into()]), 0);
    until(|| bridge.status() == IDLE);
    assert_eq!(fixture.drops.load(Ordering::SeqCst), 1);
    assert_eq!(
        bridge.start(vec![key, "finite-cleanup-fail".into()]),
        STARTUP_FAILED
    );
    until(|| bridge.status() == FAILED);
    assert_eq!(fixture.error_drops.load(Ordering::SeqCst), 1);
    assert!(!bridge.last_error().contains("secret-test"));
}

#[test]
fn old_metadata_waiter_does_not_hold_business_error_or_affect_new_generation() {
    let (key, fixture) = fixture();
    let bridge = bridge(Duration::from_secs(2));
    assert_eq!(bridge.start(vec![key.clone(), "post-fail".into()]), 0);
    let old = bridge.slot.lock().unwrap().clone().unwrap();
    assert_eq!(bridge.stop(2000), FAULT);
    assert_eq!(fixture.error_drops.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.start(vec![key]), 0);
    assert_eq!(old.stop_and_wait(Instant::now()), NOT_RUNNING);
    assert_eq!(bridge.status(), RUNNING);
    assert_eq!(bridge.stop(2000), 0);
}

#[test]
fn factory_errors_and_unwind_recover_after_runtime_release() {
    let (key, _) = fixture();
    let bridge = bridge(Duration::from_secs(2));
    for (mode, expected) in [
        ("usage", USAGE),
        ("config", CONFIG),
        ("factory-panic", PANICKED),
    ] {
        assert_eq!(bridge.start(vec![key.clone(), mode.into()]), expected);
        until(|| bridge.status() == FAILED);
        // Failed is not itself a release guarantee; stop's NotRunning proves terminal release here.
        until(|| bridge.stop(0) == NOT_RUNNING);
    }
    assert_eq!(bridge.start(vec![key]), 0);
    assert_eq!(bridge.stop(2000), 0);
}

#[test]
fn blocking_work_prevents_reuse_until_its_real_completion() {
    let (key, fixture) = fixture();
    let bridge = bridge(Duration::from_secs(2));
    assert_eq!(bridge.start(vec![key.clone(), "blocking".into()]), 0);
    until(|| fixture.blocking_entered.load(Ordering::SeqCst));
    assert_eq!(bridge.stop(1), STOP_TIMED_OUT);
    assert_eq!(bridge.start(vec![key.clone()]), BUSY);
    *fixture.blocking_open.lock().unwrap() = true;
    fixture.blocking_changed.notify_all();
    until(|| bridge.status() == IDLE);
    assert_eq!(bridge.stop(0), NOT_RUNNING);
    assert_eq!(fixture.drops.load(Ordering::SeqCst), 1);
    assert_eq!(bridge.start(vec![key]), 0);
    assert_eq!(fixture.builds.load(Ordering::SeqCst), 2);
    assert_eq!(bridge.stop(2000), 0);
    assert_eq!(fixture.drops.load(Ordering::SeqCst), 2);
}

#[test]
fn runtime_destruction_after_core_drain_still_prevents_generation_reuse() {
    let (key, fixture) = fixture();
    let release = Release(fixture.clone());
    let bridge = bridge(Duration::from_secs(2));
    assert_eq!(
        bridge.start(vec![key.clone(), "runtime-blocking".into()]),
        0
    );
    until(|| fixture.blocking_entered.load(Ordering::SeqCst));
    let (observer, owner_runtime) = fixture.core_observer.lock().unwrap().take().unwrap();
    let stopped = bridge.stop(1);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let report = runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(2), observer.wait())
            .await
            .expect("core did not drain independently of the raw blocking task")
            .unwrap()
    });
    assert!(report.is_success());
    assert_eq!(fixture.drops.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.assembly_drops.load(Ordering::SeqCst), 1);
    assert!(!*fixture.blocking_open.lock().unwrap());
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                // Cancellation of a new task proves scheduler shutdown has begun.
                if let Err(error) = owner_runtime.spawn(async {}).await {
                    assert!(error.is_cancelled());
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("owner never reached runtime destruction after core drain");
    });
    assert_eq!(
        stopped, STOP_TIMED_OUT,
        "stop observation completed before runtime destruction returned"
    );
    let replacement = bridge.start(vec![key.clone()]);
    if replacement != BUSY {
        let _ = bridge.stop(2000);
    }
    assert_eq!(
        replacement, BUSY,
        "replacement start was admitted before runtime destruction returned"
    );
    assert_eq!(fixture.builds.load(Ordering::SeqCst), 1);
    drop(release);
    until(|| bridge.stop(0) == NOT_RUNNING);
    assert_eq!(bridge.start(vec![key]), 0);
    assert_eq!(bridge.stop(2000), 0);
}

#[test]
fn invalid_start_budget_does_not_build_or_pollute_metadata() {
    let (key, fixture) = fixture();
    let bridge = bridge(Duration::ZERO);
    assert_eq!(bridge.start(vec![key]), USAGE);
    assert_eq!(bridge.status(), IDLE);
    assert_eq!(bridge.last_error(), "");
    assert_eq!(fixture.builds.load(Ordering::SeqCst), 0);
}

#[test]
fn owner_rechecks_ready_deadline_without_a_waiting_java_thread() {
    let generation = Generation::new(Instant::now() - Duration::from_millis(1));
    generation.available().unwrap();
    assert_eq!(generation.wait_start(), STARTUP_FAILED);
    assert!(generation.stop.is_cancelled());
    generation.finish();
    assert_eq!(
        generation.state.lock().unwrap().terminal,
        Some(STARTUP_FAILED)
    );
}

#[test]
fn error_summary_truncates_at_utf8_boundary() {
    let message = "🦀".repeat(1100);
    let bounded = bounded_message(&message);
    assert_eq!(bounded.len(), 4096);
    assert!(message.starts_with(&bounded));
}

struct AssemblyCapture(Arc<Fixture>);

impl Drop for AssemblyCapture {
    fn drop(&mut self) {
        self.0.assembly_drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn abandoned_factory_result_releases_captures_before_reuse_without_async_cleanup() {
    let (key, fixture) = fixture();
    let bridge = bridge(Duration::from_secs(2));
    let starting = bridge.clone();
    let first_key = key.clone();
    let start = thread::spawn(move || starting.start(vec![first_key, "factory-block".into()]));
    until(|| fixture.factory_entered.load(Ordering::SeqCst));
    let old = bridge.slot.lock().unwrap().clone().unwrap();
    assert_eq!(bridge.stop(0), STOP_TIMED_OUT);
    assert_eq!(start.join().unwrap(), CANCELLED);
    assert_eq!(bridge.start(vec![key.clone()]), BUSY);
    *fixture.factory_open.lock().unwrap() = true;
    fixture.factory_changed.notify_all();
    until(|| old.state.lock().unwrap().reusable);
    assert_eq!(fixture.assembly_drops.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.drops.load(Ordering::SeqCst), 0);
    assert!(!fixture.cleanup_started.load(Ordering::SeqCst));
    assert_eq!(bridge.start(vec![key]), 0);
    assert_eq!(bridge.stop(2000), 0);
    assert_eq!(fixture.assembly_drops.load(Ordering::SeqCst), 2);
}

#[test]
fn quarantine_never_opens_the_generation_slot() {
    let bridge = bridge(Duration::from_secs(2));
    let generation = bridge.reserve().unwrap();
    generation.quarantine(FAULT);
    generation.finish();
    assert_eq!(generation.wait_start(), FAULT);
    assert_eq!(bridge.start(Vec::new()), BUSY);
    assert_eq!(bridge.stop(0), FAULT);
    assert!(!generation.state.lock().unwrap().reusable);
}

#[test]
fn poisoned_metadata_cannot_allow_a_replacement_generation() {
    let bridge = bridge(Duration::from_secs(2));
    let generation = bridge.reserve().unwrap();
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let _state = generation.state.lock().unwrap();
        panic!("poison metadata");
    }));
    assert_eq!(bridge.start(Vec::new()), FAULT);
    assert_eq!(bridge.status(), FAILED);
    assert_eq!(bridge.stop(0), FAULT);
}

#[test]
fn startup_failure_is_not_overwritten_by_late_readiness_or_clean_drain() {
    let generation = Generation::new(Instant::now() - Duration::from_millis(1));
    generation.expire_start();
    generation.available().unwrap();
    generation.finish();
    assert_eq!(generation.wait_start(), STARTUP_FAILED);
    assert_eq!(
        generation.state.lock().unwrap().terminal,
        Some(STARTUP_FAILED)
    );
}

fn failure_and_quick_drain(_args: Vec<String>) -> Result<App, BuildError> {
    let mut app = App::new();
    app.service_fn("device", |_ctx| async {
        Err::<(), BoxError>("device unavailable".into())
    });
    Ok(app)
}

// The entry that never starts takes a moment to drop, which widens the time
// between the stop and the driver's next status.
fn failure_and_slow_drain(_args: Vec<String>) -> Result<App, BuildError> {
    struct SlowDrop;
    impl Drop for SlowDrop {
        fn drop(&mut self) {
            thread::sleep(Duration::from_millis(300));
        }
    }
    let mut app = App::new();
    app.service_fn("device", |_ctx| async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        Err::<(), BoxError>("device unavailable".into())
    });
    let capture = SlowDrop;
    app.service_fn(Spec::new("dependent").after("device"), move |ctx| {
        let _capture = capture;
        async move {
            ctx.ready();
            ctx.stopping().await;
            Ok(())
        }
    });
    Ok(app)
}

#[test]
fn a_required_failure_before_availability_is_named_as_such() {
    let quick = std::iter::repeat_n(failure_and_quick_drain as Factory, 50);
    for factory in quick.chain([failure_and_slow_drain as Factory]) {
        let bridge = Arc::new(Bridge {
            slot: Mutex::new(None),
            factory,
            timeout: Duration::from_secs(5),
            version: "test 1".into(),
        });
        assert_eq!(bridge.start(Vec::new()), STARTUP_FAILED);
        until(|| bridge.status() == FAILED);
        assert_eq!(
            bridge.last_error(),
            "required service failed before availability"
        );
    }
}

#[test]
fn negative_stop_timeout_returns_usage_and_clean_finish_clears_timeout_error() {
    let (key, fixture) = fixture();
    let bridge = bridge(Duration::from_secs(2));
    assert_eq!(bridge.start(vec![key, "slow-cleanup".into()]), 0);
    assert_eq!(bridge.stop(-1), USAGE);
    assert_eq!(bridge.status(), RUNNING);

    assert_eq!(bridge.stop(1), STOP_TIMED_OUT);
    assert!(bridge.last_error().contains("timed out"));
    fixture.cleanup_gate.add_permits(1);
    until(|| bridge.status() == IDLE);
    assert_eq!(bridge.last_error(), "");
}

//! Assembly, readiness, dependency-ordered stop, cleanup and the final report.

use miju_services::{
    App, AppHandle, AssemblyError, BoxError, Context, NotReady, Report, Resource, ResourceError,
    Result, RunError, Service, Spec, StartError, critical,
    report::{CleanupReport, CleanupTimedOut, Failure, Health, Outcome, Phase, ServicePhase},
    scope::Kind,
};
use std::{
    future::Future,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        mpsc,
    },
    time::Duration,
};
use tokio::{
    sync::{Notify, oneshot},
    time::{Instant, timeout},
};

async fn bounded<F: Future>(future: F) -> F::Output {
    timeout(Duration::from_secs(5), future)
        .await
        .expect("the lifecycle stalled")
}

/// A resident service with nothing to do.
async fn idle(ctx: Context) -> Result {
    ctx.ready();
    ctx.stopping().await;
    Ok(())
}

/// Why the action was dropped, if it did not finish within its limit.
fn timed_out(action: &CleanupReport) -> Option<&CleanupTimedOut> {
    action.error.as_ref()?.downcast_ref()
}

/// For a paused clock: a cleanup that hangs fails the test at once.
async fn shut_down(app: &AppHandle) -> Arc<Report> {
    timeout(Duration::from_secs(86_400), app.shutdown())
        .await
        .expect("a hanging cleanup kept the application from ending")
        .unwrap()
}

type Log = Arc<Mutex<Vec<&'static str>>>;

fn note(log: &Log, event: &'static str) {
    log.lock().unwrap().push(event);
}

struct Tracked(Arc<AtomicUsize>);

impl Drop for Tracked {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
    }
}

#[tokio::test]
async fn readiness_follows_real_initialization_and_declared_health() {
    let (send, receive) = oneshot::channel();
    let initialize = Arc::new(Notify::new());
    let mut app = App::new();
    {
        let initialize = initialize.clone();
        app.service_fn("device", move |ctx| async move {
            let _ = send.send(ctx.clone());
            initialize.notified().await;
            ctx.ready();
            ctx.stopping().await;
            Ok(())
        });
    }
    let app = app.start().unwrap();
    let ctx = bounded(receive).await.unwrap();
    assert!(!app.status().ready);
    assert_eq!(app.status().phase, Phase::Starting);
    assert_eq!(
        app.snapshot().service("device").unwrap().phase,
        ServicePhase::Starting
    );

    initialize.notify_one();
    bounded(app.ready()).await.unwrap();
    assert_eq!(
        (app.status().phase, app.status().health),
        (Phase::Running, Health::Healthy)
    );

    ctx.set_health(Health::Degraded);
    while app.status().ready {
        bounded(app.changed()).await;
    }
    assert_eq!(app.status().health, Health::Degraded);
    assert_eq!(
        app.status().phase,
        Phase::Running,
        "health does not stop anything"
    );

    ctx.set_health(Health::Healthy);
    bounded(app.ready()).await.unwrap();
    assert!(bounded(app.shutdown()).await.unwrap().is_success());
    // Late notifications are ignored.
    ctx.ready();
    ctx.set_health(Health::Unhealthy);
    assert_eq!(app.status().phase, Phase::Terminated);
}

#[tokio::test]
async fn an_explicit_health_declaration_survives_ready() {
    let mut app = App::new();
    app.service_fn("device", |ctx| async move {
        ctx.set_health(Health::Unknown);
        ctx.ready();
        ctx.stopping().await;
        Ok(())
    });
    let app = app.start().unwrap();
    while app.status().phase != Phase::Running {
        bounded(app.changed()).await;
    }
    assert!(
        !app.status().ready,
        "initialized, but its declared health is not Healthy"
    );
    assert_eq!(app.status().health, Health::Unknown);
    assert!(bounded(app.shutdown()).await.unwrap().is_success());
}

#[tokio::test]
async fn wait_for_starts_with_the_current_status_and_sees_later_ones() {
    let (send, receive) = oneshot::channel();
    let mut app = App::new();
    app.service_fn("device", |ctx| async move {
        let _ = send.send(ctx.clone());
        idle(ctx).await
    });
    let app = app.start().unwrap();
    let ctx = bounded(receive).await.unwrap();
    let ready = bounded(app.wait_for(|status| status.ready)).await;
    assert_eq!(ready, Some(app.status()));
    assert_eq!(bounded(app.wait_for(|_| true)).await, ready);

    let degraded = app.wait_for(|status| status.health == Health::Degraded);
    tokio::pin!(degraded);
    assert!(
        timeout(Duration::from_millis(50), &mut degraded)
            .await
            .is_err()
    );
    ctx.set_health(Health::Degraded);
    let status = bounded(degraded).await.unwrap();
    assert_eq!((status.phase, status.ready), (Phase::Running, false));
    assert!(bounded(app.shutdown()).await.unwrap().is_success());
}

#[tokio::test]
async fn wait_for_reports_an_end_that_came_before_the_wait() {
    let mut app = App::new();
    app.service_fn("device", idle);
    let app = app.start().unwrap();
    bounded(app.ready()).await.unwrap();
    let seen = app.status();
    let waiting = tokio::spawn({
        let observer = app.observer();
        async move {
            observer
                .wait_for(|status| status.health == Health::Degraded)
                .await
        }
    });
    bounded(app.shutdown()).await.unwrap();

    let last = bounded(app.wait_for(|now| *now != seen)).await.unwrap();
    assert_eq!(last.phase, Phase::Terminated);
    assert_eq!(bounded(app.wait_for(|now| *now != last)).await, None);
    assert_eq!(bounded(waiting).await.unwrap(), None);
}

#[test]
fn wait_for_ends_when_the_driver_is_lost() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
    };
    let hosting = runtime();
    let app = hosting.block_on(async {
        let mut app = App::new();
        app.service_fn("device", idle);
        let app = app.start().unwrap();
        bounded(app.ready()).await.unwrap();
        app
    });
    let mut seen = app.status();
    drop(hosting);
    runtime().block_on(async {
        while let Some(now) = bounded(app.wait_for(|now| *now != seen)).await {
            seen = now;
        }
    });
    assert_eq!(seen.phase, Phase::Lost);
}

#[tokio::test]
async fn stop_withdraws_readiness_at_once_and_is_only_a_request() {
    let mut app = App::new();
    app.service("idle", idle);
    let app = app.start().unwrap();
    bounded(app.ready()).await.unwrap();
    app.stop();
    // No await in between: the driver has not run yet.
    assert!(!app.status().ready);
    assert_eq!(app.status().phase, Phase::Stopping);
    assert!(matches!(app.ready().await, Err(NotReady::Stopped(_))));
    app.stop();
    let report = bounded(app.wait()).await.unwrap();
    assert!(report.is_success());
    assert_eq!(app.status().phase, Phase::Terminated);
    // A later wait resolves the same way.
    assert!(Arc::ptr_eq(&report, &bounded(app.wait()).await.unwrap()));
}

#[tokio::test]
async fn a_required_failure_or_natural_completion_ends_the_application_without_a_signal() {
    let mut failing = App::new();
    failing
        .service("idle", idle)
        .service_fn("device", |_ctx| async {
            Err(io::Error::new(io::ErrorKind::ConnectionRefused, "device unavailable").into())
        });
    let Err(RunError::Failed { report }) = bounded(failing.run()).await else {
        panic!("a required failure must end the run with the report");
    };
    let failures = report.failures();
    assert!(matches!(&failures[..], [(service, Failure::Error(error))]
        if &**service == "device" && error.to_string() == "device unavailable"));
    assert!(matches!(
        report.service("idle").unwrap().outcome,
        Some(Outcome::Succeeded)
    ));

    let mut finite = App::new();
    finite
        .service_fn(Spec::new("first").finite(), |_ctx| async { Ok(()) })
        .service_fn(Spec::new("second").finite().after("first"), |_ctx| async {
            Ok(())
        });
    let report = bounded(finite.run()).await.unwrap();
    assert!(report.is_success());
    assert!(
        report
            .services
            .iter()
            .all(|service| service.initialized && service.phase == ServicePhase::Done)
    );
}

/// The stop pass is held in user code: the cause is there with the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_required_failure_before_readiness_is_the_reason_ready_reports() {
    struct HeldDrop(mpsc::Receiver<()>);
    impl Drop for HeldDrop {
        fn drop(&mut self) {
            let _ = self.0.recv_timeout(Duration::from_secs(5));
        }
    }
    let (release, held) = mpsc::channel();
    let capture = HeldDrop(held);
    let mut app = App::new();
    app.service_fn("device", |_ctx| async {
        Err::<(), BoxError>("device unavailable".into())
    });
    app.service_fn(Spec::new("dependent").after("device"), move |ctx| {
        let _capture = capture;
        idle(ctx)
    });
    let app = app.start().unwrap();
    let outcome = bounded(app.ready()).await;
    let Err(NotReady::Failed(snapshot)) = outcome else {
        panic!("the required failure came first: {outcome:?}");
    };
    assert_eq!(snapshot.service("device").unwrap().failures.len(), 1);
    assert_eq!(
        (app.status().phase, app.status().health),
        (Phase::Stopping, Health::Unhealthy)
    );
    release.send(()).unwrap();
    assert!(!bounded(app.wait()).await.unwrap().is_success());
    assert!(matches!(app.ready().await, Err(NotReady::Failed(_))));
}

#[tokio::test]
async fn a_failure_while_stopping_does_not_replace_the_stop_request_as_the_reason() {
    let (send, receive) = oneshot::channel();
    let mut app = App::new();
    app.service_fn("device", move |ctx| async move {
        let _ = send.send(());
        ctx.stopping().await;
        Err::<(), BoxError>("close failed".into())
    });
    let app = app.start().unwrap();
    bounded(receive).await.unwrap();
    app.stop();
    assert!(matches!(app.ready().await, Err(NotReady::Stopped(_))));
    assert!(!bounded(app.wait()).await.unwrap().is_success());
    assert_eq!(app.status().health, Health::Unhealthy);
    assert!(matches!(app.ready().await, Err(NotReady::Stopped(_))));
}

#[tokio::test(start_paused = true)]
async fn a_finite_step_may_outlast_the_startup_timeout() {
    let started = Arc::new(AtomicBool::new(false));
    let mut app = App::new();
    app.startup_timeout(Duration::from_secs(1));
    app.service_fn(Spec::new("migrate").finite(), |_ctx| async {
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok(())
    });
    {
        let started = started.clone();
        app.service_fn(Spec::new("api").after("migrate"), move |ctx| async move {
            started.store(true, SeqCst);
            idle(ctx).await
        });
    }
    let app = app.start().unwrap();
    bounded_virtual(app.ready()).await.unwrap();
    assert!(started.load(SeqCst));
    assert!(app.shutdown().await.unwrap().is_success());
}

/// Like `bounded`, for tests on a paused clock where minutes pass instantly.
async fn bounded_virtual<F: Future>(future: F) -> F::Output {
    timeout(Duration::from_secs(3600), future)
        .await
        .expect("the lifecycle stalled")
}

#[tokio::test(start_paused = true)]
async fn a_resident_that_never_reports_ready_times_out_and_its_dependents_never_start() {
    let invoked = Arc::new(AtomicBool::new(false));
    let drops = Arc::new(AtomicUsize::new(0));
    let mut app = App::new();
    app.startup_timeout(Duration::from_secs(2));
    app.service_fn("slow", |ctx| async move {
        ctx.stopping().await;
        Ok(())
    });
    {
        let (invoked, capture) = (invoked.clone(), Tracked(drops.clone()));
        app.service_fn(
            Spec::new("dependent").after("slow"),
            move |ctx| async move {
                let _capture = capture;
                invoked.store(true, SeqCst);
                idle(ctx).await
            },
        );
    }
    let app = app.start().unwrap();
    assert!(matches!(
        bounded_virtual(app.ready()).await,
        Err(NotReady::Failed(_))
    ));
    let report = app.wait().await.unwrap();
    assert!(!report.is_success());
    assert!(matches!(
        report.service("slow").unwrap().failures[..],
        [Failure::StartupTimeout]
    ));
    let dependent = report.service("dependent").unwrap();
    assert!(matches!(dependent.outcome, Some(Outcome::NotStarted)));
    assert!(!invoked.load(SeqCst));
    assert_eq!(
        drops.load(SeqCst),
        1,
        "a never-started entry must release its captures"
    );
}

#[tokio::test]
async fn a_failed_stop_source_still_yields_the_report() {
    let mut app = App::new();
    app.service("idle", idle);
    let result =
        bounded(app.run_until(async { Err(io::Error::other("signal handler failed")) })).await;
    let Err(error @ RunError::StopSource { .. }) = result else {
        panic!("the stop source's error must be kept");
    };
    assert!(error.report().unwrap().is_success());
    assert_eq!(
        error.to_string(),
        "the stop source failed: signal handler failed"
    );
}

#[tokio::test]
async fn early_exit_and_panic_fail_a_resident_while_an_optional_failure_stays_local() {
    let mut early = App::new();
    early.service_fn("returns", |ctx| async move {
        ctx.ready();
        Ok(())
    });
    let Err(RunError::Failed { report }) = bounded(early.run()).await else {
        panic!("a resident that returns early has failed");
    };
    assert!(matches!(
        report.service("returns").unwrap().failures[..],
        [Failure::ExitedEarly]
    ));

    let mut panics = App::new();
    panics.service_fn("panics", |_ctx| async {
        if std::hint::black_box(true) {
            panic!("root panic");
        }
        Ok(())
    });
    let Err(RunError::Failed { report }) = bounded(panics.run()).await else {
        panic!("a panicking root has failed");
    };
    assert!(
        matches!(&report.service("panics").unwrap().failures[..], [Failure::Panic(message)] if &**message == "root panic")
    );

    let mut mixed = App::new();
    mixed
        .service("core", idle)
        .service_fn(Spec::new("metrics").optional(), |_ctx| async {
            Err("exporter unreachable".into())
        });
    let app = mixed.start().unwrap();
    bounded(app.ready()).await.unwrap();
    while app.status().health != Health::Degraded {
        bounded(app.changed()).await;
    }
    assert!(
        app.status().ready,
        "an optional failure does not withdraw readiness"
    );
    assert_eq!(
        app.snapshot().service("metrics").unwrap().phase,
        ServicePhase::Done
    );
    let report = bounded(app.shutdown()).await.unwrap();
    assert!(
        report.is_success(),
        "an optional failure does not fail the application"
    );
    assert_eq!(report.failures().len(), 1);
}

#[tokio::test]
async fn work_errors_block_a_finite_provider_only_when_the_work_is_critical() {
    let consumer_ran = Arc::new(AtomicBool::new(false));
    let mut tolerant = App::new();
    tolerant.service_fn(Spec::new("prepare").finite(), |ctx| async move {
        ctx.spawn("best-effort", async {
            Err::<(), _>(io::Error::other("cache miss"))
        })?;
        Ok(())
    });
    {
        let consumer_ran = consumer_ran.clone();
        tolerant.service_fn(
            Spec::new("consumer").finite().after("prepare"),
            move |_ctx| async move {
                consumer_ran.store(true, SeqCst);
                Ok(())
            },
        );
    }
    let report = bounded(tolerant.run()).await.unwrap();
    assert!(consumer_ran.load(SeqCst));
    assert_eq!(report.service("prepare").unwrap().work.failed, 1);

    let consumer_ran = Arc::new(AtomicBool::new(false));
    let mut strict = App::new();
    strict.service_fn(Spec::new("prepare").finite(), |ctx| async move {
        ctx.spawn(critical("schema"), async {
            Err::<(), _>(io::Error::other("migration failed"))
        })?;
        Ok(())
    });
    {
        let consumer_ran = consumer_ran.clone();
        strict.service_fn(
            Spec::new("consumer").after("prepare"),
            move |ctx| async move {
                consumer_ran.store(true, SeqCst);
                idle(ctx).await
            },
        );
    }
    let Err(RunError::Failed { report }) = bounded(strict.run()).await else {
        panic!("critical work failed; the run cannot succeed");
    };
    assert!(
        !consumer_ran.load(SeqCst),
        "a provider with a critical fault unlocked its consumer"
    );
    let prepare = report.service("prepare").unwrap();
    assert!(!prepare.initialized);
    assert!(
        matches!(prepare.outcome, Some(Outcome::Succeeded)),
        "the root itself returned Ok"
    );
    assert!(matches!(prepare.failures[..], [Failure::Work(_)]));
}

#[tokio::test]
async fn a_provider_stops_after_its_consumer_and_the_consumers_work_then_cleanup_runs() {
    let log = Log::default();
    let release_child = Arc::new(Notify::new());
    let mut app = App::new();
    {
        let log = log.clone();
        app.service_fn("provider", move |ctx| async move {
            let closing = log.clone();
            ctx.defer("provider-resource", async move {
                note(&closing, "cleanup provider");
                Ok::<_, BoxError>(())
            })?;
            ctx.ready();
            ctx.stopping().await;
            note(&log, "provider asked to stop");
            Ok(())
        });
    }
    {
        let (log, release_child) = (log.clone(), release_child.clone());
        app.service_fn(
            Spec::new("consumer").after("provider"),
            move |ctx| async move {
                let (closing, child_log) = (log.clone(), log.clone());
                ctx.defer("consumer-resource", async move {
                    note(&closing, "cleanup consumer");
                    Ok::<_, BoxError>(())
                })?;
                ctx.spawn("child", async move {
                    release_child.notified().await;
                    note(&child_log, "consumer child released");
                    Ok::<_, BoxError>(())
                })?;
                ctx.ready();
                ctx.stopping().await;
                note(&log, "consumer root returned");
                Ok(())
            },
        );
    }
    let app = app.start().unwrap();
    bounded(app.ready()).await.unwrap();
    app.stop();
    while app.snapshot().service("consumer").unwrap().phase != ServicePhase::Draining {
        tokio::task::yield_now().await;
    }
    for _ in 0..20 {
        tokio::task::yield_now().await;
    }
    let snapshot = app.snapshot();
    assert_eq!(
        snapshot.service("provider").unwrap().phase,
        ServicePhase::Running,
        "the provider was stopped under its consumer"
    );
    assert_eq!(snapshot.pending_cleanup.len(), 2);
    assert_eq!(*log.lock().unwrap(), ["consumer root returned"]);

    release_child.notify_one();
    let report = bounded(app.wait()).await.unwrap();
    assert!(report.is_success());
    assert_eq!(
        *log.lock().unwrap(),
        [
            "consumer root returned",
            "consumer child released",
            "provider asked to stop",
            "cleanup consumer",
            "cleanup provider",
        ]
    );
    let order: Vec<_> = report
        .cleanup
        .iter()
        .map(|action| action.name.name().to_owned())
        .collect();
    assert_eq!(order, ["consumer-resource", "provider-resource"]);
}

#[tokio::test]
async fn cleanup_runs_consumers_before_providers_even_when_registered_late() {
    let consumer_ready = Arc::new(Notify::new());
    let mut app = App::new();
    {
        let consumer_ready = consumer_ready.clone();
        app.service_fn("provider", move |ctx| async move {
            ctx.defer("provider-early", async { Ok::<_, BoxError>(()) })?;
            ctx.ready();
            // Registered after the consumer registered its own.
            consumer_ready.notified().await;
            ctx.defer("provider-late", async { Ok::<_, BoxError>(()) })?;
            ctx.stopping().await;
            Ok(())
        });
    }
    app.service_fn(
        Spec::new("consumer").after("provider"),
        move |ctx| async move {
            ctx.defer("consumer", async { Ok::<_, BoxError>(()) })?;
            consumer_ready.notify_one();
            idle(ctx).await
        },
    );
    let app = app.start().unwrap();
    bounded(app.ready()).await.unwrap();
    while app.snapshot().pending_cleanup.len() != 3 {
        tokio::task::yield_now().await;
    }
    let report = bounded(app.shutdown()).await.unwrap();
    let order: Vec<_> = report
        .cleanup
        .iter()
        .map(|action| action.name.name().to_owned())
        .collect();
    assert_eq!(order, ["consumer", "provider-late", "provider-early"]);
}

#[tokio::test(start_paused = true)]
async fn without_a_limit_a_hanging_cleanup_keeps_the_wait_pending_and_is_named() {
    let finish = Arc::new(Notify::new());
    let mut app = App::new();
    app.cleanup_grace(Duration::MAX);
    {
        let finish = finish.clone();
        app.service_fn("store", move |ctx| async move {
            ctx.defer("first", async { Ok::<_, BoxError>(()) })?;
            ctx.defer("flush", async move {
                finish.notified().await;
                Ok::<_, BoxError>(())
            })?;
            idle(ctx).await
        });
    }
    let app = app.start().unwrap();
    bounded(app.ready()).await.unwrap();
    app.stop();
    assert!(
        timeout(Duration::from_secs(600), app.wait()).await.is_err(),
        "a hanging cleanup is not completion"
    );
    assert_eq!(app.status().phase, Phase::Cleaning);
    let snapshot = app.snapshot();
    assert_eq!(snapshot.current_cleanup.as_ref().unwrap().1.name(), "flush");
    assert_eq!(snapshot.pending_cleanup.len(), 1);
    let outstanding = snapshot.outstanding();
    assert!(outstanding.iter().all(|item| item.kind == Kind::Cleanup));
    assert_eq!(snapshot.outstanding_total(), 2);

    finish.notify_one();
    let report = app.wait().await.unwrap();
    assert!(report.is_success());
    assert_eq!(report.cleanup.len(), 2);
}

// The clock is paused: the limits below are the real ones.
#[tokio::test(start_paused = true)]
async fn a_cleanup_that_hangs_is_dropped_after_30_seconds_and_the_rest_still_runs() {
    let closed = Arc::new(AtomicBool::new(false));
    let mut app = App::new();
    let store = {
        let closed = closed.clone();
        app.resource("store", move |ctx| async move {
            ctx.defer("close", async move {
                closed.store(true, SeqCst);
                Ok::<_, BoxError>(())
            })?;
            Ok(())
        })
    };
    app.service_fn(Spec::new("writer").after(&store), |ctx| async move {
        ctx.defer("flush", std::future::pending::<Result>())?;
        idle(ctx).await
    });
    let app = app.start().unwrap();
    app.ready().await.unwrap();
    let asked = Instant::now();
    let report = shut_down(&app).await;
    assert_eq!(asked.elapsed().as_secs(), 30);
    assert!(closed.load(SeqCst), "the provider was never closed");
    assert!(!report.is_success());
    let [flush, close] = &report.cleanup[..] else {
        panic!("two actions, the consumer's first");
    };
    assert_eq!(
        timed_out(flush).expect("the reason is a typed error").after,
        Duration::from_secs(30)
    );
    assert_eq!(flush.panic, None);
    assert!(close.is_success());
}

#[tokio::test(start_paused = true)]
async fn each_cleanup_has_the_whole_limit_from_its_own_start() {
    let mut app = App::new();
    app.service_fn("store", |ctx| async move {
        for name in ["first", "second", "third"] {
            ctx.defer(name, async {
                tokio::time::sleep(Duration::from_secs(20)).await;
                Ok::<_, BoxError>(())
            })?;
        }
        idle(ctx).await
    });
    let app = app.start().unwrap();
    app.ready().await.unwrap();
    let asked = Instant::now();
    let report = shut_down(&app).await;
    assert!(report.is_success(), "{report}");
    assert_eq!(asked.elapsed().as_secs(), 60);
}

#[tokio::test(start_paused = true)]
async fn defer_within_sets_the_limit_of_one_action_only() {
    async fn takes(seconds: u64) -> Result {
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        Ok(())
    }
    let mut app = App::new();
    app.cleanup_grace(Duration::from_secs(10));
    app.service_fn("store", |ctx| async move {
        // Run in reverse order. Each comment says when the action ends.
        ctx.defer("default", takes(60))?; // cut after 10 s
        ctx.defer_within("longer", Duration::from_secs(120), takes(60))?; // 60 s
        ctx.defer_within("shorter", Duration::from_secs(5), takes(8))?; // cut after 5 s
        ctx.defer_within("unlimited", Duration::MAX, takes(7200))?; // 7200 s
        ctx.defer_within("zero", Duration::ZERO, takes(1))?; // cut at once
        ctx.defer_within("ready", Duration::ZERO, async { Ok::<_, BoxError>(()) })?; // 0 s
        idle(ctx).await
    });
    let app = app.start().unwrap();
    app.ready().await.unwrap();
    let asked = Instant::now();
    let report = shut_down(&app).await;
    let ended: Vec<_> = report
        .cleanup
        .iter()
        .map(|action| (action.name.name(), timed_out(action).map(|cut| cut.after)))
        .collect();
    assert_eq!(
        ended,
        [
            ("ready", None),
            ("zero", Some(Duration::ZERO)),
            ("unlimited", None),
            ("shorter", Some(Duration::from_secs(5))),
            ("longer", None),
            ("default", Some(Duration::from_secs(10))),
        ]
    );
    assert_eq!(asked.elapsed().as_secs(), 7200 + 5 + 60 + 10);
}

#[tokio::test(start_paused = true)]
async fn a_dropped_cleanup_releases_what_it_held_before_the_next_one() {
    struct PanicsOnDrop;
    impl Drop for PanicsOnDrop {
        fn drop(&mut self) {
            panic!("release panic");
        }
    }
    let mut app = App::new();
    app.service_fn("store", |ctx| async move {
        let connection = Arc::new(tokio::sync::Mutex::new(()));
        let shared = connection.clone();
        ctx.defer("next", async move {
            // Would hang, and be cut off too, if the lock were still held.
            let _guard = shared.lock().await;
            Ok::<_, BoxError>(())
        })?;
        ctx.defer("hangs", async move {
            let _panics = PanicsOnDrop;
            let _guard = connection.lock().await;
            std::future::pending::<Result>().await
        })?;
        idle(ctx).await
    });
    let app = app.start().unwrap();
    app.ready().await.unwrap();
    let report = shut_down(&app).await;
    let [hangs, next] = &report.cleanup[..] else {
        panic!("two actions, last registered first");
    };
    assert!(timed_out(hangs).is_some(), "the panic replaced the reason");
    assert_eq!(hangs.panic.as_deref(), Some("release panic"));
    assert!(next.is_success(), "{next:?}");
    // The one line that most programs print on exit gives the reason.
    let shown = report.to_string();
    assert!(
        shown.ends_with(
            "cleanup `hangs` failed: cleanup did not finish within 30s and was dropped: \
             panicked: release panic"
        ),
        "{shown}"
    );
}

#[tokio::test(start_paused = true)]
async fn tasks_that_a_dropped_cleanup_owned_are_gone_before_the_next_one() {
    let mut app = App::new();
    app.service_fn("store", |ctx| async move {
        let store = Arc::new(());
        let flushing = store.clone();
        ctx.defer("close", async move {
            Arc::try_unwrap(store).map_err(|_| "the store is still in use")
        })?;
        ctx.defer("flush", async move {
            let mut partitions = tokio::task::JoinSet::new();
            for _ in 0..4 {
                let store = flushing.clone();
                partitions.spawn(async move {
                    let _store = store;
                    std::future::pending::<()>().await;
                });
            }
            while partitions.join_next().await.is_some() {}
            Ok::<_, BoxError>(())
        })?;
        idle(ctx).await
    });
    let app = app.start().unwrap();
    app.ready().await.unwrap();
    let report = shut_down(&app).await;
    let [flush, close] = &report.cleanup[..] else {
        panic!("two actions, last registered first");
    };
    assert!(timed_out(flush).is_some());
    assert!(close.is_success(), "{close:?}");
}

#[tokio::test]
async fn a_failing_or_panicking_cleanup_does_not_skip_the_rest() {
    let ran = Arc::new(AtomicUsize::new(0));
    let mut app = App::new();
    {
        let ran = ran.clone();
        app.service_fn("store", move |ctx| async move {
            let (first, second, third) = (ran.clone(), ran.clone(), ran.clone());
            ctx.defer("ok", async move {
                first.fetch_add(1, SeqCst);
                Ok::<_, BoxError>(())
            })?;
            ctx.defer("fails", async move {
                second.fetch_add(1, SeqCst);
                Err::<(), _>(io::Error::other("disk full"))
            })?;
            ctx.defer("panics", async move {
                third.fetch_add(1, SeqCst);
                if std::hint::black_box(true) {
                    panic!("cleanup panic");
                }
                Ok::<_, BoxError>(())
            })?;
            idle(ctx).await
        });
    }
    let app = app.start().unwrap();
    bounded(app.ready()).await.unwrap();
    let report = bounded(app.shutdown()).await.unwrap();
    assert_eq!(ran.load(SeqCst), 3);
    assert!(!report.is_success());
    let [panics, fails, ok] = &report.cleanup[..] else {
        panic!("three actions, last registered first");
    };
    assert_eq!(panics.panic.as_deref(), Some("cleanup panic"));
    assert_eq!(fails.error.as_ref().unwrap().to_string(), "disk full");
    assert!(ok.is_success());
    assert!(
        report.service("store").unwrap().failures.is_empty(),
        "a cleanup failure is not a service failure"
    );
}

#[tokio::test]
async fn defer_is_accepted_after_ready_and_from_work_and_handed_back_after_drain() {
    let (send, receive) = oneshot::channel();
    let mut app = App::new();
    app.service_fn("store", move |ctx| async move {
        let _ = send.send(ctx.clone());
        ctx.ready();
        ctx.defer("after-ready", async { Ok::<_, BoxError>(()) })?;
        let worker = ctx.clone();
        ctx.spawn("acquires", async move {
            worker.defer("from-work", async { Ok::<_, BoxError>(()) })?;
            Ok::<_, BoxError>(())
        })?
        .await?;
        ctx.stopping().await;
        Ok(())
    });
    let app = app.start().unwrap();
    let ctx = bounded(receive).await.unwrap();
    bounded(app.ready()).await.unwrap();
    let report = bounded(app.shutdown()).await.unwrap();
    assert_eq!(report.cleanup.len(), 2);

    // Reachable only from code outside any lease: the service has drained.
    let ran = Arc::new(AtomicBool::new(false));
    let late = {
        let ran = ran.clone();
        async move {
            ran.store(true, SeqCst);
            Ok::<_, BoxError>(())
        }
    };
    let rejected = ctx
        .defer("too-late", late)
        .expect_err("registration is closed");
    assert_eq!(
        rejected.to_string(),
        "cleanup `too-late` was registered after its service had drained"
    );
    rejected
        .into_inner()
        .expect("the action is handed back")
        .await
        .unwrap();
    assert!(ran.load(SeqCst));
}

#[tokio::test]
async fn a_root_that_returns_closes_admission_and_its_work_and_cleanup_still_finish() {
    let (send, receive) = oneshot::channel();
    let release = Arc::new(Notify::new());
    let cleaned = Arc::new(AtomicBool::new(false));
    let mut app = App::new();
    {
        let (release, cleaned) = (release.clone(), cleaned.clone());
        app.service_fn(Spec::new("batch").finite(), move |ctx| async move {
            ctx.defer("batch-output", async move {
                cleaned.store(true, SeqCst);
                Ok::<_, BoxError>(())
            })?;
            ctx.spawn("tail", async move {
                release.notified().await;
                Ok::<_, BoxError>(())
            })?;
            let _ = send.send(ctx.clone());
            Ok(())
        });
    }
    let app = app.start().unwrap();
    let ctx = bounded(receive).await.unwrap();
    while app.snapshot().service("batch").unwrap().phase != ServicePhase::Draining {
        tokio::task::yield_now().await;
    }
    assert!(
        ctx.spawn("late", async { Ok::<_, BoxError>(()) }).is_err(),
        "the root's return closes admission"
    );
    assert!(
        !app.snapshot().service("batch").unwrap().initialized,
        "finite: not initialized until drained"
    );
    assert!(!cleaned.load(SeqCst));

    release.notify_one();
    let report = bounded(app.wait()).await.unwrap();
    assert!(report.is_success());
    assert!(cleaned.load(SeqCst));
    assert!(report.service("batch").unwrap().initialized);
}

#[tokio::test]
async fn dropping_the_last_handle_or_the_run_future_requests_stop_and_draining_continues() {
    let stopped = Arc::new(AtomicUsize::new(0));
    let cleaned = Arc::new(AtomicUsize::new(0));
    let assemble = || {
        let (stopped, cleaned) = (stopped.clone(), cleaned.clone());
        let mut app = App::new();
        app.service_fn("service", move |ctx| async move {
            ctx.defer("resource", async move {
                cleaned.fetch_add(1, SeqCst);
                Ok::<_, BoxError>(())
            })?;
            ctx.ready();
            ctx.stopping().await;
            stopped.fetch_add(1, SeqCst);
            Ok(())
        });
        app
    };

    let app = assemble().start().unwrap();
    bounded(app.ready()).await.unwrap();
    let observer = app.observer();
    let clone = app.clone();
    drop(app);
    assert_eq!(
        observer.status().phase,
        Phase::Running,
        "another control handle is still alive"
    );
    drop(clone);
    assert!(bounded(observer.wait()).await.unwrap().is_success());
    assert_eq!((stopped.load(SeqCst), cleaned.load(SeqCst)), (1, 1));

    // A cancelled `run_until` drops its handle; the application still drains.
    let running = assemble().run_until(std::future::pending::<Result<(), io::Error>>());
    assert!(timeout(Duration::from_millis(50), running).await.is_err());
    bounded(async {
        while cleaned.load(SeqCst) != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(stopped.load(SeqCst), 2);
}

#[test]
fn a_refused_start_returns_the_application() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<StartError>();

    let invoked = Arc::new(AtomicBool::new(false));
    let mut app = App::new();
    {
        let invoked = invoked.clone();
        app.service_fn("service", move |ctx| async move {
            invoked.store(true, SeqCst);
            idle(ctx).await
        });
    }
    let error = app.start().expect_err("there is no runtime");
    assert!(matches!(error, StartError::NoRuntime { .. }));
    let app = error.into_app();

    let untimed = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let error = untimed
        .block_on(async { app.start() })
        .expect_err("there is no time driver");
    assert!(matches!(error, StartError::NoTimeDriver { .. }), "{error}");
    assert!(
        untimed
            .block_on(async { tokio::spawn(async { 1 }).await })
            .is_ok(),
        "the probe harmed the runtime"
    );
    let app = error.into_app();
    assert!(!invoked.load(SeqCst));

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let report = runtime.block_on(async {
        let app = app.start().unwrap();
        app.ready().await.unwrap();
        app.shutdown().await.unwrap()
    });
    assert!(report.is_success());
    assert!(invoked.load(SeqCst));
}

struct Sampler {
    period: Duration,
}

impl Service for Sampler {
    type Error = io::Error;

    async fn run(self, ctx: Context) -> std::result::Result<(), io::Error> {
        ctx.ready();
        ctx.stopping().await;
        Ok(())
    }

    fn check(&self) -> Result {
        if self.period.is_zero() {
            return Err("period must be positive".into());
        }
        Ok(())
    }
}

#[tokio::test]
async fn an_invalid_assembly_is_rejected_before_anything_runs() {
    let invoked = Arc::new(AtomicBool::new(false));
    let entry = || {
        let invoked = invoked.clone();
        move |ctx: Context| async move {
            invoked.store(true, SeqCst);
            idle(ctx).await
        }
    };
    let assembled = |build: &dyn Fn(&mut App)| {
        let mut app = App::new();
        build(&mut app);
        app.validate()
    };

    assert_eq!(App::new().validate(), Err(AssemblyError::Empty));
    assert_eq!(
        assembled(&|app| {
            app.service("  ", entry());
        }),
        Err(AssemblyError::EmptyName)
    );
    assert_eq!(
        assembled(&|app| {
            app.service("a", entry()).service("a", entry());
        }),
        Err(AssemblyError::Duplicate("a".into()))
    );
    assert_eq!(
        assembled(&|app| {
            app.service(Spec::new("a").after("missing"), entry());
        }),
        Err(AssemblyError::UnknownDependency {
            service: "a".into(),
            provider: "missing".into()
        })
    );
    assert_eq!(
        assembled(&|app| {
            app.service("p", entry())
                .service(Spec::new("a").after("p").after("p"), entry());
        }),
        Err(AssemblyError::DuplicateDependency {
            service: "a".into(),
            provider: "p".into()
        })
    );
    assert_eq!(
        assembled(&|app| {
            app.service(Spec::new("p").optional(), entry())
                .service(Spec::new("a").after("p"), entry());
        }),
        Err(AssemblyError::OptionalProvider("p".into()))
    );
    assert_eq!(
        assembled(&|app| {
            app.service(Spec::new("a").after("b"), entry())
                .service(Spec::new("b").after("a"), entry());
        }),
        Err(AssemblyError::Cycle)
    );
    assert_eq!(
        assembled(&|app| {
            app.service(Spec::new("a").after("a"), entry());
        }),
        Err(AssemblyError::Cycle)
    );
    assert_eq!(
        assembled(&|app| {
            app.service("a", entry()).shutdown_grace(Duration::ZERO);
        }),
        Err(AssemblyError::InvalidBudget("shutdown_grace"))
    );
    assert_eq!(
        assembled(&|app| {
            app.service("a", entry()).cleanup_grace(Duration::ZERO);
        }),
        Err(AssemblyError::InvalidBudget("cleanup_grace"))
    );
    assert_eq!(
        assembled(&|app| {
            app.service("a", entry()).startup_timeout(Duration::MAX);
        }),
        Err(AssemblyError::InvalidBudget("startup_timeout"))
    );
    assert_eq!(
        assembled(&|app| {
            app.service(
                "sampler",
                Sampler {
                    period: Duration::ZERO,
                },
            );
        }),
        Err(AssemblyError::Service {
            service: "sampler".into(),
            error: "period must be positive".into()
        })
    );

    let mut invalid = App::new();
    invalid.service(Spec::new("a").after("missing"), entry());
    let error = invalid.start().expect_err("the assembly is invalid");
    assert!(matches!(
        error,
        StartError::Invalid {
            error: AssemblyError::UnknownDependency { .. },
            ..
        }
    ));
    assert!(!invoked.load(SeqCst), "an entry ran in a rejected assembly");

    let mut valid = App::new();
    valid.service(
        "sampler",
        Sampler {
            period: Duration::from_secs(1),
        },
    );
    assert!(
        bounded(valid.start().unwrap().shutdown())
            .await
            .unwrap()
            .is_success()
    );
}

#[derive(Clone)]
struct Store(Arc<AtomicBool>);

async fn open_store(ctx: Context, closed: Arc<AtomicBool>) -> Result<Store> {
    let store = Store(closed);
    let closing = store.clone();
    ctx.defer("store", async move {
        closing.0.store(true, SeqCst);
        Ok::<_, BoxError>(())
    })?;
    Ok(store)
}

#[tokio::test]
async fn a_resource_reaches_declared_consumers_and_is_refused_to_others() {
    let closed = Arc::new(AtomicBool::new(false));
    let mut app = App::new();
    let store: Resource<Store> = {
        let closed = closed.clone();
        app.resource("store", move |ctx| open_store(ctx, closed))
    };
    {
        let store = store.clone();
        app.service_fn(Spec::new("declared").after(&store), move |ctx| async move {
            let opened = store.get(&ctx)?;
            assert!(
                !opened.0.load(SeqCst),
                "the resource was closed under a consumer"
            );
            idle(ctx).await
        });
    }
    {
        // Registered after the store, so the store is very likely initialized
        // by the time this runs. The refusal must not depend on that.
        let store = store.clone();
        app.service_fn(
            Spec::new("undeclared").after("declared").optional(),
            move |ctx| async move {
                let error = store
                    .get(&ctx)
                    .err()
                    .expect("the dependency was not declared");
                assert_eq!(
                    error,
                    ResourceError::Undeclared {
                        consumer: "undeclared".into(),
                        provider: "store".into()
                    }
                );
                Err(error.into())
            },
        );
    }
    let app = app.start().unwrap();
    bounded(app.ready()).await.unwrap();
    assert!(!closed.load(SeqCst));
    let report = bounded(app.shutdown()).await.unwrap();
    assert!(closed.load(SeqCst));
    assert!(report.is_success());
    let failures = &report.service("undeclared").unwrap().failures;
    assert!(matches!(&failures[..], [Failure::Error(error)]
        if error.to_string() == "service `undeclared` uses resource `store` without declaring `.after(..)` on it"));
}

#[tokio::test]
async fn a_partial_startup_failure_runs_exactly_the_cleanup_that_was_registered() {
    let closed = Arc::new(AtomicBool::new(false));
    let never_started = Arc::new(AtomicUsize::new(0));
    let mut app = App::new();
    let store = {
        let closed = closed.clone();
        app.resource("store", move |ctx| open_store(ctx, closed))
    };
    app.service_fn(Spec::new("migrate").finite().after(&store), |_ctx| async {
        Err(io::Error::other("schema is newer than this build").into())
    });
    {
        let capture = Tracked(never_started.clone());
        app.service_fn(Spec::new("api").after("migrate"), move |ctx| async move {
            let _capture = capture;
            idle(ctx).await
        });
    }
    let Err(RunError::Failed { report }) = bounded(app.run()).await else {
        panic!("the startup failure must end the run");
    };
    assert!(
        closed.load(SeqCst),
        "the resource acquired before the failure was not cleaned up"
    );
    assert_eq!(report.cleanup.len(), 1);
    assert!(matches!(
        report.service("api").unwrap().outcome,
        Some(Outcome::NotStarted)
    ));
    assert_eq!(never_started.load(SeqCst), 1);
    assert!(report.service("store").unwrap().initialized);
}

#[tokio::test(start_paused = true)]
async fn each_service_gets_its_own_grace_from_its_own_stop_request() {
    let mut app = App::new();
    app.shutdown_grace(Duration::from_secs(3));
    app.service_fn("provider", |ctx| async move {
        ctx.ready();
        ctx.stopping().await;
        // Two seconds of cooperative teardown, after the consumer used two.
        tokio::time::sleep(Duration::from_secs(2)).await;
        Ok(())
    });
    app.service_fn(Spec::new("consumer").after("provider"), |ctx| async move {
        ctx.ready();
        ctx.stopping().await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        Ok(())
    });
    let app = app.start().unwrap();
    app.ready().await.unwrap();
    let report = app.shutdown().await.unwrap();
    assert!(
        report.elapsed >= Duration::from_secs(4),
        "{:?}",
        report.elapsed
    );
    assert!(report.services.iter().all(|service| !service.forced));
    assert!(
        report.is_success(),
        "the provider was aborted on a budget its consumer spent"
    );
}

#[tokio::test(start_paused = true)]
async fn a_root_that_ignores_stop_is_aborted_after_its_grace_and_reported_as_forced() {
    let drops = Arc::new(AtomicUsize::new(0));
    let mut app = App::new();
    app.shutdown_grace(Duration::from_secs(3));
    {
        let capture = Tracked(drops.clone());
        app.service_fn("stubborn", move |ctx| async move {
            let _capture = capture;
            ctx.ready();
            std::future::pending::<Result>().await
        });
    }
    let app = app.start().unwrap();
    app.ready().await.unwrap();
    app.stop();
    assert!(timeout(Duration::from_secs(2), app.wait()).await.is_err());
    let report = app.wait().await.unwrap();
    assert_eq!(drops.load(SeqCst), 1);
    let service = report.service("stubborn").unwrap();
    assert!(service.forced);
    assert!(matches!(service.outcome, Some(Outcome::Aborted)));
    assert!(matches!(service.failures[..], [Failure::Forced]));
    assert!(!report.is_success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocking_acquisition_registers_its_own_cleanup_when_its_root_is_aborted() {
    let (entered, started) = mpsc::channel();
    let (release, gate) = mpsc::channel::<()>();
    let closed = Arc::new(AtomicBool::new(false));
    let mut app = App::new();
    app.shutdown_grace(Duration::from_millis(50));
    {
        let closed = closed.clone();
        app.service_fn("journal", move |ctx| async move {
            let registrar = ctx.clone();
            let journal = ctx
                .spawn_blocking("open-journal", move || {
                    entered.send(()).unwrap();
                    let _ = gate.recv();
                    // Registered by the acquirer, before the value leaves this work.
                    registrar.defer("journal", async move {
                        closed.store(true, SeqCst);
                        Ok::<_, BoxError>(())
                    })?;
                    Ok::<_, BoxError>("journal handle")
                })?
                .await?;
            let _ = journal;
            idle(ctx).await
        });
    }
    let app = app.start().unwrap();
    started.recv().unwrap();
    app.stop();
    // The grace period passes with the open still in flight: the root is aborted.
    while !app.snapshot().service("journal").unwrap().forced {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        timeout(Duration::from_millis(100), app.wait())
            .await
            .is_err(),
        "reported while the open was running"
    );
    assert!(!closed.load(SeqCst));

    release.send(()).unwrap();
    let report = bounded(app.wait()).await.unwrap();
    assert!(
        closed.load(SeqCst),
        "the acquired resource was dropped without its asynchronous close"
    );
    assert_eq!(report.cleanup.len(), 1);
    assert!(!report.is_success(), "the root was forced");
}

#[derive(Debug, Default)]
struct Counters {
    received: AtomicUsize,
}

#[tokio::test]
async fn a_published_detail_appears_in_snapshots_and_the_report() {
    let counters = Arc::new(Counters::default());
    let mut app = App::new();
    {
        let counters = counters.clone();
        app.service_fn("udp", move |ctx| async move {
            ctx.publish(counters);
            idle(ctx).await
        });
    }
    let app = app.start().unwrap();
    bounded(app.ready()).await.unwrap();
    counters.received.fetch_add(3, SeqCst);
    let snapshot = app.snapshot();
    let service = snapshot.service("udp").unwrap();
    assert_eq!(
        service.detail::<Counters>().unwrap().received.load(SeqCst),
        3
    );
    assert!(service.detail::<String>().is_none());
    let report = bounded(app.shutdown()).await.unwrap();
    assert!(
        report
            .service("udp")
            .unwrap()
            .detail::<Counters>()
            .is_some()
    );
}

#[test]
fn runtime_loss_before_the_driver_runs_releases_captures_without_invoking_them() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let invoked = Arc::new(AtomicBool::new(false));
    let drops = Arc::new(AtomicUsize::new(0));
    let app = {
        let (invoked, capture) = (invoked.clone(), Tracked(drops.clone()));
        let mut app = App::new();
        app.service_fn("service", move |ctx| async move {
            let _capture = capture;
            invoked.store(true, SeqCst);
            idle(ctx).await
        });
        let _context = runtime.enter();
        app.start().unwrap()
    };
    // Nothing has been polled: the driver never ran.
    drop(runtime);
    assert!(!invoked.load(SeqCst));
    assert_eq!(drops.load(SeqCst), 1);
    assert_eq!(app.status().phase, Phase::Lost);

    let observer = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    assert!(matches!(
        observer.block_on(app.ready()),
        Err(NotReady::Lost(_))
    ));
    let lost = observer
        .block_on(app.wait())
        .expect_err("a lost driver must not produce a report");
    assert_eq!(lost.snapshot.status.phase, Phase::Lost);
}

/// One look at a future's result.
fn poll_once<T>(future: impl Future<Output = T>) -> Option<T> {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match std::pin::pin!(future).poll(&mut cx) {
        std::task::Poll::Ready(output) => Some(output),
        std::task::Poll::Pending => None,
    }
}

#[test]
fn a_wait_that_finds_the_driver_lost_sees_that_phase() {
    for _ in 0..500 {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let app = {
            let mut app = App::new();
            app.service_fn("device", idle);
            let _context = runtime.enter();
            app.start().unwrap()
        };
        std::thread::scope(|scope| {
            // Constant reading delays the driver when it publishes the loss, so
            // that the two waits below get to look in the middle of it.
            for _ in 0..3 {
                scope.spawn(|| while app.status().phase != Phase::Lost {});
            }
            let wait = scope.spawn(|| {
                loop {
                    if let Some(end) = poll_once(app.wait()) {
                        break end.unwrap_err();
                    }
                }
            });
            let ready = scope.spawn(|| {
                loop {
                    match poll_once(app.ready()) {
                        None => {}
                        Some(Err(NotReady::Lost(lost))) => break lost,
                        Some(other) => panic!("not reported as a loss: {other:?}"),
                    }
                }
            });
            drop(runtime);
            for lost in [wait, ready].map(|thread| thread.join().unwrap()) {
                assert_eq!(lost.snapshot.status.phase, Phase::Lost);
            }
        });
    }
}

#[test]
fn a_loss_wakes_the_waits_that_are_already_parked() {
    /// Looks again from inside the wake-up: the latest a waiter may look.
    struct Look(AppHandle, AtomicUsize);
    impl std::task::Wake for Look {
        fn wake(self: Arc<Self>) {
            assert!(matches!(poll_once(self.0.wait()), Some(Err(_))));
            assert!(matches!(
                poll_once(self.0.ready()),
                Some(Err(NotReady::Lost(_)))
            ));
            self.1.fetch_add(1, SeqCst);
        }
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let app = {
        let mut app = App::new();
        app.service_fn("device", idle);
        let _context = runtime.enter();
        app.start().unwrap()
    };
    let look = Arc::new(Look(app.clone(), AtomicUsize::new(0)));
    let waker = std::task::Waker::from(look.clone());
    let mut cx = std::task::Context::from_waker(&waker);
    let mut wait = std::pin::pin!(app.wait());
    let mut ready = std::pin::pin!(app.ready());
    assert!(wait.as_mut().poll(&mut cx).is_pending());
    assert!(ready.as_mut().poll(&mut cx).is_pending());
    drop(runtime);
    assert_eq!(look.1.load(SeqCst), 2);
}

/// Returns an error at once and panics when it is dropped.
struct ErrorThenDropPanic(Arc<AtomicBool>);

impl Future for ErrorThenDropPanic {
    type Output = Result;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result> {
        std::task::Poll::Ready(Err(io::Error::other("result before release").into()))
    }
}

impl Drop for ErrorThenDropPanic {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
        if !std::thread::panicking() {
            panic!("release panic");
        }
    }
}

struct DropPanicsAfterError(Arc<AtomicBool>);

impl Service for DropPanicsAfterError {
    type Error = BoxError;

    fn run(self, _ctx: Context) -> impl Future<Output = Result> + Send {
        ErrorThenDropPanic(self.0)
    }
}

// A destructor panic is recorded next to the original error; it never replaces it.
#[tokio::test]
async fn a_root_and_a_cleanup_keep_their_error_and_their_release_panic_separately() {
    let root_dropped = Arc::new(AtomicBool::new(false));
    let close_dropped = Arc::new(AtomicBool::new(false));
    let mut app = App::new();
    app.service("fault", DropPanicsAfterError(root_dropped.clone()));
    {
        let close_dropped = close_dropped.clone();
        app.service_fn(Spec::new("store").finite(), move |ctx| async move {
            ctx.defer("release", ErrorThenDropPanic(close_dropped))?;
            Ok(())
        });
    }
    let Err(RunError::Failed { report }) = bounded(app.run()).await else {
        panic!("the root failed; the run cannot succeed");
    };
    assert!(root_dropped.load(SeqCst));
    assert!(close_dropped.load(SeqCst));

    let fault = report.service("fault").unwrap();
    assert!(
        matches!(&fault.outcome, Some(Outcome::Failed(error)) if error.to_string() == "result before release")
    );
    assert!(
        matches!(
            &fault.failures[..],
            [Failure::Error(_), Failure::ReleasePanic]
        ),
        "{:?}",
        fault.failures
    );

    let [cleanup] = &report.cleanup[..] else {
        panic!("one cleanup action");
    };
    assert_eq!(
        cleanup.error.as_ref().unwrap().to_string(),
        "result before release"
    );
    assert_eq!(cleanup.panic.as_deref(), Some("release panic"));
}

// A stop source that already failed keeps its error when the driver is lost
// afterwards; the loss is reported, never a completion.
#[test]
fn driver_loss_keeps_an_already_observed_stop_source_error() {
    let (registered, cleanup_registered) = oneshot::channel();
    let mut app = App::new();
    app.service_fn("service", move |ctx| async move {
        ctx.defer("never-finishes", std::future::pending::<Result>())?;
        let _ = registered.send(());
        idle(ctx).await
    });
    // The stop source fails only once the cleanup is registered, so the driver
    // is stuck in cleanup when its runtime goes away.
    let mut running = Box::pin(app.run_until(async move {
        let _ = cleanup_registered.await;
        Err::<(), _>(io::Error::other("signal before driver loss"))
    }));
    let owner = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    owner.block_on(async {
        assert!(
            timeout(Duration::from_millis(50), running.as_mut())
                .await
                .is_err()
        );
    });
    drop(owner);

    let observer = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let Err(RunError::Lost { lost, stop_source }) = observer.block_on(running) else {
        panic!("a lost driver was reported as a completion");
    };
    assert_eq!(lost.snapshot.status.phase, Phase::Lost);
    assert_eq!(
        stop_source.unwrap().to_string(),
        "signal before driver loss"
    );
}

// Tokio's contract, kept as a regression record: runtime destruction can
// start blocking work that was still queued. It is why a stopped scope checks
// its stop flag when blocking work starts.
#[test]
fn runtime_drop_can_start_blocking_work_that_was_still_queued() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let owner = runtime.handle().clone();
    std::thread::scope(|threads| {
        let (entered, entry) = mpsc::channel();
        let (release, gate) = mpsc::channel::<()>();
        runtime.spawn_blocking(move || {
            entered.send(()).unwrap();
            let _ = gate.recv();
        });
        entry.recv_timeout(Duration::from_secs(1)).unwrap();
        let queued = runtime.spawn_blocking(|| 42);
        let shutdown = threads.spawn(move || drop(runtime));
        let observer = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        observer.block_on(async {
            timeout(Duration::from_secs(2), async {
                loop {
                    if let Err(error) = owner.spawn(async {}).await {
                        assert!(error.is_cancelled());
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("runtime shutdown never began");
        });
        assert!(
            !queued.is_finished(),
            "the blocking work was not still queued"
        );
        drop(release);
        shutdown.join().unwrap();
        assert_eq!(observer.block_on(queued).unwrap(), 42);
    });
}

// The product side of the record above: blocking work queued when its
// service stops is never called, even if the pool starts it during runtime
// shutdown, and its capture is still released.
#[test]
fn queued_blocking_work_stopped_before_runtime_shutdown_is_not_called() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let (send, receive) = oneshot::channel();
    let app = {
        let mut app = App::new();
        app.service_fn("owner", move |ctx| async move {
            let _ = send.send(ctx.clone());
            idle(ctx).await
        });
        let _context = runtime.enter();
        app.start().unwrap()
    };
    let ctx = runtime.block_on(receive).unwrap();

    let (entered, entry) = mpsc::channel();
    let (release, gate) = mpsc::channel::<()>();
    runtime.spawn_blocking(move || {
        entered.send(()).unwrap();
        let _ = gate.recv();
    });
    entry.recv_timeout(Duration::from_secs(1)).unwrap();

    let called = Arc::new(AtomicBool::new(false));
    let drops = Arc::new(AtomicUsize::new(0));
    let work = {
        let (called, capture) = (called.clone(), Tracked(drops.clone()));
        ctx.spawn_blocking("queued", move || {
            let _capture = capture;
            called.store(true, SeqCst);
            Ok::<_, BoxError>(())
        })
        .unwrap()
    };
    app.stop();
    runtime.block_on(async {
        while !ctx.is_stopping() {
            tokio::task::yield_now().await;
        }
    });
    // Shutdown begins before the occupied blocking thread is released.
    runtime.shutdown_timeout(Duration::ZERO);
    drop(release);

    let observer = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let outcome = observer.block_on(async {
        timeout(Duration::from_secs(2), work)
            .await
            .expect("the work never resolved")
    });
    assert!(
        matches!(outcome, Err(miju_services::WorkError::Cancelled)),
        "{outcome:?}"
    );
    assert!(
        !called.load(SeqCst),
        "queued work ran after its service stopped"
    );
    assert_eq!(drops.load(SeqCst), 1);
    assert!(
        observer.block_on(app.wait()).is_err(),
        "a lost driver must not produce a report"
    );
}

// ready() from a finite provider does not make it usable before it drains.
#[tokio::test]
async fn ready_from_a_finite_provider_does_not_start_its_dependents_early() {
    let release = Arc::new(Notify::new());
    let seen: Arc<std::sync::Mutex<Option<std::result::Result<u32, ResourceError>>>> =
        Arc::default();
    let mut app = App::new();
    let store = {
        let release = release.clone();
        app.resource("store", move |ctx| async move {
            ctx.ready(); // e.g. an adapter or helper that reports ready
            release.notified().await;
            Ok::<u32, BoxError>(7)
        })
    };
    {
        let (store, seen) = (store.clone(), seen.clone());
        app.service_fn(
            Spec::new("consumer").finite().after(&store),
            move |ctx| async move {
                *seen.lock().unwrap() = Some(store.get(&ctx));
                Ok(())
            },
        );
    }
    let app = app.start().unwrap();
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    release.notify_one();
    let report = bounded(app.wait()).await.unwrap();
    assert!(
        matches!(*seen.lock().unwrap(), Some(Ok(7))),
        "declared consumer did not find the value"
    );
    assert!(report.is_success());
}

// The largest capacity the API accepts must not overflow the gate.
#[tokio::test]
async fn the_largest_capacity_does_not_overflow() {
    let mut app = App::new();
    app.service_fn(
        Spec::new("s").capacity(std::num::NonZeroUsize::MAX),
        |ctx| async move {
            ctx.ready();
            ctx.stopping().await;
            Ok(())
        },
    );
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| app.start()));
    let handle = match r {
        Err(_) => panic!("App::start panicked for capacity std::num::NonZeroUsize::MAX"),
        Ok(h) => h.unwrap(),
    };
    bounded(handle.ready()).await.unwrap();
    assert!(bounded(handle.shutdown()).await.unwrap().is_success());
}

// A provider ending after the application stop, before its own, is not early.
#[tokio::test]
async fn a_provider_ending_after_the_application_stop_is_not_exited_early() {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<u32>(8);
    let mut app = App::new();
    app.service_fn("writer", move |ctx| async move {
        ctx.ready();
        while let Some(_item) = rx.recv().await {}
        Ok(())
    });
    app.service_fn(
        Spec::new("producer").after("writer"),
        move |ctx| async move {
            let tx = tx;
            ctx.ready();
            tx.send(1).await?;
            ctx.stopping().await;
            drop(tx);
            Ok(())
        },
    );
    let handle = app.start().unwrap();
    bounded(handle.ready()).await.unwrap();
    let report = bounded(handle.shutdown()).await.unwrap();
    assert!(
        report.is_success(),
        "orderly stop reported as failure: {report}"
    );
}

#[tokio::test]
async fn a_destructor_panic_in_a_service_that_never_started_is_reported() {
    struct PanicsOnDrop;
    impl Drop for PanicsOnDrop {
        fn drop(&mut self) {
            panic!("capture panicked on drop");
        }
    }
    for required in [true, false] {
        let mut app = App::new();
        app.service_fn("provider", |ctx| async move {
            // Never ready, so the consumer still waits when the stop arrives.
            ctx.stopping().await;
            Ok(())
        });
        let capture = PanicsOnDrop;
        let mut consumer = Spec::new("consumer").after("provider");
        if !required {
            consumer = consumer.optional();
        }
        app.service_fn(consumer, move |_ctx| {
            let _capture = capture;
            async { Ok(()) }
        });
        let handle = app.start().unwrap();
        tokio::task::yield_now().await;
        let report = tokio::time::timeout(Duration::from_secs(5), handle.shutdown())
            .await
            .unwrap()
            .unwrap();
        let consumer = report.service("consumer").unwrap();
        assert!(matches!(consumer.outcome, Some(Outcome::NotStarted)));
        assert!(matches!(consumer.failures[..], [Failure::ReleasePanic]));
        assert_eq!(report.is_success(), !required);
    }
}

/// Panics whenever it is dropped, except while another panic already unwinds:
/// there a second one would abort the process, so it is only counted.
struct PanicsOnDrop(Arc<Drops>);

#[derive(Default)]
struct Drops {
    all: AtomicUsize,
    while_unwinding: AtomicUsize,
}

impl Drop for PanicsOnDrop {
    fn drop(&mut self) {
        self.0.all.fetch_add(1, SeqCst);
        if std::thread::panicking() {
            self.0.while_unwinding.fetch_add(1, SeqCst);
        } else {
            panic!("capture panicked on drop");
        }
    }
}

fn hosting() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
}

#[test]
fn losing_the_driver_contains_the_destructors_of_all_unstarted_services() {
    for driver_ran in [false, true] {
        let drops = Arc::new(Drops::default());
        let runtime = hosting();
        let app = runtime.block_on(async {
            let entered = Arc::new(Notify::new());
            let mut app = App::new();
            {
                let entered = entered.clone();
                app.service_fn("provider", move |ctx| async move {
                    entered.notify_one();
                    ctx.stopping().await;
                    Ok(())
                });
            }
            for index in 0..3 {
                let capture = PanicsOnDrop(drops.clone());
                app.service_fn(
                    Spec::new(format!("consumer-{index}")).after("provider"),
                    move |_ctx| {
                        let _capture = capture;
                        async { Ok(()) }
                    },
                );
            }
            let app = app.start().unwrap();
            if driver_ran {
                bounded(entered.notified()).await;
            }
            app
        });
        drop(runtime);
        assert_eq!(drops.all.load(SeqCst), 3);
        assert_eq!(drops.while_unwinding.load(SeqCst), 0, "{driver_ran}");
        let lost = hosting().block_on(app.wait()).unwrap_err();
        assert_eq!(lost.snapshot.status.phase, Phase::Lost);
    }
}

#[test]
fn losing_the_driver_contains_the_destructors_of_all_cleanup_actions() {
    for cleanup_ran in [false, true] {
        let drops = Arc::new(Drops::default());
        let runtime = hosting();
        let app = runtime.block_on(async {
            let entered = Arc::new(Notify::new());
            let mut app = App::new();
            {
                let (entered, drops) = (entered.clone(), drops.clone());
                app.service_fn(Spec::new("owner").finite(), move |ctx| async move {
                    for _ in 0..3 {
                        let capture = PanicsOnDrop(drops.clone());
                        ctx.defer("waits", async move {
                            let _capture = capture;
                            Ok::<_, BoxError>(())
                        })?;
                    }
                    // Registered last, so it runs first.
                    let (running, capture) = (entered.clone(), PanicsOnDrop(drops));
                    ctx.defer("runs", async move {
                        let _capture = capture;
                        running.notify_one();
                        std::future::pending::<Result>().await
                    })?;
                    if !cleanup_ran {
                        entered.notify_one();
                        ctx.stopping().await;
                    }
                    Ok(())
                });
            }
            let app = app.start().unwrap();
            bounded(entered.notified()).await;
            app
        });
        drop(runtime);
        let lost = hosting().block_on(app.wait()).unwrap_err();
        assert_eq!(lost.snapshot.status.phase, Phase::Lost);
        // Actions the driver had not taken yet go with the last handle.
        drop(app);
        assert_eq!(drops.all.load(SeqCst), 4);
        assert_eq!(drops.while_unwinding.load(SeqCst), 0, "{cleanup_ran}");
    }
}

#[test]
fn a_snapshot_never_reports_zero_outstanding_while_cleanup_is_pending() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    };
    const ACTIONS: usize = 50_000;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let undercounts = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let registered = Arc::new(AtomicBool::new(false));
    runtime.block_on(async {
        let mut app = App::new();
        {
            let (ran, registered) = (ran.clone(), registered.clone());
            app.service_fn(Spec::new("owner").finite(), move |ctx| async move {
                for _ in 0..ACTIONS {
                    let ran = ran.clone();
                    ctx.defer("close", async move {
                        ran.fetch_add(1, SeqCst);
                        Ok::<(), BoxError>(())
                    })
                    .map_err(|_| "rejected")?;
                }
                registered.store(true, SeqCst);
                // Give the observer time to start spinning before the drain.
                tokio::time::sleep(Duration::from_millis(100)).await;
                Ok(())
            });
        }
        let handle = app.start().unwrap();
        let observer = handle.observer();
        let spinner = {
            let (ran, undercounts, done, registered) = (
                ran.clone(),
                undercounts.clone(),
                done.clone(),
                registered.clone(),
            );
            std::thread::spawn(move || {
                while !done.load(SeqCst) {
                    // Only once every action is registered: before that,
                    // an empty count can be true.
                    if !registered.load(SeqCst) {
                        continue;
                    }
                    let total = observer.snapshot().outstanding_total();
                    let finished = ran.load(SeqCst);
                    if total == 0 && finished < ACTIONS {
                        undercounts.fetch_add(1, SeqCst);
                    }
                }
            })
        };
        let report = handle.wait().await.unwrap();
        done.store(true, SeqCst);
        spinner.join().unwrap();
        assert!(report.is_success());
    });
    assert_eq!(ran.load(SeqCst), ACTIONS);
    assert_eq!(
        undercounts.load(SeqCst),
        0,
        "snapshots reported nothing outstanding while cleanup actions had not run"
    );
}

/// Takes snapshots as fast as it can while small applications come and go.
#[test]
fn a_snapshot_during_shutdown_does_not_contradict_itself() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
        mpsc,
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (observers, started) =
        mpsc::sync_channel::<(miju_services::Observer, [Arc<AtomicBool>; 2])>(0);
    let sampler = std::thread::spawn(move || {
        let (mut nothing_left, mut too_early) = (0, 0);
        for (observer, [entered, ran]) in started {
            loop {
                // From here until the action has run, something is outstanding.
                let owned = entered.load(SeqCst);
                let snapshot = observer.snapshot();
                let phase = snapshot.status.phase;
                let begun = snapshot.current_cleanup.is_some() || !snapshot.cleanup.is_empty();
                let held = snapshot
                    .services
                    .iter()
                    .any(|service| service.outstanding_total > 0);
                let stopping = matches!(phase, Phase::Starting | Phase::Running | Phase::Stopping);
                too_early += usize::from(begun && (held || stopping));
                let nothing = snapshot.outstanding_total() == 0;
                nothing_left += usize::from(owned && nothing && !ran.load(SeqCst));
                if phase == Phase::Terminated {
                    break;
                }
            }
        }
        (nothing_left, too_early)
    });
    runtime.block_on(async {
        let until = std::time::Instant::now() + Duration::from_secs(2);
        while std::time::Instant::now() < until {
            let [entered, ran] = [(); 2].map(|()| Arc::new(AtomicBool::new(false)));
            let mut app = App::new();
            for index in 0..12 {
                app.service_fn(Spec::new(format!("other-{index}")).finite(), |_ctx| async {
                    Ok(())
                });
            }
            let (enter, done) = (entered.clone(), ran.clone());
            app.service_fn(Spec::new("owner").finite(), move |ctx| async move {
                enter.store(true, SeqCst);
                ctx.defer("close", async move {
                    done.store(true, SeqCst);
                    Ok::<(), BoxError>(())
                })
                .map_err(|_| "rejected")?;
                Ok(())
            });
            let handle = app.start().unwrap();
            observers.send((handle.observer(), [entered, ran])).unwrap();
            handle.wait().await.unwrap();
        }
    });
    drop(observers);
    let (nothing_left, too_early) = sampler.join().unwrap();
    assert_eq!(nothing_left, 0, "a pending cleanup action was missing");
    assert_eq!(too_early, 0, "cleanup was shown beside undrained services");
}

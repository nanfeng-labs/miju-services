//! Lifecycle events emitted with the `tracing` feature, captured by a
//! test-local subscriber. The library installs none.
#![cfg(feature = "tracing")]

use miju_services::{App, BoxError, Observer, Spec};
use std::{
    fmt::{self, Write as _},
    future::{Future, pending},
    io,
    pin::Pin,
    sync::{Arc, Mutex, mpsc},
    task::{Context as TaskContext, Poll},
    time::Duration,
};
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};

#[derive(Clone, Debug)]
struct Captured {
    level: Level,
    message: String,
    fields: String,
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<Captured>>>);

impl Capture {
    fn events(&self) -> Vec<Captured> {
        self.0.lock().unwrap().clone()
    }

    fn count(&self, message: &str) -> usize {
        self.events()
            .iter()
            .filter(|event| event.message == message)
            .count()
    }

    fn find(&self, message: &str) -> Option<Captured> {
        self.events()
            .into_iter()
            .find(|event| event.message.starts_with(message))
    }
}

struct Fields {
    message: String,
    fields: String,
}

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            let _ = write!(self.fields, "{}={value:?} ", field.name());
        }
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut fields = Fields {
            message: String::new(),
            fields: String::new(),
        };
        event.record(&mut fields);
        self.0.lock().unwrap().push(Captured {
            level: *event.metadata().level(),
            message: fields.message,
            fields: fields.fields,
        });
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// Run `body` on a current-thread runtime with `capture` as this thread's subscriber.
fn captured<F: std::future::Future>(capture: &Capture, body: F) -> F::Output {
    let _default = tracing::subscriber::set_default(capture.clone());
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(body)
}

#[test]
fn a_failure_stops_the_application_and_every_step_is_an_event() {
    let capture = Capture::default();
    captured(&capture, async {
        let mut app = App::new();
        app.service_fn("broken", |_| async {
            Err::<(), BoxError>(io::Error::other("broken on purpose").into())
        });
        let error = app.run_until(pending::<io::Result<()>>()).await;
        assert!(error.is_err());
    });
    let failure = capture.find("service failure recorded").unwrap();
    assert_eq!(failure.level, Level::WARN);
    assert!(failure.fields.contains("service=broken"), "{failure:?}");
    assert!(failure.fields.contains("broken on purpose"), "{failure:?}");
    assert_eq!(
        capture.find("application stopping").unwrap().level,
        Level::INFO
    );
    let terminated = capture.find("application terminated").unwrap();
    assert!(
        terminated.fields.contains("success=false"),
        "{terminated:?}"
    );
    // One event each, however many passes the driver made.
    assert_eq!(capture.count("service failure recorded"), 1);
    assert_eq!(capture.count("application stopping"), 1);
}

#[test]
fn grace_expiry_and_a_failed_cleanup_are_warnings() {
    let capture = Capture::default();
    captured(&capture, async {
        tokio::time::pause();
        let mut app = App::new();
        app.shutdown_grace(Duration::from_secs(1));
        app.service_fn("stubborn", |ctx| async move {
            ctx.defer("flush", async {
                Err::<(), io::Error>(io::Error::other("flush failed"))
            })?;
            ctx.defer("hangs", pending::<Result<(), io::Error>>())?;
            ctx.ready();
            // Ignores stop until it is aborted.
            pending::<()>().await;
            Ok(())
        });
        let handle = app.start().unwrap();
        handle.ready().await.unwrap();
        let report = handle.shutdown().await.unwrap();
        assert!(!report.is_success());
    });
    let grace = capture.find("stop grace expired").unwrap();
    assert_eq!(grace.level, Level::WARN);
    assert!(grace.fields.contains("service=stubborn"), "{grace:?}");
    assert!(grace.fields.contains("outstanding=1"), "{grace:?}");
    let failed: Vec<_> = capture
        .events()
        .into_iter()
        .filter(|event| event.message == "cleanup action failed")
        .collect();
    let [hangs, flush] = &failed[..] else {
        panic!("{failed:?}");
    };
    assert!(failed.iter().all(|event| event.level == Level::WARN));
    assert!(hangs.fields.contains("cleanup=hangs"), "{hangs:?}");
    assert!(hangs.fields.contains("CleanupTimedOut"), "{hangs:?}");
    assert!(flush.fields.contains("cleanup=flush"), "{flush:?}");
    assert!(flush.fields.contains("flush failed"), "{flush:?}");
}

#[test]
fn losing_the_driver_is_an_error_event() {
    let capture = Capture::default();
    let _default = tracing::subscriber::set_default(capture.clone());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let handle = runtime.block_on(async {
        let mut app = App::new();
        app.service_fn("resident", |ctx| async move {
            ctx.ready();
            ctx.stopping().await;
            Ok(())
        });
        let handle = app.start().unwrap();
        handle.ready().await.unwrap();
        handle
    });
    // Dropping the runtime drops the driver task before any report exists.
    drop(runtime);
    assert_eq!(handle.status().phase, miju_services::Phase::Lost);
    let lost = capture.find("lifecycle driver lost").unwrap();
    assert_eq!(lost.level, Level::ERROR);
}

#[test]
fn a_clean_run_emits_no_warnings() {
    let capture = Capture::default();
    captured(&capture, async {
        let mut app = App::new();
        app.service_fn("resident", |ctx| async move {
            ctx.defer("flush", async { Ok::<(), io::Error>(()) })?;
            ctx.ready();
            ctx.stopping().await;
            Ok(())
        });
        let handle = app.start().unwrap();
        handle.ready().await.unwrap();
        assert!(handle.shutdown().await.unwrap().is_success());
    });
    let events = capture.events();
    assert!(
        events.iter().all(|event| event.level > Level::WARN),
        "{events:?}"
    );
    assert_eq!(capture.count("application stopping"), 1);
    let terminated = capture.find("application terminated").unwrap();
    assert!(terminated.fields.contains("success=true"), "{terminated:?}");
}

/// Takes a snapshot inside every event, as a subscriber that adds the state of
/// the application to its output does.
#[derive(Default)]
struct Snapshots {
    capture: Capture,
    observer: Arc<Mutex<Option<Observer>>>,
}

impl Subscriber for Snapshots {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        self.capture.enabled(metadata)
    }
    fn new_span(&self, span: &Attributes<'_>) -> Id {
        self.capture.new_span(span)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        if let Some(observer) = &*self.observer.lock().unwrap() {
            let _ = observer.snapshot();
        }
        self.capture.event(event);
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

// Two failures at once of a service that ran, one of a service that never started.
#[test]
fn a_subscriber_can_take_a_snapshot_when_a_failure_is_recorded() {
    struct PanicsOnDrop;
    impl Drop for PanicsOnDrop {
        fn drop(&mut self) {
            panic!("capture panicked on drop");
        }
    }
    impl Future for PanicsOnDrop {
        type Output = Result<(), BoxError>;
        fn poll(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<Self::Output> {
            Poll::Ready(Err(io::Error::other("broken on purpose").into()))
        }
    }
    let subscriber = Snapshots::default();
    let (capture, slot) = (subscriber.capture.clone(), subscriber.observer.clone());
    let (done, finished) = mpsc::channel();
    std::thread::spawn(move || {
        let _default = tracing::subscriber::set_default(subscriber);
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(async {
                let mut app = App::new();
                app.service_fn("broken", |_| PanicsOnDrop);
                let bomb = PanicsOnDrop;
                app.service_fn(Spec::new("waiting").after("broken"), move |_| {
                    let _bomb = bomb;
                    async { Ok(()) }
                });
                let handle = app.start().unwrap();
                *slot.lock().unwrap() = Some(handle.observer());
                assert!(!handle.wait().await.unwrap().is_success());
            });
        done.send(()).unwrap();
    });
    finished
        .recv_timeout(Duration::from_secs(10))
        .expect("the driver waits for a lock that it holds itself");
    let failures: Vec<_> = capture
        .events()
        .into_iter()
        .filter(|event| event.message == "service failure recorded")
        .collect();
    let expected = [
        ("service=broken", "broken on purpose"),
        ("service=broken", "ReleasePanic"),
        ("service=waiting", "ReleasePanic"),
    ];
    assert_eq!(failures.len(), expected.len(), "{failures:?}");
    for (event, (service, failure)) in failures.iter().zip(expected) {
        assert!(event.fields.contains(service), "{event:?}");
        assert!(event.fields.contains(failure), "{event:?}");
    }
}

#[test]
fn losing_the_driver_marks_lost_before_emitting_and_contains_subscriber_panic() {
    struct PanicOnLost {
        observer: Arc<Mutex<Option<Observer>>>,
        saw_lost_phase: Arc<Mutex<Option<miju_services::Phase>>>,
    }

    impl Subscriber for PanicOnLost {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut fields = Fields {
                message: String::new(),
                fields: String::new(),
            };
            event.record(&mut fields);
            if fields.message.starts_with("lifecycle driver lost") {
                if let Some(observer) = &*self.observer.lock().unwrap() {
                    *self.saw_lost_phase.lock().unwrap() = Some(observer.snapshot().status.phase);
                }
                panic!("subscriber panicked on lost event");
            }
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }

    let observer_slot = Arc::new(Mutex::new(None));
    let saw_lost_phase = Arc::new(Mutex::new(None));
    let subscriber = PanicOnLost {
        observer: observer_slot.clone(),
        saw_lost_phase: saw_lost_phase.clone(),
    };
    let _default = tracing::subscriber::set_default(subscriber);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let handle = runtime.block_on(async {
        let mut app = App::new();
        app.service_fn("resident", |ctx| async move {
            ctx.ready();
            ctx.stopping().await;
            Ok(())
        });
        let handle = app.start().unwrap();
        *observer_slot.lock().unwrap() = Some(handle.observer());
        handle.ready().await.unwrap();
        handle
    });

    // Dropping the runtime drops the driver task before any report exists.
    let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(runtime)));
    assert!(
        dropped.is_ok(),
        "subscriber panic inside Guard::drop must not escape"
    );
    assert_eq!(
        *saw_lost_phase.lock().unwrap(),
        Some(miju_services::Phase::Lost),
        "observer must already see Phase::Lost when the lost event is emitted"
    );
    assert_eq!(handle.status().phase, miju_services::Phase::Lost);

    let check_wait = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    check_wait.block_on(async {
        let waited = tokio::time::timeout(Duration::from_secs(2), handle.wait())
            .await
            .expect("handle.wait() must not hang after subscriber panic in Guard::drop");
        assert!(waited.is_err(), "expected DriverLost error");
    });
}

#[test]
fn panicking_subscriber_during_driver_events_does_not_abort_or_lose_report() {
    struct PanicOnEvents(&'static [&'static str]);

    impl Subscriber for PanicOnEvents {
        fn enabled(&self, _: &Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut fields = Fields {
                message: String::new(),
                fields: String::new(),
            };
            event.record(&mut fields);
            if self
                .0
                .iter()
                .any(|prefix| fields.message.starts_with(prefix))
            {
                panic!("subscriber panicked on {}", fields.message);
            }
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }

    // 1. Clean run with subscriber panicking on stopping and terminated events.
    let _default = tracing::subscriber::set_default(PanicOnEvents(&[
        "application stopping",
        "application terminated",
    ]));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut app = App::new();
        app.service_fn("resident", |ctx| async move {
            ctx.ready();
            ctx.stopping().await;
            Ok(())
        });
        let handle = app.start().unwrap();
        handle.ready().await.unwrap();
        let report = tokio::time::timeout(Duration::from_secs(5), handle.shutdown())
            .await
            .expect("shutdown must not hang")
            .expect("subscriber panic must not turn a clean run into DriverLost");
        assert!(report.is_success());
        assert_eq!(handle.status().phase, miju_services::Phase::Terminated);
    });
    drop(_default);

    // 2. Failing run with subscriber panicking on every lifecycle event.
    let _default = tracing::subscriber::set_default(PanicOnEvents(&[
        "service failure recorded",
        "application stopping",
        "stop grace expired",
        "cleanup action failed",
        "application terminated",
    ]));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::time::pause();
        let mut app = App::new();
        app.shutdown_grace(Duration::from_secs(1));
        app.service_fn("broken", |ctx| async move {
            ctx.defer("flush", async {
                Err::<(), io::Error>(io::Error::other("flush failed"))
            })?;
            Err::<(), BoxError>(io::Error::other("broken on purpose").into())
        });
        app.service_fn("stubborn", |ctx| async move {
            ctx.ready();
            pending::<()>().await;
            Ok(())
        });
        let handle = app.start().unwrap();
        let report = tokio::time::timeout(Duration::from_secs(10), handle.wait())
            .await
            .expect("wait must not hang")
            .expect("subscriber panics must not lose the report or abort");
        assert!(!report.is_success());
        assert_eq!(handle.status().phase, miju_services::Phase::Terminated);
    });
}

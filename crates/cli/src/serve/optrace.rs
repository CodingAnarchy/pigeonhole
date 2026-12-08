//! Per-operation trace (#2401): where a slow call spends its time, hop by hop.
//!
//! Built only with the `__unstable-op-trace` feature, which a release never turns on. Without
//! it, every function here is an empty inline one (or the identity), so the stamp sites
//! compile to nothing.
//!
//! With it, a request carrying the [`REQUEST`] header is traced. Requests without the header
//! aren't touched: a stamp site looks up a task-local that isn't set, and returns.
//! - The outermost middleware ([`layer`]) gives a traced request a buffer, scoped as a
//!   task-local around the whole call, and stamps its entry and exit.
//! - Stages inside the call add `(stage, t)` stamps through [`stamp`]. `t` is
//!   `CLOCK_MONOTONIC` in ns, one clock for every process on a host, so a client on the same
//!   host can place each hop's stamps against its own send and receive.
//! - A call to another node for the request (a forward, or a spanning transaction's branch
//!   call) sets the header on its own request ([`mark`]). It records its start and end with
//!   the callee's own stamps ([`Call`]), so the client gets the whole tree in one reply.
//! - Work the call spawns into another task carries the buffer along ([`spawn`]).
//! - The buffer goes back on the reply as the [`REPLY`] header, JSON:
//!   `{"n":node,"s":[[stage,t],..],"c":[{"to":address,"t0":t,"t1":t,"r":callee|null},..],"x":dropped}`.
//!
//! This only observes: a traced call runs the same steps as any other. Stamps past
//! [`MAX_STAMPS`] (or calls past [`MAX_CALLS`]) are dropped and counted (`x`), so no reply
//! grows without bound.

#[cfg(feature = "__unstable-op-trace")]
pub(crate) use on::*;

#[cfg(not(feature = "__unstable-op-trace"))]
pub(crate) use off::*;

#[cfg(feature = "__unstable-op-trace")]
mod on {
    use std::sync::{Arc, Mutex, PoisonError};

    /// The request header that asks for a trace (any value).
    pub(crate) const REQUEST: &str = "phdb-trace";
    /// The reply header that carries the trace.
    pub(crate) const REPLY: &str = "phdb-trace-tree";
    /// The most stamps one hop keeps.
    pub(crate) const MAX_STAMPS: usize = 64;
    /// The most calls one hop keeps.
    pub(crate) const MAX_CALLS: usize = 16;

    /// One hop's stamps and calls.
    #[derive(Debug, Default)]
    pub(crate) struct Buf {
        stamps: Vec<(&'static str, u64)>,
        calls: Vec<CallRecord>,
        dropped: u32,
    }

    #[derive(Debug)]
    struct CallRecord {
        to: String,
        t0: u64,
        t1: u64,
        reply: Option<serde_json::Value>,
    }

    /// A traced request's buffer, shared by the tasks it spawns.
    pub(crate) type Handle = Option<Arc<Mutex<Buf>>>;

    tokio::task_local! {
        static CURRENT: Arc<Mutex<Buf>>;
    }

    /// `CLOCK_MONOTONIC`, in ns.
    #[cfg(unix)]
    pub(crate) fn now() -> u64 {
        use nix::time::{ClockId, clock_gettime};
        clock_gettime(ClockId::CLOCK_MONOTONIC).map_or(0, |t| {
            u64::try_from(t.tv_sec()).unwrap_or(0) * 1_000_000_000
                + u64::try_from(t.tv_nsec()).unwrap_or(0)
        })
    }

    /// The wall clock, in ns, where there's no `CLOCK_MONOTONIC` to read.
    #[cfg(not(unix))]
    pub(crate) fn now() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
    }

    fn with(f: impl FnOnce(&mut Buf)) {
        let _ = CURRENT.try_with(|b| f(&mut b.lock().unwrap_or_else(PoisonError::into_inner)));
    }

    /// Stamps `stage` now, if this task serves a traced request.
    pub(crate) fn stamp(stage: &'static str) {
        with(|b| {
            if b.stamps.len() < MAX_STAMPS {
                b.stamps.push((stage, now()));
            } else {
                b.dropped += 1;
            }
        });
    }

    /// This task's trace, to carry into a task it spawns or a blocking call.
    pub(crate) fn current() -> Handle {
        CURRENT.try_with(Arc::clone).ok()
    }

    /// Stamps `stage` now into `h` (from a thread outside the request's task).
    pub(crate) fn stamp_in(h: &Handle, stage: &'static str) {
        if let Some(h) = h {
            let mut b = h.lock().unwrap_or_else(PoisonError::into_inner);
            if b.stamps.len() < MAX_STAMPS {
                b.stamps.push((stage, now()));
            } else {
                b.dropped += 1;
            }
        }
    }

    /// `fut` under trace `h`.
    pub(crate) async fn scoped<F: Future>(h: Handle, fut: F) -> F::Output {
        match h {
            Some(h) => CURRENT.scope(h, fut).await,
            None => fut.await,
        }
    }

    /// `tokio::spawn`, carrying this task's trace into the new task.
    pub(crate) fn spawn<F>(fut: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        tokio::spawn(scoped(current(), fut))
    }

    /// Asks the callee of `req` for a trace too, if this task's request is traced.
    pub(crate) fn mark<T>(req: &mut tonic::Request<T>) {
        if CURRENT.try_with(|_| ()).is_ok() {
            req.metadata_mut()
                .insert(REQUEST, tonic::metadata::MetadataValue::from_static("1"));
        }
    }

    /// A call to another node, from its start.
    #[derive(Debug)]
    pub(crate) struct Call {
        t0: u64,
        on: bool,
    }

    impl Call {
        pub(crate) fn start() -> Self {
            let on = CURRENT.try_with(|_| ()).is_ok();
            Self {
                t0: if on { now() } else { 0 },
                on,
            }
        }

        /// The call to `to` ended, its reply's metadata `md` (the callee's trace, if any).
        pub(crate) fn end(self, to: &str, md: Option<&tonic::metadata::MetadataMap>) {
            if !self.on {
                return;
            }
            let t1 = now();
            let reply = md
                .and_then(|m| m.get(REPLY))
                .and_then(|v| v.to_str().ok())
                .and_then(|s| serde_json::from_str(s).ok());
            with(|b| {
                if b.calls.len() < MAX_CALLS {
                    b.calls.push(CallRecord {
                        to: to.to_owned(),
                        t0: self.t0,
                        t1,
                        reply,
                    });
                } else {
                    b.dropped += 1;
                }
            });
        }
    }

    fn encode(node: &str, b: &Buf) -> String {
        let calls: Vec<serde_json::Value> = b
            .calls
            .iter()
            .map(|c| serde_json::json!({"to": c.to, "t0": c.t0, "t1": c.t1, "r": c.reply}))
            .collect();
        serde_json::json!({
            "n": node,
            "s": b.stamps.iter().map(|(s, t)| serde_json::json!([s, t])).collect::<Vec<_>>(),
            "c": calls,
            "x": b.dropped,
        })
        .to_string()
    }

    /// The outermost middleware: a request with [`REQUEST`] runs under a trace, and its
    /// reply carries it ([`REPLY`]). `node`: this node's id.
    pub(crate) async fn layer(
        axum::extract::State(node): axum::extract::State<Arc<str>>,
        req: axum::extract::Request,
        next: axum::middleware::Next,
    ) -> axum::response::Response {
        if !req.headers().contains_key(REQUEST) {
            return next.run(req).await;
        }
        let buf = Arc::new(Mutex::new(Buf::default()));
        buf.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .stamps
            .push(("in", now()));
        let mut resp = CURRENT.scope(Arc::clone(&buf), next.run(req)).await;
        let text = {
            let mut b = buf.lock().unwrap_or_else(PoisonError::into_inner);
            b.stamps.push(("out", now()));
            encode(&node, &b)
        };
        if let Ok(v) = axum::http::HeaderValue::from_str(&text) {
            resp.headers_mut().insert(REPLY, v);
        }
        resp
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn a_hops_stamps_and_calls_are_bounded_and_counted() {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let buf = Arc::new(Mutex::new(Buf::default()));
            rt.block_on(CURRENT.scope(Arc::clone(&buf), async {
                for _ in 0..MAX_STAMPS + 3 {
                    stamp("s");
                }
                for _ in 0..MAX_CALLS + 2 {
                    Call::start().end("x", None);
                }
            }));
            let b = buf.lock().unwrap();
            assert_eq!(
                (b.stamps.len(), b.calls.len(), b.dropped),
                (MAX_STAMPS, MAX_CALLS, 5)
            );
        }

        #[test]
        fn an_untraced_task_stamps_nothing_and_marks_nothing() {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                stamp("s");
                assert!(current().is_none());
                let mut req = tonic::Request::new(());
                mark(&mut req);
                assert!(req.metadata().get(REQUEST).is_none());
            });
        }

        #[test]
        fn a_spawned_task_and_a_callees_reply_land_in_the_callers_trace() {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let buf = Arc::new(Mutex::new(Buf::default()));
            rt.block_on(CURRENT.scope(Arc::clone(&buf), async {
                let mut req = tonic::Request::new(());
                mark(&mut req);
                assert!(req.metadata().get(REQUEST).is_some());
                spawn(async { stamp("spawned") }).await.unwrap();
                let mut md = tonic::metadata::MetadataMap::new();
                md.insert(
                    REPLY,
                    r#"{"n":"b","s":[["in",1],["out",2]],"c":[],"x":0}"#
                        .parse()
                        .unwrap(),
                );
                Call::start().end("b:1", Some(&md));
            }));
            let text = encode("a", &buf.lock().unwrap());
            let v: serde_json::Value = serde_json::from_str(&text).unwrap();
            assert_eq!(v["n"], "a");
            assert_eq!(v["s"][0][0], "spawned");
            assert_eq!(v["c"][0]["to"], "b:1");
            assert_eq!(v["c"][0]["r"]["n"], "b");
            assert!(v["c"][0]["t1"].as_u64() >= v["c"][0]["t0"].as_u64());
        }
    }
}

#[cfg(not(feature = "__unstable-op-trace"))]
mod off {
    //! Without the feature: every stamp site compiles to nothing.

    /// No trace.
    #[derive(Debug, Clone, Copy)]
    pub(crate) struct Handle;

    #[inline(always)]
    pub(crate) fn stamp(_: &'static str) {}

    #[inline(always)]
    pub(crate) fn current() -> Handle {
        Handle
    }

    #[inline(always)]
    pub(crate) fn stamp_in(_: &Handle, _: &'static str) {}

    #[inline(always)]
    pub(crate) fn spawn<F>(fut: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        tokio::spawn(fut)
    }

    #[inline(always)]
    pub(crate) fn mark<T>(_: &mut tonic::Request<T>) {}

    /// No call record.
    #[derive(Debug)]
    pub(crate) struct Call;

    impl Call {
        #[inline(always)]
        pub(crate) fn start() -> Self {
            Self
        }

        #[inline(always)]
        pub(crate) fn end(self, _: &str, _: Option<&tonic::metadata::MetadataMap>) {}
    }
}

//! The parts of `tokio::time` used by the GATT checks, for browsers.
use std::future::Future;
use std::ops::Add;
use std::time::Duration;

use futures::future::{select, Either};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_name = setTimeout)]
    fn set_timeout(callback: &js_sys::Function, millis: f64);
}

pub async fn sleep(duration: Duration) {
    let promise = js_sys::Promise::new(&mut |resolve, _reject| {
        set_timeout(resolve.unchecked_ref(), duration.as_secs_f64() * 1000.0);
    });
    let _ = JsFuture::from(promise).await;
}

pub async fn timeout<T>(duration: Duration, future: impl Future<Output = T>) -> Result<T, ()> {
    let future = std::pin::pin!(future);
    let sleep = std::pin::pin!(sleep(duration));
    match select(future, sleep).await {
        Either::Left((value, _)) => Ok(value),
        Either::Right(_) => Err(()),
    }
}

#[derive(Clone, Copy)]
pub struct Instant(Duration);

impl Instant {
    pub fn now() -> Self {
        Self(Duration::from_secs_f64(js_sys::Date::now() / 1000.0))
    }

    pub fn elapsed(&self) -> Duration {
        Self::now().saturating_duration_since(*self)
    }

    pub fn saturating_duration_since(&self, earlier: Self) -> Duration {
        self.0.saturating_sub(earlier.0)
    }
}

impl Add<Duration> for Instant {
    type Output = Self;

    fn add(self, duration: Duration) -> Self {
        Self(self.0 + duration)
    }
}

//! Remote control over NATS: the subjects `wake` and `hibernate`.
//!
//! The payload is ignored. A request, as opposed to a plain message, is answered
//! with the resulting mode.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::bail;
use async_nats::{Client, ConnectOptions, Event, Message, ServerAddr};
use futures_util::StreamExt;

use crate::power::{Mode, Power};

const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(30);

/// Obeys messages until the server stops. The NATS server may start later or
/// disappear for a while; the client reconnects and subscribes again by itself.
pub async fn listen(server: ServerAddr, power: Power) -> anyhow::Result<()> {
    let client = options().connect(server).await?;
    let mut wake = client.subscribe("wake").await?;
    let mut hibernate = client.subscribe("hibernate").await?;
    loop {
        // If both are waiting, `wake` is handled last and wins: staying awake by
        // mistake does less harm than sleeping by mistake.
        let (message, mode) = tokio::select! {
            biased;
            Some(message) = hibernate.next() => (message, Mode::Hibernating),
            Some(message) = wake.next() => (message, Mode::Active),
            else => bail!("the NATS client closed"),
        };
        if power.set(mode) {
            tracing::info!(?mode, "changed by a NATS message");
        }
        answer(&client, message, mode).await;
    }
}

async fn answer(client: &Client, message: Message, mode: Mode) {
    let Some(reply) = message.reply else { return };
    let text = match mode {
        Mode::Active => "active",
        Mode::Hibernating => "hibernating",
    };
    if let Err(error) = client.publish(reply, text.into()).await {
        tracing::warn!(%error, "could not answer a NATS request");
    }
}

fn options() -> ConnectOptions {
    let reported = Arc::new(AtomicBool::new(false));
    ConnectOptions::new()
        .name("open-ov-interface")
        .retry_on_initial_connect()
        .reconnect_delay_callback(reconnect_delay)
        .event_callback(move |event| {
            let reported = reported.clone();
            async move { log(&event, &reported) }
        })
}

/// Reports a problem once, not again on every attempt to reconnect.
fn log(event: &Event, reported: &AtomicBool) {
    match event {
        Event::Connected => {
            reported.store(false, Ordering::Relaxed);
            tracing::info!("connected to NATS; listening for wake and hibernate");
        }
        problem => {
            if !reported.swap(true, Ordering::Relaxed) {
                tracing::warn!(%problem, "NATS is not available; retrying in the background");
            }
        }
    }
}

fn reconnect_delay(attempts: usize) -> Duration {
    let exponent = u32::try_from(attempts.saturating_sub(1)).unwrap_or(u32::MAX);
    match attempts {
        0 | 1 => Duration::ZERO,
        _ => Duration::from_millis(100)
            .saturating_mul(2u32.saturating_pow(exponent))
            .min(MAX_RECONNECT_DELAY),
    }
}

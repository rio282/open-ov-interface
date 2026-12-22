use std::{
    net::{IpAddr, SocketAddr},
    path::Path,
};

use anyhow::Context;
use clap::Parser;
use jiff::Timestamp;
use rust_api::{
    builder::{self, Paths},
    config::Config,
    http::{self, AppState},
    nats,
    power::Power,
    realtime::Realtime,
    refresh,
    store::Store,
};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

/// Departure API for Dutch public transport, with an optional web page.
#[derive(Debug, Parser)]
#[command(version)]
struct Cli {
    /// Fetch a newer timetable if there is one and rebuild the database first
    #[arg(long)]
    build: bool,
    /// Serve the web page at /
    #[arg(long)]
    web: bool,
    /// With --build, download a fresh timetable even if the local one is current
    #[arg(long)]
    force_download: bool,
    /// Address to listen on
    #[arg(long, default_value = "0.0.0.0")]
    host: IpAddr,
    /// Port to listen on
    #[arg(long, default_value_t = 8001)]
    port: u16,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Before anything reads the environment. Real variables win over the file.
    match dotenvy::dotenv() {
        Err(error) if !error.not_found() => return Err(error).context("cannot read .env"),
        _ => {}
    }
    let cli = Cli::parse();
    let config = Config::from_env()?;
    init_logging(config.json_logs);

    if cli.build {
        let paths = Paths::in_dir(&config.data_dir);
        builder::download(&paths.archive, &config.builder, cli.force_download).await?;
        let settings = config.builder.clone();
        tokio::task::spawn_blocking(move || builder::build(&paths, &settings)).await??;
    }

    let store = Store::open(&config.database(), &config.queries)?;
    let paths = Paths::in_dir(&config.data_dir);
    if config.refresh.is_none() {
        warn_if_outdated(&paths.archive);
    }
    let realtime = Realtime::new(config.realtime);
    let listener = TcpListener::bind(SocketAddr::new(cli.host, cli.port))
        .await
        .with_context(|| format!("cannot listen on {}:{}", cli.host, cli.port))?;
    let power = Power::default();
    tokio::spawn({
        let (realtime, power) = (realtime.clone(), power.clone());
        async move {
            if let Err(error) = realtime.poll(power).await {
                tracing::error!(%error, "live updates are off: cannot create the HTTP client");
            }
        }
    });
    if let Some(settings) = config.refresh {
        let (store, power) = (store.clone(), power.clone());
        tokio::spawn(refresh::run(
            store,
            paths,
            settings.builder,
            settings.schedule,
            power,
        ));
    }
    if let Some(server) = config.nats {
        tokio::spawn(store.clone().release_on_hibernate(power.clone()));
        let power = power.clone();
        tokio::spawn(async move {
            if let Err(error) = nats::listen(server, power).await {
                tracing::error!(%error, "wake and hibernate are off");
            }
        });
    }
    let app = http::router(AppState {
        store,
        realtime,
        power,
        web_enabled: cli.web,
        clock: Timestamp::now,
    });
    tracing::info!(address = %listener.local_addr()?, web = cli.web, "listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    tracing::info!("stopped");
    Ok(())
}

/// Live updates refer to trips of the current timetable, so an old one slowly
/// loses them without any visible error.
fn warn_if_outdated(archive: &Path) {
    let age = std::fs::metadata(archive)
        .and_then(|metadata| metadata.modified())
        .ok()
        .and_then(|modified| modified.elapsed().ok());
    let days = age.map_or(0, |age| age.as_secs() / 86_400);
    if days >= 3 {
        tracing::warn!(
            days,
            "the timetable is old, so many live updates will not match; run with --build"
        );
    }
}

fn init_logging(json: bool) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,async_nats=warn"));
    let logs = tracing_subscriber::fmt().with_env_filter(filter);
    if json {
        logs.json().init()
    } else {
        logs.init()
    }
}

/// Resolves on Ctrl+C, or on SIGTERM as sent by systemd and Docker.
async fn shutdown_signal() {
    let interrupt = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::error!(%error, "cannot listen for Ctrl+C");
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut stream) => {
                stream.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {}
        () = terminate => {}
    }
}

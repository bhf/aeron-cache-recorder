use std::io::IsTerminal;
use std::path::PathBuf;
use std::time::Duration;

use aeron_cache_recorder::api::{self, ApiDoc};
use aeron_cache_recorder::config::{self, Config};
use aeron_cache_recorder::model::{Origin, RecordingSpec};
use aeron_cache_recorder::recorder::{Recorder, RecordingState};
use aeron_cache_recorder::store::Store;
use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use tokio::signal::unix::{signal, SignalKind};
use tracing_subscriber::EnvFilter;
use utoipa::OpenApi;

/// Record the live updates of Aeron caches into Postgres.
///
/// The database is set by the DATABASE_URL environment variable, and logging by RUST_LOG.
#[derive(Parser)]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the REST API, resuming earlier recordings and starting those in the config file.
    Serve {
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Make one recording, until interrupted.
    Run {
        /// YAML file describing the recording.
        #[arg(long)]
        spec: PathBuf,
    },
    /// Print the OpenAPI document of the REST API.
    Openapi {
        #[arg(long, value_enum, default_value_t = Format::Yaml)]
        format: Format,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Format {
    Yaml,
    Json,
}

/// How long `serve` waits for a previous instance to finish, for example during a rolling update.
const LOCK_PATIENCE: Duration = Duration::from_secs(30);

#[tokio::main]
async fn main() -> Result<()> {
    let command = Cli::parse().command;
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,sqlx=warn"));
    // Logs go to stderr, as `run` and `openapi` print results.
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(std::io::stderr().is_terminal())
        .with_writer(std::io::stderr)
        .init();
    match command {
        Command::Serve { config } => serve(config).await,
        Command::Run { spec } => run(spec).await,
        Command::Openapi { format } => {
            let doc = ApiDoc::openapi();
            println!(
                "{}",
                match format {
                    Format::Yaml => doc.to_yaml()?,
                    Format::Json => doc.to_pretty_json()?,
                }
            );
            Ok(())
        }
    }
}

async fn connect(max_connections: u32) -> Result<Store> {
    let url = std::env::var("DATABASE_URL").context("DATABASE_URL is not set")?;
    Store::connect(&url, max_connections).await
}

async fn serve(config: Option<PathBuf>) -> Result<()> {
    let config: Config = config
        .map(|path| config::load(&path))
        .transpose()?
        .unwrap_or_default();
    let store = connect(config.database.max_connections).await?;
    let lock = store.lock(LOCK_PATIENCE).await?;
    let addr = &config.server.rest_addr;
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("listening on {addr}"))?;

    let recorder = Recorder::new(store);
    recorder.resume().await?;
    recorder.create_configured(&config.recordings).await?;
    tracing::info!(addr, "serving");

    let app = api::router(recorder.clone());
    let mut terminate = signal(SignalKind::terminate())?;
    let result = tokio::select! {
        r = axum::serve(listener, app) => r.context("serving the REST API"),
        _ = tokio::signal::ctrl_c() => Ok(()),
        _ = terminate.recv() => Ok(()),
        () = lock.hold() => Err(anyhow::anyhow!("another aeron-cache-recorder has taken over this database")),
    };
    tracing::info!("shutting down");
    recorder.shutdown().await;
    result
}

async fn run(spec: PathBuf) -> Result<()> {
    let spec: RecordingSpec = config::load(&spec)?;
    let recorder = Recorder::new(connect(2).await?);
    let mut terminate = signal(SignalKind::terminate())?;
    let id = recorder.create(&spec, Origin::Cli).await?.recording.id;
    tracing::info!(recording = %id, "recording, press Ctrl-C to stop");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
        () = recorder.ended(id) => bail!("recording {id} was deleted"),
    }
    let info = recorder.stop(id).await?;
    println!("{}", serde_json::to_string_pretty(&info)?);
    if info.state != RecordingState::Stopped {
        bail!("some events could not be stored in time");
    }
    Ok(())
}

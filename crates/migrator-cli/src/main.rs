use std::path::PathBuf;

use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use migrator_app::{load_env_files, resolve_config_path, App, AppCommand, AppContext};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(name = "migrator", version, about = "Rust parity scaffold for the migrator")]
struct Cli {
    #[arg(long, global = true, env = "MIGRATOR_CONFIG")]
    config: Option<PathBuf>,

    #[arg(long, global = true, env = "MIGRATOR_CONNECTIONS")]
    connections: Option<PathBuf>,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    Init,
    Plan,
    Precheck,
    Prepare,
    Run,
    RunTable(TableArgs),
    Resume,
    Validate,
    Status(StatusArgs),
    Export(ExportArgs),
    Import(ExportArgs),
    Cdc(CdcArgs),
    Cutover(DestructiveArgs),
    Rollback(DestructiveArgs),
}

#[derive(Debug, Args)]
struct TableArgs {
    #[arg(long)]
    table: String,
}

#[derive(Debug, Args)]
struct StatusArgs {
    #[arg(long, default_value_t = false)]
    watch: bool,
}

#[derive(Debug, Args)]
struct ExportArgs {
    #[arg(long)]
    export_dir: PathBuf,
}

#[derive(Debug, Args)]
struct CdcArgs {
    #[arg(long)]
    events: PathBuf,
}

#[derive(Debug, Args)]
struct DestructiveArgs {
    #[arg(long, default_value_t = false)]
    allow_destructive: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = load_env_files();
    init_tracing();

    let cli = Cli::parse();
    let context = AppContext {
        config_path: resolve_config_path(cli.config),
        connections_path: cli.connections,
    };
    let command = cli.command.unwrap_or(Command::Init);

    let output = App::default().run(context, command.into()).await?;
    println!("{output}");

    Ok(())
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).without_time().init();
}

impl From<Command> for AppCommand {
    fn from(value: Command) -> Self {
        match value {
            Command::Init => AppCommand::Init,
            Command::Plan => AppCommand::Plan,
            Command::Precheck => AppCommand::Precheck,
            Command::Prepare => AppCommand::Prepare,
            Command::Run => AppCommand::Run,
            Command::RunTable(args) => AppCommand::RunTable { table: args.table },
            Command::Resume => AppCommand::Resume,
            Command::Validate => AppCommand::Validate,
            Command::Status(args) => AppCommand::Status { watch: args.watch },
            Command::Export(args) => AppCommand::Export {
                export_dir: args.export_dir,
            },
            Command::Import(args) => AppCommand::Import {
                export_dir: args.export_dir,
            },
            Command::Cdc(args) => AppCommand::Cdc { events: args.events },
            Command::Cutover(args) => AppCommand::Cutover {
                allow_destructive: args.allow_destructive,
            },
            Command::Rollback(args) => AppCommand::Rollback {
                allow_destructive: args.allow_destructive,
            },
        }
    }
}
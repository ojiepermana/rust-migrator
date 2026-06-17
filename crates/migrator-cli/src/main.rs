use std::path::PathBuf;

use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use migrator_app::{bootstrap, load_env_files, App, AppCommand};
use migrator_observability::{format_operator_error, init_tracing, mask_secrets};

#[derive(Debug, Parser)]
#[command(name = "migrator", version, about = "MySQL -> PostgreSQL migration runner")]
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
async fn main() {
    let exit_code = match try_main().await {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("{}", format_operator_error(&error));
            1
        }
    };

    if exit_code != 0 {
        std::process::exit(exit_code);
    }
}

async fn try_main() -> Result<()> {
    let _ = load_env_files();
    init_tracing();

    let cli = Cli::parse();
    let operator = bootstrap(cli.config, cli.connections);
    tracing::info!(
        run_id = %operator.run_id,
        connection_source = %operator.connection_source.label(),
        "{}",
        operator.summary()
    );
    let context = operator.app_context();
    let command = cli.command.unwrap_or(Command::Init);

    let output = App::default().run(context, command.into()).await?;
    println!("{}", render_output(&output));

    Ok(())
}

/// Render command output for the operator, masking any secret a command may have
/// inadvertently included. Defense-in-depth at the success boundary, mirroring
/// the masking already applied to the error path, so a DSN, password, or token
/// can never reach stdout.
fn render_output(output: &str) -> String {
    mask_secrets(output)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_smoke_parses_primary_command_surface() {
        let cases = [
            vec!["migrator"],
            vec!["migrator", "init"],
            vec!["migrator", "plan"],
            vec!["migrator", "precheck"],
            vec!["migrator", "prepare"],
            vec!["migrator", "run"],
            vec!["migrator", "run-table", "--table", "users"],
            vec!["migrator", "resume"],
            vec!["migrator", "validate"],
            vec!["migrator", "status", "--watch"],
            vec!["migrator", "export", "--export-dir", "./tmp/export"],
            vec!["migrator", "import", "--export-dir", "./tmp/export"],
            vec!["migrator", "cdc", "--events", "./tmp/events.jsonl"],
            vec!["migrator", "cutover", "--allow-destructive"],
            vec!["migrator", "rollback", "--allow-destructive"],
            vec![
                "migrator",
                "--config",
                "./migration.yaml",
                "--connections",
                "./connection.yaml",
                "plan",
            ],
        ];

        for case in cases {
            assert!(
                Cli::try_parse_from(case.clone()).is_ok(),
                "failed to parse {:?}",
                case
            );
        }
    }

    #[test]
    fn render_output_masks_secrets_in_command_output() {
        let raw = "precheck scaffold: postgres=postgres://user:pass@db/app | token=abc123";

        let rendered = render_output(raw);

        assert!(rendered.contains("postgres://***:***@db/app"));
        assert!(!rendered.contains("user:pass"));
        assert!(rendered.contains("token=***"));
        assert!(!rendered.contains("abc123"));
    }

    #[test]
    fn status_watch_flag_maps_to_app_command() {
        let cli = Cli::try_parse_from(["migrator", "status", "--watch"]).expect("status args should parse");

        match AppCommand::from(cli.command.expect("command should be present")) {
            AppCommand::Status { watch } => assert!(watch),
            other => panic!("unexpected command mapping: {other:?}"),
        }
    }
}
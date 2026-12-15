#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::{path::PathBuf, process::Command};

use anyhow::{Context, Result, bail};
use clap::Args;
use serde_json::Value;
use xshell::{Shell, cmd};

const KNOWN_EXAMPLES: &[&str] = &["clickhouse", "bigquery", "ducklake", "snowflake"];

/// Finds the requested binary in Cargo's build messages without assuming a
/// target directory or executable suffix.
fn example_executable(messages: &str, name: &str) -> Result<PathBuf> {
    for line in messages.lines() {
        let message: Value =
            serde_json::from_str(line).context("Failed to parse Cargo build output")?;
        if message["reason"] != "compiler-artifact"
            || message["target"]["name"] != name
            || !message["target"]["kind"]
                .as_array()
                .is_some_and(|kinds| kinds.iter().any(|kind| kind == "bin"))
        {
            continue;
        }

        if let Some(executable) = message["executable"].as_str() {
            return Ok(PathBuf::from(executable));
        }
    }

    bail!("Cargo did not report an executable for example '{name}'")
}

#[derive(Args)]
pub(crate) struct ExampleArgs {
    /// Choose clickhouse, bigquery, ducklake or snowflake, followed by its
    /// options.
    #[arg(value_name = "EXAMPLE", required = true, trailing_var_arg = true)]
    args: Vec<String>,
}

impl ExampleArgs {
    pub(crate) fn run(self) -> Result<()> {
        let (name, args) = self.args.split_first().context("Missing example name")?;

        if !KNOWN_EXAMPLES.contains(&name.as_str()) {
            bail!("Unknown example '{name}'. Available: {}", KNOWN_EXAMPLES.join(", "));
        }

        let sh = Shell::new()?;
        // Running through Cargo can expose secret arguments in build output.
        let messages =
            cmd!(sh, "cargo build --locked --bin {name} -p etl-examples --features {name}")
                .arg("--message-format=json-render-diagnostics")
                .read()?;
        let executable = example_executable(&messages, name)?;
        let mut command = Command::new(executable);
        command.args(args);

        // Let Ctrl+C reach the example and preserve its shutdown status.
        #[cfg(unix)]
        return Err(command.exec()).context("Failed to run example");

        #[cfg(not(unix))]
        {
            let status = command.status().context("Failed to run example")?;
            if !status.success() {
                bail!("Example exited with {status}");
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    //! The runner handles its own help until an example name is given.

    use clap::{Parser, error::ErrorKind};

    use crate::{Args, Command};

    #[test]
    fn help_after_example_name_reaches_the_binary() {
        let help = Args::try_parse_from(["xtask", "example", "--help"]).err().unwrap();
        assert_eq!(help.kind(), ErrorKind::DisplayHelp);

        let parsed = Args::try_parse_from(["xtask", "example", "clickhouse", "--help"]).unwrap();
        let Command::Example(example) = parsed.command else {
            panic!("expected the example command");
        };
        assert_eq!(example.args, ["clickhouse", "--help"]);
    }
}

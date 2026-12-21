//! Binary entry point (sqlite feature required for CLI commands).
#[cfg(feature = "sqlite")]
use kogwistar_agent::cli;

#[cfg(feature = "sqlite")]
fn main() {
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let command = match cli::parse_command(&arguments) {
        Ok(command) => command,
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(2);
        }
    };
    match cli::run(&command) {
        Ok(status) => std::process::exit(status),
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(1);
        }
    }
}

#[cfg(not(feature = "sqlite"))]
fn main() {
    eprintln!("kogwistar-agent binary requires the sqlite feature");
    std::process::exit(1);
}

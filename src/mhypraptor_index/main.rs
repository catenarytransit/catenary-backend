use anyhow::{Result, ensure};
use std::path::PathBuf;

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).map(PathBuf::from).collect();
    ensure!(args.len() == 2, "usage: mhypraptor-index TIMETABLE OUTPUT");
    catenary::routing_common::mhypraptor::build_for_timetable(&args[0], &args[1])
}

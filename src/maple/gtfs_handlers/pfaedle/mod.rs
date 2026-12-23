// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Removal of the attribution is not allowed, as covered under the AGPL license

use std::error::Error;
use std::process::Stdio;
use tokio::process::Command;

pub(crate) mod profiles;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PfaedleEngine {
    Brosi,
    Rust,
}

pub(crate) struct PfaedleProfile {
    pub engine: PfaedleEngine,
    pub osm_path: &'static str,
    pub modes: &'static [&'static str],
    pub drop_shapes: bool,
    pub write_colours: bool,
}

// The same profile is used for command construction and execution, allowing
// command-line tests without installing either Pfaedle implementation.
fn command_for(gtfs_path: &str, profile: &PfaedleProfile) -> Command {
    let mut command = match profile.engine {
        PfaedleEngine::Brosi => {
            let mut command = Command::new("pfaedle");
            command
                .arg("--input")
                .arg(gtfs_path)
                .arg("--osm-file")
                .arg(profile.osm_path)
                .arg("--inplace");
            if profile.drop_shapes {
                // Brosi declares --drop-shapes as taking an argument in getopt_long;
                // -D is the equivalent flag without an argument.
                command.arg("-D");
            }
            if profile.write_colours {
                command.arg("--write-colors");
            }
            command
        }
        PfaedleEngine::Rust => {
            let mut command = Command::new("pfaedle-rs");
            command
                .arg("--gtfs-dir")
                .arg(gtfs_path)
                .arg("--osm-file")
                .arg(profile.osm_path);
            if profile.drop_shapes {
                command.arg("--wipe-shapes");
            }
            command.arg("--low-priority");
            if profile.write_colours {
                command.arg("--write-colours");
            }
            command
        }
    };
    if !profile.modes.is_empty() {
        command.arg("--mots").arg(profile.modes.join(","));
    }
    command.stdout(Stdio::inherit()).stderr(Stdio::inherit());
    command
}

pub(crate) async fn run(
    gtfs_path: &str,
    profile: &PfaedleProfile,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    if skip_pfaedle() {
        let executable = match profile.engine {
            PfaedleEngine::Brosi => "pfaedle",
            PfaedleEngine::Rust => "pfaedle-rs",
        };
        println!("SKIP_PFAEDLE: skipping {executable} for {gtfs_path}");
        return Ok(());
    }

    let mut child = command_for(gtfs_path, profile).spawn()?;
    println!("ran pfaedle for {}", gtfs_path);
    let status = child.wait().await?;
    if !status.success() {
        let executable = match profile.engine {
            PfaedleEngine::Brosi => "Patrick Brosi's Pfaedle",
            PfaedleEngine::Rust => "pfaedle-rs",
        };
        return Err(format!("{executable} exited with status: {status}").into());
    }
    Ok(())
}

// Benchmark environments can skip both engines without requiring the binaries
// or OSM extracts. Other GTFS preprocessing and ingestion still runs.
fn pfaedle_skip_enabled(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

fn skip_pfaedle() -> bool {
    std::env::var("SKIP_PFAEDLE").is_ok_and(|value| pfaedle_skip_enabled(&value))
}

#[cfg(test)]
mod skip_pfaedle_tests {
    use super::pfaedle_skip_enabled;

    #[test]
    fn accepted_skip_pfaedle_environment_values() {
        for enabled in ["1", "true", "TRUE", " yes ", "On"] {
            assert!(
                pfaedle_skip_enabled(enabled),
                "{enabled} must enable the skip"
            );
        }
        for disabled in ["", "0", "false", "FALSE", "no", "off", "unrelated"] {
            assert!(
                !pfaedle_skip_enabled(disabled),
                "{disabled} must not enable the skip"
            );
        }
    }
}

#[cfg(test)]
mod command_tests {
    use super::{command_for, profiles};

    #[test]
    fn brosi_preserves_shapes_and_passes_rail_mode() {
        let command = command_for("feed", &profiles::EUROPE_RAIL_RAIL_BROSI_KEEP_COLOURS);
        let command = command.as_std();
        assert_eq!(command.get_program(), "pfaedle");
        assert_eq!(
            command
                .get_args()
                .map(|arg| arg.to_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "--input",
                "feed",
                "--osm-file",
                "./railonly-europe-latest.osm.pbf",
                "--inplace",
                "--write-colors",
                "--mots",
                "rail",
            ]
        );
    }

    #[test]
    fn brosi_regenerates_catalina_ferry_shapes() {
        let command = command_for("feed", &profiles::CATALINA_FERRY_BROSI_REPLACE);
        let command = command.as_std();
        assert_eq!(command.get_program(), "pfaedle");
        assert_eq!(
            command
                .get_args()
                .map(|arg| arg.to_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "--input",
                "feed",
                "--osm-file",
                "./catalina-ferry.osm.pbf",
                "--inplace",
                "-D",
                "--mots",
                "ferry",
            ]
        );
    }

    #[test]
    fn rust_replaces_shapes_without_a_modes_filter() {
        let command = command_for("feed", &profiles::NORTH_AMERICA_RAIL_RS_REPLACE);
        let command = command.as_std();
        assert_eq!(command.get_program(), "pfaedle-rs");
        assert_eq!(
            command
                .get_args()
                .map(|arg| arg.to_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "--gtfs-dir",
                "feed",
                "--osm-file",
                "./railonly-north-america-latest.osm.pbf",
                "--wipe-shapes",
                "--low-priority",
            ]
        );
    }

    #[test]
    fn rust_preserves_mode_order_and_colour_spelling() {
        let command = command_for(
            "feed",
            &profiles::GERMANY_BUS_COACH_TROLLEYBUS_FERRY_RS_REPLACE_COLOURS,
        );
        let command = command.as_std();
        assert_eq!(
            command
                .get_args()
                .map(|arg| arg.to_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "--gtfs-dir",
                "feed",
                "--osm-file",
                "./pfaedle-filtered-germany-latest.osm.pbf",
                "--wipe-shapes",
                "--low-priority",
                "--write-colours",
                "--mots",
                "bus,coach,trolleybus,ferry",
            ]
        );
    }
}

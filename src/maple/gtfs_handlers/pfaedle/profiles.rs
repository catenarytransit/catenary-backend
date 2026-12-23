// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Removal of the attribution is not allowed, as covered under the AGPL license

//! Typed, reusable Pfaedle passes. An empty modes list omits --mots.

use super::{PfaedleEngine, PfaedleProfile};

pub(crate) const BRATISLAVA_RS_REPLACE_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./bratislava.osm.pbf",
    modes: &[],
    drop_shapes: true,
    write_colours: true,
};

pub(crate) const CATALINA_FERRY_BROSI_REPLACE: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Brosi,
    osm_path: "./catalina-ferry.osm.pbf",
    modes: &["ferry"],
    drop_shapes: true,
    write_colours: false,
};

pub(crate) const CHINA_RAIL_RS_REPLACE: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./pfaedle-filtered-china-latest-rail-only.osm.pbf",
    modes: &[],
    drop_shapes: true,
    write_colours: false,
};

pub(crate) const EUROPE_RAIL_BROSI_REPLACE_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Brosi,
    osm_path: "./railonly-europe-latest.osm.pbf",
    modes: &[],
    drop_shapes: true,
    write_colours: true,
};

pub(crate) const EUROPE_RAIL_RAIL_BROSI_KEEP_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Brosi,
    osm_path: "./railonly-europe-latest.osm.pbf",
    modes: &["rail"],
    drop_shapes: false,
    write_colours: true,
};

pub(crate) const EUROPE_RAIL_RAIL_RS_REPLACE: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./railonly-europe-latest.osm.pbf",
    modes: &["rail"],
    drop_shapes: true,
    write_colours: false,
};

pub(crate) const EUROPE_RAIL_RAIL_RS_REPLACE_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./railonly-europe-latest.osm.pbf",
    modes: &["rail"],
    drop_shapes: true,
    write_colours: true,
};

pub(crate) const EUROPE_RAIL_RAIL_SUBWAY_TRAM_BROSI_REPLACE_COLOURS: PfaedleProfile =
    PfaedleProfile {
        engine: PfaedleEngine::Brosi,
        osm_path: "./railonly-europe-latest.osm.pbf",
        modes: &["rail", "subway", "tram"],
        drop_shapes: true,
        write_colours: true,
    };

pub(crate) const EUROPE_RAIL_RAIL_SUBWAY_TRAM_RS_REPLACE_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./railonly-europe-latest.osm.pbf",
    modes: &["rail", "subway", "tram"],
    drop_shapes: true,
    write_colours: true,
};

pub(crate) const EUROPE_RAIL_RS_REPLACE_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./railonly-europe-latest.osm.pbf",
    modes: &[],
    drop_shapes: true,
    write_colours: true,
};

pub(crate) const FRANCE_RS_KEEP_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./pfaedle-filtered-france-latest.osm.pbf",
    modes: &[],
    drop_shapes: false,
    write_colours: true,
};

pub(crate) const FRANCE_RS_REPLACE_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./pfaedle-filtered-france-latest.osm.pbf",
    modes: &[],
    drop_shapes: true,
    write_colours: true,
};

pub(crate) const GERMANY_BUS_COACH_TROLLEYBUS_FERRY_RS_REPLACE_COLOURS: PfaedleProfile =
    PfaedleProfile {
        engine: PfaedleEngine::Rust,
        osm_path: "./pfaedle-filtered-germany-latest.osm.pbf",
        modes: &["bus", "coach", "trolleybus", "ferry"],
        drop_shapes: true,
        write_colours: true,
    };

pub(crate) const GERMANY_BUS_COACH_TROLLEYBUS_RS_REPLACE_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./pfaedle-filtered-germany-latest.osm.pbf",
    modes: &["bus", "coach", "trolleybus"],
    drop_shapes: true,
    write_colours: true,
};

pub(crate) const GERMANY_RS_KEEP_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./pfaedle-filtered-germany-latest.osm.pbf",
    modes: &[],
    drop_shapes: false,
    write_colours: true,
};

pub(crate) const GREAT_BRITAIN_RS_REPLACE_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./pfaedle-filtered-great-britain-latest.osm.pbf",
    modes: &[],
    drop_shapes: true,
    write_colours: true,
};

pub(crate) const ILLINOIS_CTA_METRO_RS_REPLACE: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./cta-rail-filtered-illinois-latest.osm.pbf",
    modes: &["metro"],
    drop_shapes: true,
    write_colours: false,
};

pub(crate) const JAPAN_RAIL_RS_REPLACE_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./railway-filtered-japan-latest.osm.pbf",
    modes: &[],
    drop_shapes: true,
    write_colours: true,
};

pub(crate) const NORTH_AMERICA_RAIL_BROSI_KEEP: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Brosi,
    osm_path: "./railonly-north-america-latest.osm.pbf",
    modes: &[],
    drop_shapes: false,
    write_colours: false,
};

pub(crate) const NORTH_AMERICA_RAIL_METRO_RS_REPLACE: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./railonly-north-america-latest.osm.pbf",
    modes: &["metro"],
    drop_shapes: true,
    write_colours: false,
};

pub(crate) const NORTH_AMERICA_RAIL_RAIL_METRO_RS_REPLACE: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./railonly-north-america-latest.osm.pbf",
    modes: &["rail", "metro"],
    drop_shapes: true,
    write_colours: false,
};

pub(crate) const NORTH_AMERICA_RAIL_RAIL_RS_REPLACE: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./railonly-north-america-latest.osm.pbf",
    modes: &["rail"],
    drop_shapes: true,
    write_colours: false,
};

pub(crate) const NORTH_AMERICA_RAIL_RS_REPLACE: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./railonly-north-america-latest.osm.pbf",
    modes: &[],
    drop_shapes: true,
    write_colours: false,
};

pub(crate) const SINGAPORE_BROSI_REPLACE_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Brosi,
    osm_path: "./singapore.osm.pbf",
    modes: &[],
    drop_shapes: true,
    write_colours: true,
};

pub(crate) const SOUTH_KOREA_RS_REPLACE: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./south-korea-latest.osm.pbf",
    modes: &[],
    drop_shapes: true,
    write_colours: false,
};

pub(crate) const SWITZERLAND_LOCAL_LOCAL_MODES_BROSI_KEEP_COLOURS: PfaedleProfile =
    PfaedleProfile {
        engine: PfaedleEngine::Brosi,
        osm_path: "./switzerland-gtfs-pfaedle.osm.pbf",
        modes: &[
            "subway",
            "metro",
            "bus",
            "ferry",
            "cablecar",
            "funicular",
            "coach",
            "trolley",
            "monorail",
            "tram",
        ],
        drop_shapes: false,
        write_colours: true,
    };

pub(crate) const UKRAINE_RS_REPLACE_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./pfaedle-filtered-ukraine-latest.osm.pbf",
    modes: &[],
    drop_shapes: true,
    write_colours: true,
};

pub(crate) const WESTERN_AUSTRALIA_RS_REPLACE_COLOURS: PfaedleProfile = PfaedleProfile {
    engine: PfaedleEngine::Rust,
    osm_path: "./pfaedle-filtered-western-australia-latest.osm.pbf",
    modes: &[],
    drop_shapes: true,
    write_colours: true,
};

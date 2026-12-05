use crate::routing_common::metadata_index::MetadataIndex;
use crate::routing_common::pong;
pub use crate::routing_common::pong::{PongControl, PongObserver};
use crate::routing_common::profile_search::ProfileOptions;
use crate::routing_common::raptor_arrive_by;
use crate::routing_common::raptor_query::{self, Journey, Query, WalkingEndpoint};
use crate::routing_common::realtime_region::RegionRealtimeSnapshot;
use crate::routing_common::routing_regions::RoutingRegionsConfig;
use crate::routing_common::timetable::{LocationIdx, ZeroCopyTimetable};
use crate::routing_common::timetable_mmap::MappedTimetable;
use anyhow::{Context, Result, bail, ensure};
use geo::{Intersects, Point};
use geojson::{GeoJson, Value};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, RwLock},
    time::Instant,
};

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct Coordinates {
    pub lat: f64,
    pub lon: f64,
}

#[derive(Debug, Deserialize)]
pub struct RouterSettings {
    pub data_dir: PathBuf,
    #[serde(default = "default_access")]
    pub access_radius_meters: f64,
    #[serde(default = "default_boardings")]
    pub max_boardings: usize,
    #[serde(default = "default_duration")]
    pub max_duration_seconds: u32,
}
fn default_access() -> f64 {
    1500.0
}
fn default_boardings() -> usize {
    5
}
fn default_duration() -> u32 {
    6 * 60 * 60
}

#[derive(Debug, Deserialize)]
struct StreetManager {
    data_dir: PathBuf,
}
#[derive(Debug, Deserialize)]
struct LocalConfig {
    osm_manager: StreetManager,
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct PlatformStopMeta {
    pub platform_code: String,
    pub route_names: Vec<String>,
}

pub struct TransitRegion {
    pub platform_metadata: Vec<PlatformStopMeta>,
    pub id: String,
    geometry: Vec<geo::Geometry<f64>>,
    countries: Vec<String>,
    pub timetable: MappedTimetable,
    timetable_path: PathBuf,
    /// Immutable, region-wide RAM realtime snapshot. A query pins one Arc
    /// before RAPTOR/PONG scanning; replacement cannot change its view.
    pub realtime: RwLock<Option<Arc<RegionRealtimeSnapshot>>>,
    pub metadata: MetadataIndex,
    pub(crate) lower_bound_topology: crate::routing_common::profile_compact::LowerBoundTopology,
}

#[derive(Clone, Debug, Serialize)]
pub struct RoutingSelection {
    pub transit_region: String,
    pub origin_osr_region: String,
    pub destination_osr_region: String,
}

#[derive(Clone)]
struct StreetRegion {
    id: String,
    geometry: geo::Geometry<f64>,
    area: f64,
}

#[derive(Debug, Serialize)]
pub struct RoutingResponse {
    pub selection: RoutingSelection,
    pub journeys: Vec<Journey>,
    pub raptor_stats: raptor_query::RaptorStats,
}

pub struct Router {
    pub transit: Vec<TransitRegion>,
    streets: Vec<StreetRegion>,
    country_boundaries: Vec<(String, Vec<geo::Geometry<f64>>)>,
    pub settings: RouterSettings,
}

fn polygon_geometries(value: GeoJson) -> Result<Vec<geo::Geometry<f64>>> {
    let geometries = match value {
        GeoJson::Geometry(g) => vec![g],
        GeoJson::Feature(f) => vec![f.geometry.context("GeoJSON feature lacks geometry")?],
        GeoJson::FeatureCollection(c) => c
            .features
            .into_iter()
            .map(|f| f.geometry.context("GeoJSON feature lacks geometry"))
            .collect::<Result<Vec<_>>>()?,
    };
    geometries
        .into_iter()
        .map(|g| {
            ensure!(
                matches!(g.value, Value::Polygon(_) | Value::MultiPolygon(_)),
                "region must consist of Polygon or MultiPolygon"
            );
            let shape: geo::Geometry<f64> = g.try_into()?;
            Ok(shape)
        })
        .collect()
}

fn contains(geometries: &[geo::Geometry<f64>], point: Coordinates) -> bool {
    let p = Point::new(point.lon, point.lat);
    geometries.iter().any(|geometry| geometry.intersects(&p))
}

fn bbox_area(geometry: &geo::Geometry<f64>) -> f64 {
    use geo::BoundingRect;
    geometry
        .bounding_rect()
        .map(|r| r.width() * r.height())
        .unwrap_or(f64::INFINITY)
}

/// Choose the most specific compiled transit region for one coordinate.
/// Do not select a larger region simply because it contains both endpoints.
fn transit_region_for<'a>(
    regions: impl Iterator<Item = (&'a str, &'a [geo::Geometry<f64>])>,
    point: Coordinates,
) -> Option<&'a str> {
    regions
        .filter(|(_, geometries)| contains(geometries, point))
        .min_by(|(id_a, geometry_a), (id_b, geometry_b)| {
            let area = |pieces: &[geo::Geometry<f64>]| pieces.iter().map(bbox_area).sum::<f64>();
            area(geometry_a)
                .total_cmp(&area(geometry_b))
                .then(id_a.cmp(id_b))
        })
        .map(|(id, _)| id)
}

// A country atlas is required for the coastal fallback: even countries without
// a compiled timetable must participate in ownership checks.
const COASTAL_BUFFER_METERS: f64 = 10_000.0;

fn geometry_distance(geometry: &geo::Geometry<f64>, point: Coordinates) -> f64 {
    if geometry.intersects(&Point::new(point.lon, point.lat)) {
        return 0.0;
    }
    match geometry {
        geo::Geometry::Polygon(p) => polygon_distance(p, point),
        geo::Geometry::MultiPolygon(p) => {
            p.0.iter()
                .map(|p| polygon_distance(p, point))
                .fold(f64::INFINITY, f64::min)
        }
        _ => f64::INFINITY,
    }
}

fn polygon_distance(polygon: &geo::Polygon<f64>, point: Coordinates) -> f64 {
    std::iter::once(polygon.exterior())
        .chain(polygon.interiors())
        .flat_map(|ring| ring.lines())
        .map(|line| segment_distance(point, line))
        .fold(f64::INFINITY, f64::min)
}

// Distance to a finite great-circle segment, in meters. Unlike a degree-based
// buffer this remains meaningful at high latitudes and across the date line.
fn segment_distance(point: Coordinates, line: geo::Line<f64>) -> f64 {
    const R: f64 = 6_371_000.0;
    let bearing = |a: Coordinates, b: Coordinates| {
        let dl = (b.lon - a.lon).to_radians();
        let (a, b) = (a.lat.to_radians(), b.lat.to_radians());
        (dl.sin() * b.cos()).atan2(a.cos() * b.sin() - a.sin() * b.cos() * dl.cos())
    };
    let a = Coordinates {
        lat: line.start.y,
        lon: line.start.x,
    };
    let b = Coordinates {
        lat: line.end.y,
        lon: line.end.x,
    };
    let ap = haversine_meters(a.lat, a.lon, point.lat, point.lon) / R;
    let ab = haversine_meters(a.lat, a.lon, b.lat, b.lon) / R;
    let angle = bearing(a, point) - bearing(a, b);
    let along = (ap.sin() * angle.cos()).atan2(ap.cos());
    if ab == 0.0 || along < 0.0 || along > ab {
        return haversine_meters(a.lat, a.lon, point.lat, point.lon)
            .min(haversine_meters(b.lat, b.lon, point.lat, point.lon));
    }
    R * (ap.sin() * angle.sin()).clamp(-1.0, 1.0).asin().abs()
}

fn boundary_distance(geometries: &[geo::Geometry<f64>], point: Coordinates) -> f64 {
    geometries
        .iter()
        .map(|g| geometry_distance(g, point))
        .fold(f64::INFINITY, f64::min)
}

fn coastal_region_for<'a>(
    regions: impl Iterator<Item = (&'a str, &'a [geo::Geometry<f64>], &'a [String])>,
    countries: &[(String, Vec<geo::Geometry<f64>>)],
    point: Coordinates,
) -> Option<&'a str> {
    let mut distances: Vec<_> = countries
        .iter()
        .map(|(code, geometry)| (code, boundary_distance(geometry, point)))
        .filter(|(_, distance)| *distance <= COASTAL_BUFFER_METERS)
        .collect();
    distances.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(b.0)));
    let (country, distance) = distances.first()?;
    // Do not guess at a shared border or an equidistant offshore boundary.
    if distances
        .get(1)
        .is_some_and(|(_, other)| other - distance <= 1.0)
    {
        return None;
    }
    regions
        .filter(|(_, _, codes)| codes.iter().any(|code| code.eq_ignore_ascii_case(country)))
        .map(|(id, geometry, _)| (id, boundary_distance(geometry, point)))
        .filter(|(_, distance)| *distance <= COASTAL_BUFFER_METERS)
        .min_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(b.0)))
        .map(|(id, _)| id)
}

fn require_same_transit_region<'a>(
    origin: Option<&'a str>,
    destination: Option<&'a str>,
) -> Result<&'a str> {
    let origin = origin.context("origin is outside all compiled transit regions")?;
    let destination = destination.context("destination is outside all compiled transit regions")?;
    ensure!(
        origin == destination,
        "origin and destination are in different compiled transit regions: {origin} and {destination}"
    );
    Ok(origin)
}

/// Offline benchmark initialization metrics, never charged to a query.
#[derive(Debug, Serialize)]
pub struct FootpathDominancePreparation {
    pub region: String,
    pub original_edges: usize,
    pub retained_edges: usize,
    pub certificates: usize,
    pub preprocessing_ms: f64,
}

impl Router {
    /// Discover bounded persisted views, never build FILTRA or multi-witness
    /// coverage online. Invalid/missing artifacts leave the full graph intact.
    pub fn prepare_production_filtra(&self, max_views: usize) -> Result<usize> {
        if max_views == 0 { return Ok(0); }
        let now = chrono::Utc::now().timestamp();
        let mut total = 0;
        for region in &self.transit {
            let tt = region.timetable.view()?;
            let candidates = match crate::routing_common::filtra_sidecar::discover(&region.timetable_path,&tt,now) {
                Ok(candidates) => candidates,
                Err(error) => {
                    eprintln!("FILTRA discovery unavailable for {}: {error:#}",region.id);
                    continue;
                }
            };
            if candidates.is_empty() { continue; }
            let fingerprint = region.timetable.content_fingerprint();
            let transports = region.lower_bound_topology.transport_index();
            let prep = transports.precomputed_pruning.get_or_init(
                crate::routing_common::precomputed_pruning::Precomputed::filtra_only);
            let mut loaded = std::collections::HashSet::new();
            for (speed,from,to) in candidates {
                if loaded.len() >= max_views { break; }
                if loaded.contains(&speed) { continue; }
                let result = crate::routing_common::filtra_sidecar::load_for_timetable(
                    &region.timetable_path,&tt,fingerprint,speed,from,to)
                    .and_then(|persisted| prep.prepare(&tt,speed,
                        Some(crate::routing_common::precomputed_pruning::Window{from,to}),Some(persisted)));
                match result {
                    Ok(view) => {
                        eprintln!("FILTRA loaded for {} at {} mm/s [{}, {}): {}",
                            region.id,speed,from,to,view.report);
                        loaded.insert(speed);
                    }
                    Err(error) => eprintln!("FILTRA unavailable for {} at {} mm/s: {error:#}; using full graph if no valid view",region.id,speed),
                }
            }
            total += loaded.len();
        }
        Ok(total)
    }

    /// Materialize the exact same OnceLock used by the static RAPTOR engine.
    /// Call before the benchmark readiness handshake; server startup remains unchanged.
    pub fn prepare_footpath_dominance(&self) -> Result<Vec<FootpathDominancePreparation>> {
        let mut prepared = Vec::with_capacity(self.transit.len());
        for region in &self.transit {
            let tt = region.timetable.view()?;
            let transports = region.lower_bound_topology.transport_index();
            let start = Instant::now();
            let index = transports.dominance.get_or_init(||
                crate::routing_common::footpath_dominance::DominanceIndex::build(&tt));
            let preprocessing_ms = start.elapsed().as_secs_f64() * 1000.0;
            let original_edges = tt.footpaths_out().len();
            prepared.push(FootpathDominancePreparation {
                region: region.id.clone(),
                original_edges,
                retained_edges: original_edges - index.certificates.len(),
                certificates: index.certificates.len(),
                preprocessing_ms,
            });
        }
        Ok(prepared)
    }

    /// Prewarm the nominal, speed-independent gap index before benchmark readiness.
    pub fn prepare_pruning_experiment(&self) -> Result<serde_json::Value> {
        let mut rows = Vec::new();
        for region in &self.transit {
            let tt = region.timetable.view()?;
            let transports = region.lower_bound_topology.transport_index();
            let start = Instant::now();
            let gaps = transports.pruning_gaps.get_or_init(||
                crate::routing_common::pruning_experiment::GapIndex::build(&tt));
            rows.push(serde_json::json!({"region": region.id, "gap_index_heap_bytes": gaps.heap_bytes(),
                "preprocessing_ms": start.elapsed().as_secs_f64()*1000.0}));
        }
        Ok(serde_json::json!(rows))
    }

    /// Prepare all expensive structures before the JSONL readiness handshake.
    /// Exact speed and FILTRA time interval are supplied by the benchmark.
    pub fn prepare_precomputed_pruning(&self, speeds:&[u32], window:Option<(i64,i64)>) -> Result<serde_json::Value> {
        let mut rows=Vec::new();
        for region in &self.transit {
            let tt=region.timetable.view()?;
            let transports=region.lower_bound_topology.transport_index();
            let start=Instant::now();
            let filtra_only=std::env::var("BENCH_FILTRA_ONLY").as_deref()==Ok("1");
            let prep=transports.precomputed_pruning.get_or_init(||if filtra_only {
                crate::routing_common::precomputed_pruning::Precomputed::filtra_only()
            } else {crate::routing_common::precomputed_pruning::Precomputed::build(&tt)});
            let calendar_start=Instant::now();
            let mut mask_bytes=0usize;
            let mut chains=0usize;
            for route in &transports.routes {
                if filtra_only {break;}
                for chain in route {
                    mask_bytes+=chain.prepare_active_columns(&tt).bytes();
                    chains+=1;
                }
            }
            let calendar_ms=calendar_start.elapsed().as_secs_f64()*1000.0;
            let window=window.and_then(|(from,to)|crate::routing_common::filtra_sidecar::clamp_window(&tt,from,to))
                .map(|(from,to)|crate::routing_common::precomputed_pruning::Window{from,to});
            let fingerprint=window.map(|_|region.timetable.content_fingerprint());
            let mut views=Vec::new();
            for &speed in speeds {
                eprintln!("precomputed pruning: preparing {} at {} mm/s (FILTRA window {:?})",region.id,speed,window);
                let load_start=Instant::now();
                let persisted=if let (Some(w),Some(fingerprint))=(window,fingerprint) {
                    match crate::routing_common::filtra_sidecar::load_for_timetable(&region.timetable_path,&tt,fingerprint,
                        speed,w.from,w.to) {
                        Ok(p)=>Some(p),
                        Err(error)=>{
                            if std::env::var("BENCH_REQUIRE_PERSISTED_FILTRA").as_deref()==Ok("1") {
                                return Err(error.context(format!("required FILTRA sidecar for {} at {speed}",region.id)));
                            }
                            eprintln!("FILTRA unavailable for {} at {speed}: {error:#}; using base graph",region.id);
                            None
                        }
                    }
                } else {None};
                let load_ms=load_start.elapsed().as_secs_f64()*1000.0;
                let v=prep.prepare(&tt,speed,window,persisted)?;
                let mut report=v.report.clone();
                report["filtra_load_ms"]=serde_json::json!(load_ms);
                views.push(report);
            }
            rows.push(serde_json::json!({"region":region.id,"preparation_ms":start.elapsed().as_secs_f64()*1000.0,
                "active_column_heap_bytes":mask_bytes,"active_column_chains":chains,"active_column_preprocessing_ms":calendar_ms,
                "views":views}));
        }
        Ok(serde_json::json!(rows))
    }

    pub fn street_region_ids(&self) -> impl Iterator<Item = &str> {
        self.streets.iter().map(|region| region.id.as_str())
    }

    pub fn load(
        routing_config: &Path,
        osr_config: &Path,
        settings: RouterSettings,
    ) -> Result<Self> {
        let load_started = Instant::now();
        let mut phase = Instant::now();
        eprintln!("Edelweiss startup: loading routing and OSR configuration");
        let regions = RoutingRegionsConfig::load(routing_config)?;
        let osr: LocalConfig = toml::from_str(&fs::read_to_string(osr_config)?)?;
        let registry = osr.osm_manager.data_dir.join("regions.geojson");
        eprintln!(
            "Edelweiss startup: configuration loaded in {:.3}s; loading OSR registry {}",
            phase.elapsed().as_secs_f64(),
            registry.display(),
        );
        phase = Instant::now();
        let registry_json = GeoJson::from_str(&fs::read_to_string(&registry)?)?;
        let GeoJson::FeatureCollection(collection) = registry_json else {
            bail!("OSR region registry is not a FeatureCollection");
        };
        let streets: Vec<StreetRegion> = collection
            .features
            .into_iter()
            .map(|f| {
                let id = f
                    .properties
                    .as_ref()
                    .and_then(|p| p.get("id"))
                    .and_then(|v| v.as_str())
                    .context("OSR region missing id")?
                    .to_owned();
                let g: geo::Geometry<f64> = f
                    .geometry
                    .context("OSR region has no geometry")?
                    .try_into()?;
                let dir = osr.osm_manager.data_dir.join("regions").join(&id);
                ensure!(
                    dir.join("routing.bin").is_file(),
                    "OSR graph missing for {id}"
                );
                Ok(StreetRegion {
                    id,
                    area: bbox_area(&g),
                    geometry: g,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        eprintln!(
            "Edelweiss startup: loaded {} OSR regions in {:.3}s; loading country boundaries",
            streets.len(),
            phase.elapsed().as_secs_f64(),
        );
        phase = Instant::now();
        let country_boundaries: Vec<(String, Vec<geo::Geometry<f64>>)> =
            if let Some(path) = &regions.country_boundaries {
                let root = routing_config.parent().unwrap_or_else(|| Path::new("."));
                let json = GeoJson::from_str(&fs::read_to_string(root.join(path))?)?;
                let GeoJson::FeatureCollection(collection) = json else {
                    bail!("country boundaries must be a GeoJSON FeatureCollection");
                };
                let mut countries =
                    std::collections::BTreeMap::<String, Vec<geo::Geometry<f64>>>::new();
                for feature in collection.features {
                    // Keep unidentified features as blockers too. They cannot be
                    // assigned to a configured country, but must not be ignored.
                    let code =
                        super::routing_regions::feature_country_code(&feature).unwrap_or_default();
                    countries
                        .entry(code)
                        .or_default()
                        .extend(polygon_geometries(GeoJson::Feature(feature))?);
                }
                countries.into_iter().collect()
            } else {
                Vec::new()
            };
        eprintln!(
            "Edelweiss startup: loaded {} country boundaries in {:.3}s",
            country_boundaries.len(),
            phase.elapsed().as_secs_f64(),
        );
        let mut transit = Vec::new();
        for (region_index, region) in regions.regions.iter().enumerate() {
            let region_started = Instant::now();
            phase = Instant::now();
            eprintln!(
                "Edelweiss startup: region {} ({}/{}): loading geometry",
                region.id,
                region_index + 1,
                regions.regions.len(),
            );
            let geom_json = regions.geometry_json(routing_config, &region.id)?;
            let parsed: serde_json::Value = serde_json::from_str(&geom_json)?;
            let pieces = parsed
                .get("geometries")
                .and_then(|v| v.as_array())
                .context("routing region geometry collection missing geometries")?;
            let mut geometries = Vec::new();
            for piece in pieces {
                geometries.extend(polygon_geometries(GeoJson::from_str(&piece.to_string())?)?);
            }
            let path = regions.timetable_path(routing_config, &region.id, None)?;
            eprintln!(
                "Edelweiss startup: region {}: geometry loaded in {:.3}s; mapping and validating timetable {}",
                region.id,
                phase.elapsed().as_secs_f64(),
                path.display(),
            );
            phase = Instant::now();
            let strict_validation = std::env::var("CATENARY_TIMETABLE_VALIDATION")
                .is_ok_and(|mode| mode.eq_ignore_ascii_case("full"));
            let timetable = (if strict_validation {
                MappedTimetable::open(&path)
            } else {
                MappedTimetable::open_fast(&path)
            })
            .with_context(|| {
                format!(
                    "mapping transit region {} from {}",
                    region.id,
                    path.display()
                )
            })?;
            eprintln!(
                "Edelweiss startup: region {}: timetable mapped and {} checked in {:.3}s ({} stops, {} transports); checking routing sources",
                region.id,
                if strict_validation {
                    "fully"
                } else {
                    "structurally"
                },
                phase.elapsed().as_secs_f64(),
                timetable.view()?.coordinates().len(),
                timetable.view()?.transport_route().len(),
            );
            phase = Instant::now();
            crate::routing_common::feed_policy::validate_routing_sources(&timetable.view()?)
                .with_context(|| {
                    format!(
                        "validating routing region {} from {}",
                        region.id,
                        path.display()
                    )
                })?;
            eprintln!(
                "Edelweiss startup: region {}: routing sources checked in {:.3}s; building metadata index",
                region.id,
                phase.elapsed().as_secs_f64(),
            );
            phase = Instant::now();
            let metadata = MetadataIndex::build(&timetable.view()?)?;
            eprintln!(
                "Edelweiss startup: region {}: metadata index built in {:.3}s; building lower-bound topology",
                region.id,
                phase.elapsed().as_secs_f64(),
            );
            phase = Instant::now();
            // The immutable, verified companion carries the precomputed FIFO
            // transport index, directed lower-bound graphs and station metadata.
            // Explicit fallback allows old deployments to migrate region-by-region.
            let lower_bound_topology = match crate::routing_common::routing_index::load(
                &path,
                &timetable.view()?,
            ) {
                Ok(topology) => {
                    eprintln!(
                        "Edelweiss startup: region {}: precompiled routing index mapped in {:.3}s",
                        region.id,
                        phase.elapsed().as_secs_f64(),
                    );
                    topology
                }
                Err(error) => {
                    if std::env::var("EDELWEISS_ALLOW_ROUTING_INDEX_REBUILD")
                        .is_ok_and(|value| value == "1")
                    {
                        eprintln!(
                            "Warning: region {}: routing index unavailable ({error:#}); rebuilding in memory",
                            region.id,
                        );
                        crate::routing_common::profile_compact::LowerBoundTopology::build(
                            &timetable.view()?,
                        )
                    } else {
                        return Err(error).with_context(|| format!(
                            "region {} requires a matching precompiled routing index; run gentian --precompute-routing-index {} or set EDELWEISS_ALLOW_ROUTING_INDEX_REBUILD=1 during migration",
                            region.id,
                            path.display(),
                        ));
                    }
                }
            };
            phase = Instant::now();
            let sidecar = path.with_extension("platforms.json");
            eprintln!(
                "Edelweiss startup: region {}: loading platform metadata {} (using empty defaults if absent)",
                region.id,
                sidecar.display(),
            );
            let platform_metadata: Vec<PlatformStopMeta> = if sidecar.is_file() {
                let value = serde_json::from_slice(&fs::read(&sidecar)?)?;
                ensure!(
                    {
                        let records: &Vec<PlatformStopMeta> = &value;
                        records.len() == timetable.view()?.coordinates().len()
                    },
                    "platform metadata length differs from timetable: {}",
                    sidecar.display()
                );
                value
            } else {
                vec![PlatformStopMeta::default(); timetable.view()?.coordinates().len()]
            };
            eprintln!(
                "Edelweiss startup: region {}: platform metadata loaded in {:.3}s; region ready in {:.3}s",
                region.id,
                phase.elapsed().as_secs_f64(),
                region_started.elapsed().as_secs_f64(),
            );
            transit.push(TransitRegion {
                platform_metadata,
                id: region.id.clone(),
                geometry: geometries,
                countries: region.countries.clone(),
                timetable,
                timetable_path: path,
                realtime: RwLock::new(None),
                metadata,
                lower_bound_topology,
            });
        }
        ensure!(
            !transit.is_empty() && !streets.is_empty(),
            "no routable regions"
        );
        eprintln!(
            "Edelweiss startup: router loaded with {} transit regions and {} OSR regions in {:.3}s",
            transit.len(),
            streets.len(),
            load_started.elapsed().as_secs_f64(),
        );
        Ok(Self {
            transit,
            streets,
            country_boundaries,
            settings,
        })
    }

    fn street_for(&self, point: Coordinates) -> Result<&str> {
        let p = Point::new(point.lon, point.lat);
        self.streets
            .iter()
            .filter(|r| r.geometry.intersects(&p))
            .min_by(|a, b| a.area.total_cmp(&b.area).then(a.id.cmp(&b.id)))
            .map(|r| r.id.as_str())
            .or_else(|| {
                self.streets
                    .iter()
                    .map(|r| (r, geometry_distance(&r.geometry, point)))
                    .filter(|(_, distance)| *distance <= COASTAL_BUFFER_METERS)
                    .min_by(|a, b| a.1.total_cmp(&b.1).then(a.0.id.cmp(&b.0.id)))
                    .map(|(r, _)| r.id.as_str())
            })
            .context("coordinate is outside all OSR regions (including 10 km coastal buffer)")
    }

    pub fn select(&self, from: Coordinates, to: Coordinates) -> Result<RoutingSelection> {
        for point in [from, to] {
            ensure!(
                point.lat.is_finite()
                    && point.lon.is_finite()
                    && (-90.0..=90.0).contains(&point.lat)
                    && (-180.0..=180.0).contains(&point.lon),
                "invalid coordinates"
            );
        }
        let origin_region = transit_region_for(
            self.transit
                .iter()
                .map(|r| (r.id.as_str(), r.geometry.as_slice())),
            from,
        )
        .or_else(|| self.coastal_region_for(from));
        let destination_region = transit_region_for(
            self.transit
                .iter()
                .map(|r| (r.id.as_str(), r.geometry.as_slice())),
            to,
        )
        .or_else(|| self.coastal_region_for(to));
        // Reject cross-region requests before contacting OSR or running RAPTOR.
        // Different OSR street-graph regions are still permitted within one
        // transit region, since access and egress can use separate OSR graphs.
        let region = require_same_transit_region(origin_region, destination_region)?;
        let start_osr = self.street_for(from)?.to_owned();
        let end_osr = self.street_for(to)?.to_owned();
        Ok(RoutingSelection {
            transit_region: region.to_owned(),
            origin_osr_region: start_osr,
            destination_osr_region: end_osr,
        })
    }

    fn coastal_region_for(&self, point: Coordinates) -> Option<&str> {
        coastal_region_for(
            self.transit
                .iter()
                .map(|r| (r.id.as_str(), r.geometry.as_slice(), r.countries.as_slice())),
            &self.country_boundaries,
            point,
        )
    }

    /// Return one consistent realtime revision for a region. Pattern/run
    /// indices from this snapshot remain valid until the Arc is released.
    pub fn pin_realtime(&self, name: &str) -> Option<Arc<RegionRealtimeSnapshot>> {
        let region = self.transit.iter().find(|region| region.id == name)?;
        region
            .realtime
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Publish a fully constructed generation-compatible snapshot, without
    /// modifying the static mmap timetable or writing the overlay to disk.
    pub fn publish_realtime(&self, name: &str, next: Arc<RegionRealtimeSnapshot>) -> Result<()> {
        let region = self
            .transit
            .iter()
            .find(|region| region.id == name)
            .with_context(|| format!("unknown realtime transit region {name}"))?;
        let tt = region.timetable.view()?;
        ensure!(
            next.event_epoch == i64::from(tt.header().first_utc_day) * 86_400,
            "realtime snapshot epoch does not match region {name}"
        );
        // Build the sparse graph outside the publication lock so existing
        // readers can continue pinning the previous immutable snapshot.
        next.lower_bound_graph(&tt, &region.lower_bound_topology);
        let mut current = region.realtime.write().unwrap_or_else(|e| e.into_inner());
        if let Some(previous) = current.as_ref() {
            ensure!(
                previous.timetable_generation == next.timetable_generation,
                "realtime snapshot generation changed without a static region reload"
            );
            ensure!(
                previous.publication_seq < next.publication_seq,
                "stale realtime publication for {name}"
            );
        }
        *current = Some(next);
        Ok(())
    }

    pub fn timetable_for(&self, name: &str) -> Result<ZeroCopyTimetable<'_>> {
        self.transit
            .iter()
            .find(|r| r.id == name)
            .context("routing region disappeared")?
            .timetable
            .view()
            .map_err(Into::into)
    }

    pub fn metadata_for(&self, name: &str) -> Result<&MetadataIndex> {
        self.transit
            .iter()
            .find(|r| r.id == name)
            .map(|r| &r.metadata)
            .context("routing region disappeared")
    }

    pub fn route_with_access(
        &self,
        selection: RoutingSelection,
        departure_unix_seconds: i64,
        access: Vec<WalkingEndpoint>,
        egress: Vec<WalkingEndpoint>,
        direct_walk_seconds: Option<u32>,
    ) -> Result<RoutingResponse> {
        self.route_with_access_filtered(
            selection,
            departure_unix_seconds,
            access,
            egress,
            direct_walk_seconds,
            u16::MAX,
        )
    }

    pub fn route_with_access_filtered(
        &self,
        selection: RoutingSelection,
        departure_unix_seconds: i64,
        access: Vec<WalkingEndpoint>,
        egress: Vec<WalkingEndpoint>,
        direct_walk_seconds: Option<u32>,
        allowed_modes: u16,
    ) -> Result<RoutingResponse> {
        let tt = self.timetable_for(&selection.transit_region)?;
        let (journeys, raptor_stats) = raptor_query::route_with_stats(
            &tt,
            &Query {
                allowed_modes,
                departure_unix_seconds,
                access,
                egress,
                direct_walk_seconds,
                max_boardings: self.settings.max_boardings,
                max_duration_seconds: self.settings.max_duration_seconds,
            },
        )?;
        Ok(RoutingResponse {
            selection,
            journeys,
            raptor_stats,
        })
    }

    /// MOTIS PONG timetable view: advance a validated journey cursor until
    /// the requested window and minimum connection count are covered.
    /// OSR access/egress and compact round buffers are reused across passes.
    pub fn route_profile_with_access(
        &self,
        selection: RoutingSelection,
        unix_seconds: i64,
        access: Vec<WalkingEndpoint>,
        egress: Vec<WalkingEndpoint>,
        direct_walk_seconds: Option<u32>,
        arrive_by: bool,
        options: ProfileOptions,
    ) -> Result<RoutingResponse> {
        self.route_profile_observed(
            selection,
            unix_seconds,
            access,
            egress,
            direct_walk_seconds,
            arrive_by,
            options,
            &pong::PongControl::default(),
            &mut |_, _| Ok(()),
        )
    }

    pub fn route_profile_observed(
        &self,
        selection: RoutingSelection,
        unix_seconds: i64,
        access: Vec<WalkingEndpoint>,
        egress: Vec<WalkingEndpoint>,
        direct_walk_seconds: Option<u32>,
        arrive_by: bool,
        options: ProfileOptions,
        control: &pong::PongControl<'_>,
        observer: &mut pong::PongObserver<'_>,
    ) -> Result<RoutingResponse> {
        self.route_profile_observed_filtered(
            selection,
            unix_seconds,
            access,
            egress,
            direct_walk_seconds,
            arrive_by,
            options,
            u16::MAX,
            control,
            observer,
        )
    }

    pub fn route_profile_observed_filtered(
        &self,
        selection: RoutingSelection,
        unix_seconds: i64,
        access: Vec<WalkingEndpoint>,
        egress: Vec<WalkingEndpoint>,
        direct_walk_seconds: Option<u32>,
        arrive_by: bool,
        options: ProfileOptions,
        allowed_modes: u16,
        control: &pong::PongControl<'_>,
        observer: &mut pong::PongObserver<'_>,
    ) -> Result<RoutingResponse> {
        let tt = self.timetable_for(&selection.transit_region)?;
        let precomputed = self
            .transit
            .iter()
            .find(|region| region.id == selection.transit_region)
            .context("routing region disappeared")?;
        let (journeys, raptor_stats) = pong::route_pong_observed(
            &tt,
            &Query {
                allowed_modes,
                departure_unix_seconds: unix_seconds,
                access,
                egress,
                direct_walk_seconds,
                max_boardings: self.settings.max_boardings,
                max_duration_seconds: options.max_journey_duration_seconds,
            },
            options,
            arrive_by,
            Some(&precomputed.lower_bound_topology),
            control,
            observer,
        )?;
        Ok(RoutingResponse {
            selection,
            journeys,
            raptor_stats,
        })
    }

    /// Reverse RAPTOR: find the latest departure that reaches the destination by
    /// arrival_unix_seconds. Access and egress retain their original direction.
    pub fn route_arrive_by_with_access(
        &self,
        selection: RoutingSelection,
        arrival_unix_seconds: i64,
        access: Vec<WalkingEndpoint>,
        egress: Vec<WalkingEndpoint>,
        direct_walk_seconds: Option<u32>,
    ) -> Result<RoutingResponse> {
        self.route_arrive_by_with_access_filtered(
            selection,
            arrival_unix_seconds,
            access,
            egress,
            direct_walk_seconds,
            u16::MAX,
        )
    }

    pub fn route_arrive_by_with_access_filtered(
        &self,
        selection: RoutingSelection,
        arrival_unix_seconds: i64,
        access: Vec<WalkingEndpoint>,
        egress: Vec<WalkingEndpoint>,
        direct_walk_seconds: Option<u32>,
        allowed_modes: u16,
    ) -> Result<RoutingResponse> {
        let tt = self.timetable_for(&selection.transit_region)?;
        let (journeys, raptor_stats) = raptor_arrive_by::route_arrive_by_with_stats(
            &tt,
            &Query {
                allowed_modes,
                departure_unix_seconds: arrival_unix_seconds,
                access,
                egress,
                direct_walk_seconds,
                max_boardings: self.settings.max_boardings,
                max_duration_seconds: self.settings.max_duration_seconds,
            },
        )?;
        Ok(RoutingResponse {
            selection,
            journeys,
            raptor_stats,
        })
    }

    pub fn platform_metadata_for(&self, region: &str) -> Result<&[PlatformStopMeta]> {
        self.transit
            .iter()
            .find(|x| x.id == region)
            .map(|x| x.platform_metadata.as_slice())
            .context("no compiled platform metadata for transit region")
    }

    pub fn nearest_stops(
        &self,
        region: &str,
        point: Coordinates,
        limit: usize,
        radius_meters: f64,
    ) -> Result<Vec<(LocationIdx, f64)>> {
        let tt = self.timetable_for(region)?;
        ensure!(
            radius_meters.is_finite() && radius_meters > 0.0,
            "invalid access radius"
        );
        let mut stops = Vec::new();
        let max_lat_delta = (radius_meters / 6_371_000.0).to_degrees();
        for (i, coordinate) in tt.coordinates().iter().enumerate() {
            // Latitude separation alone is a lower bound on spherical
            // distance. Avoid trigonometry for the rest of the continent.
            if (point.lat - f64::from(coordinate.lat)).abs() > max_lat_delta
                || tt.routes_at(LocationIdx(i as u32)).is_empty()
            {
                continue;
            }
            let d = haversine_meters(
                point.lat,
                point.lon,
                f64::from(coordinate.lat),
                f64::from(coordinate.lon),
            );
            if d <= radius_meters {
                stops.push((LocationIdx(i as u32), d));
            }
        }
        stops.sort_by(|a, b| a.1.total_cmp(&b.1));
        stops.truncate(limit);
        Ok(stops)
    }
}

fn haversine_meters(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let dy = (lat2 - lat1).to_radians();
    let dx = (lon2 - lon1).to_radians();
    let a = (dy * 0.5).sin().powi(2)
        + lat1.to_radians().cos() * lat2.to_radians().cos() * (dx * 0.5).sin().powi(2);
    12_742_000.0 * a.clamp(0.0, 1.0).sqrt().asin()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rectangle(west: f64, south: f64, east: f64, north: f64) -> geo::Geometry<f64> {
        geo::Geometry::Polygon(geo::Rect::new((west, south), (east, north)).to_polygon())
    }

    #[test]
    fn same_region_is_accepted() {
        let west = [rectangle(-120.0, 30.0, -115.0, 40.0)];
        let east = [rectangle(-115.0, 30.0, -110.0, 40.0)];
        let regions = [("west", west.as_slice()), ("east", east.as_slice())];
        let from = Coordinates {
            lat: 34.0,
            lon: -118.0,
        };
        let to = Coordinates {
            lat: 35.0,
            lon: -117.0,
        };
        let a = transit_region_for(regions.iter().copied(), from);
        let b = transit_region_for(regions.iter().copied(), to);
        assert_eq!(require_same_transit_region(a, b).unwrap(), "west");
    }

    #[test]
    fn different_regions_are_rejected() {
        let west = [rectangle(-120.0, 30.0, -115.0, 40.0)];
        let east = [rectangle(-115.0, 30.0, -110.0, 40.0)];
        let regions = [("west", west.as_slice()), ("east", east.as_slice())];
        let from = transit_region_for(
            regions.iter().copied(),
            Coordinates {
                lat: 34.0,
                lon: -118.0,
            },
        );
        let to = transit_region_for(
            regions.iter().copied(),
            Coordinates {
                lat: 34.0,
                lon: -112.0,
            },
        );
        let err = require_same_transit_region(from, to)
            .unwrap_err()
            .to_string();
        assert!(err.contains("different compiled transit regions: west and east"));
    }

    #[test]
    fn overlapping_regions_do_not_fall_back_to_larger_region() {
        let large = [rectangle(-120.0, 30.0, -110.0, 40.0)];
        let small = [rectangle(-119.0, 33.0, -117.0, 35.0)];
        let regions = [("large", large.as_slice()), ("small", small.as_slice())];
        let from = transit_region_for(
            regions.iter().copied(),
            Coordinates {
                lat: 34.0,
                lon: -118.0,
            },
        );
        let to = transit_region_for(
            regions.iter().copied(),
            Coordinates {
                lat: 34.0,
                lon: -112.0,
            },
        );
        assert_eq!(from, Some("small"));
        assert_eq!(to, Some("large"));
        assert!(require_same_transit_region(from, to).is_err());
    }

    #[test]
    fn equal_area_overlap_uses_region_id_tiebreaker() {
        let a = [rectangle(-119.0, 33.0, -117.0, 35.0)];
        let b = [rectangle(-119.0, 33.0, -117.0, 35.0)];
        let regions = [("zeta", a.as_slice()), ("alpha", b.as_slice())];
        assert_eq!(
            transit_region_for(
                regions.iter().copied(),
                Coordinates {
                    lat: 34.0,
                    lon: -118.0
                }
            ),
            Some("alpha")
        );
    }

    #[test]
    fn coordinates_outside_compiled_regions_are_rejected() {
        let region = [rectangle(-119.0, 33.0, -117.0, 35.0)];
        let regions = [("socal", region.as_slice())];
        let inside = transit_region_for(
            regions.iter().copied(),
            Coordinates {
                lat: 34.0,
                lon: -118.0,
            },
        );
        let outside = transit_region_for(
            regions.iter().copied(),
            Coordinates {
                lat: 48.0,
                lon: 2.0,
            },
        );
        let err = require_same_transit_region(inside, outside)
            .unwrap_err()
            .to_string();
        assert!(err.contains("destination is outside all compiled transit regions"));
    }

    #[test]
    fn coastal_fallback_is_limited_to_ten_kilometers() {
        let us = vec![rectangle(-120.0, 30.0, -115.0, 40.0)];
        let countries = vec![("US".to_owned(), us.clone())];
        let codes = vec!["us".to_owned()];
        let select = |lon| {
            coastal_region_for(
                std::iter::once(("usa", us.as_slice(), codes.as_slice())),
                &countries,
                Coordinates { lat: 34.0, lon },
            )
        };
        assert_eq!(select(-120.05), Some("usa"));
        assert_eq!(select(-120.2), None);
        assert_eq!(
            coastal_region_for(
                std::iter::once(("usa", us.as_slice(), codes.as_slice())),
                &[],
                Coordinates {
                    lat: 34.0,
                    lon: -120.05
                },
            ),
            None
        );
    }

    #[test]
    fn uncompiled_neighbor_blocks_country_fallback() {
        let us = vec![rectangle(-120.0, 30.0, -115.0, 49.0)];
        let canada = vec![rectangle(-120.0, 49.0, -115.0, 60.0)];
        let countries = vec![("US".to_owned(), us.clone()), ("CA".to_owned(), canada)];
        let codes = vec!["US".to_owned()];
        for point in [
            Coordinates {
                lat: 49.01,
                lon: -118.0,
            },
            Coordinates {
                lat: 49.02,
                lon: -120.02,
            },
        ] {
            assert_eq!(
                coastal_region_for(
                    std::iter::once(("usa", us.as_slice(), codes.as_slice())),
                    &countries,
                    point,
                ),
                None
            );
        }
    }

    #[test]
    fn nearest_country_wins_offshore_independent_of_config_order() {
        let us = vec![rectangle(-120.0, 30.0, -115.0, 49.0)];
        let canada = vec![rectangle(-120.0, 49.0, -115.0, 60.0)];
        let countries = vec![
            ("CA".to_owned(), canada.clone()),
            ("US".to_owned(), us.clone()),
        ];
        let us_codes = vec!["US".to_owned()];
        let ca_codes = vec!["CA".to_owned()];
        let regions = [
            ("usa", us.as_slice(), us_codes.as_slice()),
            ("canada", canada.as_slice(), ca_codes.as_slice()),
        ];
        assert_eq!(
            coastal_region_for(
                regions.into_iter(),
                &countries,
                Coordinates {
                    lat: 49.02,
                    lon: -120.02
                }
            ),
            Some("canada")
        );
        assert_eq!(
            coastal_region_for(
                regions.into_iter().rev(),
                &countries,
                Coordinates {
                    lat: 49.02,
                    lon: -120.02
                }
            ),
            Some("canada")
        );
        assert_eq!(
            coastal_region_for(
                regions.into_iter(),
                &countries,
                Coordinates {
                    lat: 49.0,
                    lon: -120.02
                }
            ),
            None
        );
    }

    #[test]
    fn polygon_holes_and_multipolygon_islands_use_nearest_boundary() {
        let outer = geo::Rect::new((-120.0, 30.0), (-115.0, 40.0)).to_polygon();
        let hole = geo::Rect::new((-119.0, 33.0), (-118.0, 35.0)).to_polygon();
        let mainland = geo::Polygon::new(outer.exterior().clone(), vec![hole.exterior().clone()]);
        let island = geo::Rect::new((-121.0, 33.0), (-120.9, 33.1)).to_polygon();
        let geometry = geo::Geometry::MultiPolygon(geo::MultiPolygon(vec![mainland, island]));
        assert!(
            geometry_distance(
                &geometry,
                Coordinates {
                    lat: 34.0,
                    lon: -118.5
                }
            ) > 40_000.0
        );
        assert!(
            geometry_distance(
                &geometry,
                Coordinates {
                    lat: 33.05,
                    lon: -121.01
                }
            ) < 1_000.0
        );
    }

    #[test]
    fn great_circle_distance_handles_latitude_and_date_line() {
        let line = geo::Line::new((179.9, 70.0), (-179.9, 70.0));
        let distance = segment_distance(
            Coordinates {
                lat: 70.01,
                lon: 180.0,
            },
            line,
        );
        assert!((1_000.0..1_200.0).contains(&distance));
        let line = geo::Line::new((0.0, 0.0), (0.0, 1.0));
        let distance = segment_distance(
            Coordinates {
                lat: 0.5,
                lon: 0.01,
            },
            line,
        );
        assert!((1_100.0..1_120.0).contains(&distance));
    }

    #[test]
    fn exact_boundary_and_unknown_country_are_handled_conservatively() {
        let us = vec![rectangle(-120.0, 30.0, -115.0, 49.0)];
        assert_eq!(
            transit_region_for(
                std::iter::once(("usa", us.as_slice())),
                Coordinates {
                    lat: 34.0,
                    lon: -120.0
                }
            ),
            Some("usa")
        );
        let unknown = vec![rectangle(-120.1, 33.0, -120.0, 35.0)];
        let countries = vec![("US".to_owned(), us.clone()), (String::new(), unknown)];
        let codes = vec!["US".to_owned()];
        assert_eq!(
            coastal_region_for(
                std::iter::once(("usa", us.as_slice(), codes.as_slice())),
                &countries,
                Coordinates {
                    lat: 34.0,
                    lon: -120.05
                },
            ),
            None
        );
    }
}

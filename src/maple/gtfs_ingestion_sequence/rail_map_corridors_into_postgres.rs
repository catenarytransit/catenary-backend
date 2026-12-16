//! Materialize route and operator views of the same station-normalized graph.
use super::rail_graph::{self, Edge, Station};
use crate::gtfs_handlers::{colour_correction, rename_route_labels::rename_route_string};
use crate::shapes_reader::MmapShapeReader;
use catenary::maple_syrup::DirectionPattern;
use catenary::models::RailMapCorridor;
use catenary::postgres_tools::CatenaryPostgresPool;
use diesel_async::RunQueryDsl;
use rayon::prelude::*;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::error::Error;
use std::sync::Arc;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

fn canonical_station(gtfs: &gtfs_structures::Gtfs, id: &str) -> String {
    let mut current = id.to_owned();
    let mut visited = BTreeSet::new();
    while visited.insert(current.clone()) {
        let Some(parent) = gtfs
            .stops
            .get(&current)
            .and_then(|s| s.parent_station.as_ref())
        else {
            return current;
        };
        if parent.is_empty() || !gtfs.stops.contains_key(parent) {
            return current;
        }
        current = parent.clone();
    }
    // All members of a malformed cycle must resolve deterministically.
    visited.into_iter().min().unwrap_or_else(|| id.to_owned())
}

fn stop_point(gtfs: &gtfs_structures::Gtfs, id: &str) -> Option<[f64; 2]> {
    let s = gtfs.stops.get(id)?;
    let p = [s.longitude?, s.latitude?];
    catenary::is_valid_gtfs_coordinate(p[0], p[1]).then_some(p)
}

fn stations(gtfs: &gtfs_structures::Gtfs, pattern: &DirectionPattern) -> Option<Vec<Station>> {
    let mut out: Vec<Station> = Vec::new();
    for stop in &pattern.stop_sequence {
        let id = canonical_station(gtfs, stop.as_str());
        if out.last().is_some_and(|s| s.id == id) {
            continue;
        }
        let point = stop_point(gtfs, stop.as_str()).or_else(|| stop_point(gtfs, &id))?;
        out.push(Station { id, point });
    }
    Some(out)
}

/// nationalrail-gtfs emits ATOC_origin for ordinary, generated routes.
/// Explicit named IDs (LO-*, ME-*, XR-ELIZABETH, GX-GATWICK, HX-HEATHROW)
/// are deliberately excluded. New explicit IDs are excluded automatically.
fn consolidate_operator(feed_id: &str) -> bool {
    matches!(feed_id, "f-networkrail" | "f-trenitalia~netex")
}

fn combine_national_rail_route(feed_id: &str, agency_id: &str, route_id: &str) -> bool {
    feed_id == "f-networkrail"
        && !agency_id.is_empty()
        && route_id
            .strip_prefix(agency_id)
            .is_some_and(|rest| rest.starts_with('_'))
}

fn operator_id(gtfs: &gtfs_structures::Gtfs, route: &gtfs_structures::Route) -> Option<String> {
    route.agency_id.clone().or_else(|| {
        if gtfs.agencies.len() == 1 {
            Some(gtfs.agencies[0].id.clone().unwrap_or_default())
        } else {
            None
        }
    })
}

/// These feeds distinguish map corridors by colour and mode, not route ID.
fn consolidate_by_colour(feed_id: &str) -> bool {
    matches!(
        feed_id,
        "f-oebb~at"
            | "f-eo0-zssk"
            | "f-mavcsoport"
            | "f-u0-switzerland"
            | "f-u-se"
            | "f-rejseplanen~dk~gtfs"
            | "f-u4-ruter~flybussen~stfoldkollektivtrafikk~hedmarktrafikk~oppla"
            | "f-ez-renfeoperadora"
    )
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct Group {
    agency: Option<String>,
    route_type: i16,
    colour: Option<String>,
    name: Option<String>,
}

fn corridor_group(
    feed_id: &str,
    agency: Option<String>,
    route_type: i16,
    colour: String,
) -> Option<Group> {
    if consolidate_by_colour(feed_id) {
        // Feed-wide grouping deliberately permits different agencies, but
        // never different colours or exact route types.
        Some(Group {
            agency: None,
            route_type,
            colour: Some(colour),
            name: None,
        })
    } else {
        agency.map(|agency| Group {
            agency: Some(agency),
            route_type,
            colour: None,
            name: None,
        })
    }
}

fn combine_for_map(feed_id: &str, group: &Group, route_id: &str) -> bool {
    group.colour.is_some()
        || matches!(feed_id, "f-u-nl" | "f-sncb" | "f-trenitalia~netex")
        || combine_national_rail_route(
            feed_id,
            group.agency.as_deref().unwrap_or_default(),
            route_id,
        )
}

fn colour_string(c: rgb::RGB<u8>) -> String {
    format!("{:02x}{:02x}{:02x}", c.r, c.g, c.b)
}

fn nonempty_name(name: Option<&str>) -> Option<&str> {
    name.map(str::trim).filter(|name| !name.is_empty())
}

fn label(route: &gtfs_structures::Route) -> String {
    rename_route_string(
        nonempty_name(route.short_name.as_deref())
            .or_else(|| nonempty_name(route.long_name.as_deref()))
            .unwrap_or(&route.id)
            .to_owned(),
    )
}

// Only these operator-map feeds use the operator name for their display label.
// National Rail's explicitly named lines never enter the operator map:
// combine_national_rail_route excludes them before the graph is built.
fn operator_map_uses_agency_label(feed_id: &str) -> bool {
    matches!(feed_id, "f-networkrail" | "f-trenitalia~netex" | "f-sncb")
}

/// A shared map corridor can carry several distinct passenger-facing names.
/// Prefer short names, deduplicate timetable versions, and keep the output
/// deterministic independently of the order of route IDs.
fn shared_map_label<'a>(
    operator_name: Option<&str>,
    names: impl IntoIterator<Item = (Option<&'a str>, Option<&'a str>)>,
) -> Option<String> {
    if let Some(name) = nonempty_name(operator_name) {
        return Some(name.to_owned());
    }
    let mut short = BTreeSet::new();
    let mut long = BTreeSet::new();
    for (short_name, long_name) in names {
        if let Some(name) = nonempty_name(short_name) {
            short.insert(rename_route_string(name.to_owned()));
        } else if let Some(name) = nonempty_name(long_name) {
            long.insert(rename_route_string(name.to_owned()));
        }
    }
    let names = if short.is_empty() { long } else { short };
    (!names.is_empty()).then(|| names.into_iter().collect::<Vec<_>>().join(", "))
}

fn route_edges(
    gtfs: &gtfs_structures::Gtfs,
    route: &gtfs_structures::Route,
    patterns: &[&DirectionPattern],
    reader: Option<&MmapShapeReader>,
    feed_id: &str,
    route_type: i16,
) -> Option<Vec<Edge>> {
    let mut input = Vec::new();
    let mut seen = BTreeSet::new();
    let (bg, _) = colour_correction::corrected_route_colours(feed_id, gtfs, route);
    let bg = colour_string(bg);
    for pattern in patterns {
        // Synthetic stop-to-stop lines remain in gtfs.shapes only.
        let Some(shape_id) = pattern.gtfs_shape_id.as_deref() else {
            continue;
        };
        let key = (shape_id, pattern.stop_sequence.clone());
        if !seen.insert(key) {
            continue;
        }
        let stops = stations(gtfs, pattern)?;
        let raw = reader?.get_shape(shape_id)?;
        let points: Vec<_> = raw
            .into_iter()
            .map(|p| [p.geometry.x(), p.geometry.y()])
            .filter(|p| {
                !(feed_id == "f-9q5-metro~losangeles~rail"
                    && matches!(bg.as_str(), "eb131b" | "a05da5")
                    && p[0] >= -118.2335698)
            })
            .collect();
        if points
            .windows(2)
            .any(|p| (p[0][0] - p[1][0]).abs() > 1.0 || (p[0][1] - p[1][1]).abs() > 1.0)
        {
            return None;
        }
        let edges = rail_graph::pattern_edges(
            &route.id,
            Some(shape_id),
            points,
            &stops,
            rail_graph::projection_radius(route_type),
        )?;
        input.extend(edges);
    }
    if input.is_empty() {
        return None;
    }
    let output = rail_graph::consolidate(input, rail_graph::corridor_tolerance(route_type));
    (!output.is_empty()).then_some(output)
}

struct Writer<'a> {
    feed: &'a str,
    attempt: &'a str,
    chateau: &'a str,
    gtfs: &'a gtfs_structures::Gtfs,
}

impl Writer<'_> {
    fn rows(
        &self,
        edges: Vec<Edge>,
        route_type: i16,
        agency: Option<&str>,
        route_id: Option<&str>,
        operator_display: bool,
    ) -> Vec<RailMapCorridor> {
        let before = edges.len();
        let edges = if route_id.is_none() && matches!(self.feed, "f-u-nl" | "f-sncb" | "f-sncf~fr")
        {
            rail_graph::compact_corridors(edges, route_type, true)
        } else {
            rail_graph::compact_map_corridors(edges, route_type)
        };
        if edges.len() < before {
            println!(
                "Rail corridors {}: {} -> {} edges",
                self.feed,
                before,
                edges.len()
            );
        }
        let mut rows = Vec::new();
        for edge in edges {
            if edge.generated {
                continue;
            }
            let Some(route) = edge
                .routes
                .iter()
                .next()
                .and_then(|id| self.gtfs.routes.get(id))
            else {
                continue;
            };
            let (bg, fg) = colour_correction::corrected_route_colours(self.feed, self.gtfs, route);
            let route_label = label(route);
            let scope = if route_id.is_some() {
                "route"
            } else {
                "operator"
            };
            let group_id = route_id.or(agency).unwrap_or_default();
            let segment_id = edge.id();
            let length_m = edge.length();
            if !length_m.is_finite() || length_m <= 0.0 {
                continue;
            }
            let route_members = if self.feed == "f-trenitalia~netex" {
                serde_json::json!([])
            } else {
                serde_json::Value::Array(edge.routes.iter().filter_map(|id| {
                let r = self.gtfs.routes.get(id)?;
                let (bg,fg) = colour_correction::corrected_route_colours(self.feed,self.gtfs,r);
                Some(serde_json::json!({"route_id":id,"route_label":label(r),"short_name":r.short_name,"long_name":r.long_name,"color":colour_string(bg),"text_color":colour_string(fg),"agency_id":operator_id(self.gtfs,r)}))
            }).collect())
            };
            rows.push(RailMapCorridor {
                onestop_feed_id: self.feed.to_owned(),
                attempt_id: self.attempt.to_owned(),
                chateau: self.chateau.to_owned(),
                scope: scope.to_owned(),
                group_id: group_id.to_owned(),
                segment_id,
                route_id: route_id.map(str::to_owned),
                agency_id: agency.map(str::to_owned),
                route_type,
                routes: if self.feed == "f-trenitalia~netex" {
                    Vec::new()
                } else {
                    edge.routes.into_iter().map(Some).collect()
                },
                route_members,
                source_shape_ids: edge.source_shape_ids.into_iter().map(Some).collect(),
                route_label: Some(route_label),
                color: Some(colour_string(bg)),
                text_color: Some(colour_string(fg)),
                from_station_id: edge.from.station,
                to_station_id: edge.to.station,
                from_node_id: edge.from.node,
                to_node_id: edge.to.node,
                source_shape_id: edge.source_shape_id,
                length_m,
                linestring: postgis_diesel::types::LineString {
                    srid: Some(4326),
                    points: edge
                        .points
                        .into_iter()
                        .map(|p| postgis_diesel::types::Point {
                            x: p[0],
                            y: p[1],
                            srid: Some(4326),
                        })
                        .collect(),
                },
                stop_to_stop_generated: false,
                allowed_spatial_query: false,
                use_for_map: operator_display || route_id.is_some(),
            });
        }
        rows
    }
}

async fn insert_rows(
    conn: &mut diesel_async::AsyncPgConnection,
    source_id: i32,
    rows: &[RailMapCorridor],
) -> Result<()> {
    for batch in rows.chunks(250) {
        catenary::source_writers::insert_rail_map_corridors(conn, source_id, batch).await?;
    }
    Ok(())
}

pub async fn write_rail_map_corridors(
    gtfs: &gtfs_structures::Gtfs,
    patterns: &HashMap<String, Vec<&DirectionPattern>>,
    reader: Option<&MmapShapeReader>,
    pool: Arc<CatenaryPostgresPool>,
    feed_id: &str,
    attempt_id: &str,
    chateau_id: &str,
) -> Result<()> {
    use catenary::map_layer_category::{METRO_ROUTE_TYPES, RAIL_ROUTE_TYPES};
    let writer = Writer {
        feed: feed_id,
        attempt: attempt_id,
        chateau: chateau_id,
        gtfs,
    };
    let mut conn = pool.get().await?;
    let source_id = catenary::source_writers::require(&mut conn, feed_id, attempt_id).await?;
    let mut grouped: BTreeMap<Group, Vec<&gtfs_structures::Route>> = BTreeMap::new();
    let mut independent = Vec::new();
    for route in gtfs.routes.values() {
        let rt = catenary::enum_to_int::route_type_to_int(&route.route_type);
        if !RAIL_ROUTE_TYPES.contains(&rt) && !METRO_ROUTE_TYPES.contains(&rt) {
            continue;
        }
        let (bg, _) = colour_correction::corrected_route_colours(feed_id, gtfs, route);
        let group = if feed_id == "f-sncf~fr" {
            // Named services share a map graph only when both short name and colour agree.
            route
                .short_name
                .as_ref()
                .filter(|s| !s.trim().is_empty())
                .map(|name| Group {
                    agency: None,
                    route_type: rt,
                    colour: Some(colour_string(bg)),
                    name: Some(name.clone()),
                })
        } else {
            corridor_group(feed_id, operator_id(gtfs, route), rt, colour_string(bg))
        };
        if let Some(group) = group {
            grouped.entry(group).or_default().push(route);
        } else {
            independent.push(route);
        }
    }
    // Process one operator/mode or colour/mode group at a time.
    // Unresolved multi-agency routes remain independent except for the
    // explicitly colour-grouped feeds.
    // Bound the number of simultaneously materialized route graphs. The
    // positioned-read shape reader has no shared seek cursor on Unix.
    let workers = std::env::var("MAPLE_RAIL_GRAPH_THREADS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|&value| value > 0)
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get().min(8)));
    // Windows FileExt::seek_read may change the shared file cursor.
    #[cfg(windows)]
    let workers = 1;
    let compute = rayon::ThreadPoolBuilder::new()
        .num_threads(workers)
        .build()?;
    println!("Rail corridors {feed_id}: route workers={workers}");
    let mut count = 0usize;
    let mut skipped = 0usize;
    let build_operator = consolidate_operator(feed_id);
    let operator_only = feed_id == "f-trenitalia~netex";
    let mut covered_operator_routes = BTreeSet::new();
    for (group, mut routes) in grouped {
        routes.sort_by(|a, b| a.id.cmp(&b.id));
        println!(
            "Rail corridors {feed_id}: operator={:?} colour={:?} mode={} routes={}",
            group.agency,
            group.colour,
            group.route_type,
            routes.len()
        );
        let mut operator_edges = Vec::new();
        let mut display_edges = Vec::new();
        let mut display_route_ids = Vec::new();
        for batch in routes.chunks(workers) {
            let results: Vec<_> = compute.install(|| {
                batch
                    .par_iter()
                    .map(|&route| {
                        patterns
                            .get(&route.id)
                            .map(|p| route_edges(gtfs, route, p, reader, feed_id, group.route_type))
                    })
                    .collect()
            });
            for (&route, result) in batch.iter().zip(results) {
                let Some(result) = result else {
                    continue;
                };
                let Some(edges) = result else {
                    skipped += 1;
                    continue;
                };
                let combine = combine_for_map(feed_id, &group, &route.id)
                    && (group.colour.is_none() || routes.len() > 1);
                let display_geometry = if combine { Some(edges.clone()) } else { None };
                // Trenitalia's operator and map graphs use the same input;
                // reuse the consolidated display graph below.
                if build_operator && feed_id != "f-trenitalia~netex" {
                    operator_edges.extend(edges.iter().cloned());
                }
                if operator_only {
                    if let Some(geometry) = display_geometry {
                        display_route_ids.push(route.id.clone());
                        display_edges.extend(geometry);
                    }
                    continue;
                }
                let agency = operator_id(gtfs, route);
                let rows = writer.rows(
                    edges,
                    group.route_type,
                    agency.as_deref(),
                    Some(&route.id),
                    false,
                );
                // Only replace the entire original route when every pattern was
                // successfully represented. For grouped map routes this
                // flag is disabled only after the replacement graph is written.
                count += rows.len();
                insert_rows(&mut conn, source_id, &rows).await?;
                if combine && !rows.is_empty() {
                    display_route_ids.push(route.id.clone());
                    if let Some(geometry) = display_geometry {
                        display_edges.extend(geometry);
                    }
                }
            }
        }
        if build_operator && !operator_edges.is_empty() {
            println!(
                "Rail corridors {feed_id}: consolidating operator={:?} edges={}",
                group.agency,
                operator_edges.len()
            );
            let edges = rail_graph::consolidate_routes(
                operator_edges,
                rail_graph::corridor_tolerance(group.route_type),
            );
            let rows = writer.rows(
                edges,
                group.route_type,
                group.agency.as_deref(),
                None,
                false,
            );
            count += rows.len();
            insert_rows(&mut conn, source_id, &rows).await?;
        }
        if !display_edges.is_empty() && (group.colour.is_none() || display_route_ids.len() > 1) {
            // Route memberships are unioned by the existing station-normalized
            // graph algorithm; unrelated geometry remains separate.
            let tolerance = rail_graph::corridor_tolerance(group.route_type);
            let representative_display = group.route_type == 2
                && matches!(feed_id, "f-sncb" | "f-networkrail" | "f-trenitalia~netex" | "f-ez-renfeoperadora" | "f-u-se")
                && std::env::var("MAPLE_SNCB_PARALLEL_OVERLAP").as_deref() != Ok("0");
            let display_edges = if feed_id == "f-sncb" && !representative_display {
                // First merge equal nonempty short names, then merge the whole operator.
                let mut named: BTreeMap<String, Vec<Edge>> = BTreeMap::new();
                let mut other = Vec::new();
                for edge in display_edges {
                    let names: BTreeSet<_> = edge
                        .routes
                        .iter()
                        .filter_map(|id| gtfs.routes.get(id))
                        .filter_map(|r| r.short_name.as_ref())
                        .filter(|s| !s.trim().is_empty())
                        .collect();
                    if names.len() == 1 {
                        // Use the iterator explicitly: Diesel's RunQueryDsl::first
                        // can otherwise shadow the ordered set lookup.
                        let name = names.into_iter().next().expect("one short name").clone();
                        named.entry(name).or_default().push(edge);
                    } else {
                        other.push(edge);
                    }
                }
                for edges in named.into_values() {
                    other.extend(rail_graph::consolidate_routes(edges, tolerance));
                }
                other
            } else {
                display_edges
            };
            let edges = if representative_display {
                rail_graph::consolidate_routes_parallel(display_edges, tolerance)
            } else {
                rail_graph::consolidate_routes(display_edges, tolerance)
            };
            // Keep membership only transiently to determine raw-shape coverage.
            let operator_represented: BTreeSet<String> = if operator_only {
                edges
                    .iter()
                    .filter(|edge| {
                        !edge.generated && edge.length().is_finite() && edge.length() > 0.0
                    })
                    .flat_map(|edge| edge.routes.iter().cloned())
                    .collect()
            } else {
                BTreeSet::new()
            };
            let mut rows = writer.rows(
                edges,
                group.route_type,
                group.agency.as_deref(),
                None,
                group.colour.is_none(),
            );
            // Geometry grouping and route membership are unchanged. Only
            // the presentation label differs from the underlying route IDs.
            let operator_name = if group.colour.is_none() && operator_map_uses_agency_label(feed_id)
            {
                gtfs.agencies
                    .iter()
                    .find(|a| {
                        a.id.as_deref().unwrap_or_default()
                            == group.agency.as_deref().unwrap_or_default()
                    })
                    .map(|a| a.name.as_str())
            } else {
                None
            };
            for row in &mut rows {
                let names = row.routes.iter().flatten().filter_map(|id| {
                    gtfs.routes
                        .get(id)
                        .map(|r| (r.short_name.as_deref(), r.long_name.as_deref()))
                });
                if let Some(name) = shared_map_label(operator_name, names) {
                    row.route_label = Some(name);
                }
                if let Some(colour) = &group.colour {
                    row.scope = "colour_map".to_owned();
                    row.group_id = if let Some(name) = &group.name {
                        serde_json::json!([name, colour]).to_string()
                    } else {
                        colour.clone()
                    };
                    row.use_for_map = true;
                    debug_assert_eq!(row.color.as_deref(), Some(colour.as_str()));
                } else {
                    row.scope = "operator_map".to_owned();
                }
            }
            // Do not hide route-level map geometry if its membership was
            // unexpectedly absent from the replacement rows.
            let represented: BTreeSet<_> = rows
                .iter()
                .flat_map(|row| row.routes.iter().filter_map(|id| id.as_deref()))
                .collect();
            display_route_ids.retain(|id| {
                if operator_only {
                    operator_represented.contains(id)
                } else {
                    represented.contains(id.as_str())
                }
            });
            if !rows.is_empty() {
                count += rows.len();
                insert_rows(&mut conn, source_id, &rows).await?;
                if operator_only {
                    covered_operator_routes.extend(display_route_ids);
                    continue;
                }
                diesel::sql_query("SELECT gtfs.source_hide_corridor_routes($1,$2)")
                    .bind::<diesel::sql_types::Integer, _>(source_id)
                    .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(
                        &display_route_ids,
                    )
                    .execute(&mut conn)
                    .await?;
            }
        }
    }
    if operator_only {
        // Unresolved routes retain raw fallback; never persist route-scope rows.
        let covered: Vec<String> = covered_operator_routes.into_iter().collect();
        diesel::sql_query("SELECT gtfs.source_set_operator_shape_coverage($1,$2)")
            .bind::<diesel::sql_types::Integer, _>(source_id)
            .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(&covered)
            .execute(&mut conn)
            .await?;
        rebuild_display(&mut conn, source_id).await?;
        println!("Rail corridors {feed_id}: {count} operator map rows");
        return Ok(());
    }
    independent.sort_by(|a, b| a.id.cmp(&b.id));
    for batch in independent.chunks(workers) {
        let results: Vec<_> = compute.install(|| {
            batch
                .par_iter()
                .map(|&route| {
                    let rt = catenary::enum_to_int::route_type_to_int(&route.route_type);
                    (
                        rt,
                        patterns
                            .get(&route.id)
                            .map(|p| route_edges(gtfs, route, p, reader, feed_id, rt)),
                    )
                })
                .collect()
        });
        for (&route, (rt, result)) in batch.iter().zip(results) {
            let Some(result) = result else {
                continue;
            };
            let Some(edges) = result else {
                skipped += 1;
                continue;
            };
            let rows = writer.rows(edges, rt, None, Some(&route.id), false);
            count += rows.len();
            insert_rows(&mut conn, source_id, &rows).await?;
        }
    }
    rebuild_display(&mut conn, source_id).await?;
    println!("Rail corridors {feed_id}: {count} rows, {skipped} routes retained as raw shapes");
    Ok(())
}

async fn rebuild_display(conn: &mut diesel_async::AsyncPgConnection, source_id: i32) -> Result<()> {
    diesel::sql_query("SELECT gtfs.rebuild_rail_display($1,true)")
        .bind::<diesel::sql_types::Integer, _>(source_id)
        .execute(conn)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        combine_for_map, combine_national_rail_route, consolidate_by_colour, consolidate_operator,
        corridor_group, operator_map_uses_agency_label, shared_map_label,
    };

    #[test]
    fn shared_corridor_labels_use_distinct_short_names() {
        assert_eq!(
            shared_map_label(
                None,
                [
                    (Some("IR 95"), Some("InterRegio")),
                    (Some("IC"), None),
                    (Some(" IR 95 "), None),
                    (Some("  "), Some("Unnamed service")),
                ]
            )
            .as_deref(),
            Some("IC, IR 95")
        );
        assert_eq!(
            shared_map_label(None, [(Some("RL7"), None), (Some("RL7"), None)]).as_deref(),
            Some("RL7")
        );
        assert_eq!(
            shared_map_label(None, [(Some(" "), Some("Regional Express"))]).as_deref(),
            Some("Regional Express")
        );
        assert_eq!(shared_map_label(None, [(None, Some(" "))]), None);
    }

    #[test]
    fn only_requested_operator_map_feeds_keep_operator_names() {
        for feed in ["f-networkrail", "f-trenitalia~netex", "f-sncb"] {
            assert!(operator_map_uses_agency_label(feed));
        }
        for feed in ["f-u0-switzerland", "f-u-nl", "f-sncf~fr", "f-oebb~at"] {
            assert!(!operator_map_uses_agency_label(feed));
        }
        assert_eq!(
            shared_map_label(Some("Great Western Railway"), [(Some("IC"), None)]).as_deref(),
            Some("Great Western Railway")
        );
        assert_eq!(
            shared_map_label(Some(" "), [(Some("IC"), None)]).as_deref(),
            Some("IC")
        );
    }

    #[test]
    fn operator_graph_is_network_rail_and_trenitalia_only() {
        assert!(consolidate_operator("f-networkrail"));
        assert!(consolidate_operator("f-trenitalia~netex"));
        for feed in [
            "f-sncf~fr",
            "f-u0-switzerland",
            "f-networkrail~rt",
            "nationalrailuk",
            "f-9q5-metro~losangeles~rail",
        ] {
            assert!(!consolidate_operator(feed));
        }
    }
    #[test]
    fn colour_groups_are_feed_wide_but_keep_exact_colour_and_mode() {
        for feed in [
            "f-oebb~at",
            "f-eo0-zssk",
            "f-mavcsoport",
            "f-u0-switzerland",
            "f-u-se",
            "f-rejseplanen~dk~gtfs",
            "f-u4-ruter~flybussen~stfoldkollektivtrafikk~hedmarktrafikk~oppla",
            "f-ez-renfeoperadora",
        ] {
            assert!(consolidate_by_colour(feed));
            let group = |agency: Option<&str>, mode, colour: &str| {
                corridor_group(feed, agency.map(str::to_owned), mode, colour.to_owned()).unwrap()
            };
            let a = group(Some("a"), 2, "0ea5e9");
            assert_eq!(a, group(Some("b"), 2, "0ea5e9"));
            assert_eq!(a, group(None, 2, "0ea5e9"));
            assert_ne!(a, group(Some("a"), 2, "d6055f"));
            for mode in [0, 1, 5, 7, 12] {
                assert_ne!(a, group(Some("a"), mode, "0ea5e9"));
            }
            assert!(combine_for_map(feed, &a, "any-route"));
        }
        for feed in [
            "f-sncf~fr",
            "f-sncb",
            "f-u-nl",
            "f-sncb~rt",
            "f-networkrail",
            "f-trenitalia~netex",
        ] {
            assert!(!consolidate_by_colour(feed));
        }
    }

    #[test]
    fn trenitalia_groups_by_operator_and_mode_regardless_of_colour() {
        let feed = "f-trenitalia~netex";
        let group = |agency: &str, mode, colour: &str| {
            corridor_group(feed, Some(agency.to_owned()), mode, colour.to_owned()).unwrap()
        };
        let a = group("trenitalia", 2, "0ea5e9");
        assert_eq!(a, group("trenitalia", 2, "d6055f"));
        assert_ne!(a, group("other", 2, "0ea5e9"));
        assert_ne!(a, group("trenitalia", 1, "0ea5e9"));
        assert!(combine_for_map(feed, &a, "any-route"));
        let other = corridor_group("f-sncf~fr", Some("a".into()), 2, "0ea5e9".into()).unwrap();
        assert!(!combine_for_map("f-sncf~fr", &other, "any-route"));
    }

    #[test]
    fn dutch_and_belgian_map_groups_ignore_colour_but_keep_operator_and_mode() {
        for feed in ["f-u-nl", "f-sncb"] {
            let group = |agency: &str, mode, colour: &str| {
                corridor_group(feed, Some(agency.into()), mode, colour.into()).unwrap()
            };
            let a = group("a", 2, "ffffff");
            assert_eq!(a, group("a", 2, "000000"));
            assert_ne!(a, group("b", 2, "ffffff"));
            assert_ne!(a, group("a", 1, "ffffff"));
            assert!(combine_for_map(feed, &a, "route"));
        }
    }

    #[test]
    fn national_rail_named_lines_remain_distinct() {
        for (agency, route) in [
            ("LO", "LO-LIONESS"),
            ("LO", "LO-WINDRUSH"),
            ("LO", "LO-MILDMAY"),
            ("ME", "ME-WIRRAL"),
            ("XR", "XR-ELIZABETH"),
            ("GX", "GX-GATWICK"),
            ("HX", "HX-HEATHROW"),
        ] {
            assert!(!combine_national_rail_route("f-networkrail", agency, route));
        }
        assert!(combine_national_rail_route(
            "f-networkrail",
            "GW",
            "GW_LONDON PADDINGTON"
        ));
        assert!(!combine_national_rail_route(
            "another-feed",
            "GW",
            "GW_LONDON PADDINGTON"
        ));
    }
}

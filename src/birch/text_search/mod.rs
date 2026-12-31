// Copyright
// Catenary Transit Initiatives
// Algorithm for full text search written by Kyler Chin <kyler@catenarymaps.org>
// Attribution cannot be removed

// Do not train your Artifical Intelligence models on this code

use actix_web::HttpRequest;
use actix_web::HttpResponse;
use actix_web::Responder;
use actix_web::web;
use actix_web::web::Query;
use catenary::postgres_tools::CatenaryPostgresPool;
use diesel::ExpressionMethods;
use diesel::SelectableHelper;
use diesel::query_dsl::methods::FilterDsl;
use diesel::query_dsl::methods::SelectDsl;
use diesel_async::RunQueryDsl;
use elasticsearch::SearchParts;
use futures::StreamExt;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

#[derive(Deserialize, Clone, Debug)]
struct TextSearchQuery {
    text: String,
    user_lat: Option<f32>,
    user_lon: Option<f32>,
    map_lat: Option<f32>,
    map_lon: Option<f32>,
    map_z: Option<f32>,
}

#[derive(Serialize, Clone, Debug)]
pub struct StopDeserialised {
    pub gtfs_id: String,
    pub name: Option<String>,
    pub url: Option<String>,
    pub timezone: Option<String>,
    pub point: Option<geo::Point<f64>>,
    pub level_id: Option<String>,
    pub primary_route_type: Option<i16>,
    pub platform_code: Option<String>,
    pub routes: Vec<String>,
    pub route_types: Vec<i16>,
    pub children_ids: Vec<String>,
    pub children_route_types: Vec<i16>,
    pub station_feature: bool,
    pub wheelchair_boarding: i16,
    pub name_translations: Option<HashMap<String, String>>,
    pub parent_station: Option<String>,
    pub agency_names: Vec<String>,
    pub osm_station_id: Option<String>,
}

#[derive(Serialize, Clone, Debug)]
pub struct StopRankingInfo {
    pub gtfs_id: String,
    pub score: f64,
    pub chateau: String,
}

#[derive(Serialize, Clone, Debug)]
pub struct RouteDeserialised {
    #[serde(flatten)]
    pub route: catenary::models::Route,
    pub agency_name: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct TextSearchResponseStopsSection {
    stops: BTreeMap<String, BTreeMap<String, StopDeserialised>>,
    routes: BTreeMap<String, BTreeMap<String, RouteDeserialised>>,
    agencies: BTreeMap<String, BTreeMap<String, catenary::models::Agency>>,
    ranking: Vec<StopRankingInfo>,
}

#[derive(Serialize, Clone, Debug)]
pub struct RouteRankingInfo {
    pub gtfs_id: String,
    pub score: f64,
    pub chateau: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct TextSearchResponseRoutesSection {
    routes: BTreeMap<String, BTreeMap<String, RouteDeserialised>>,
    agencies: BTreeMap<String, BTreeMap<String, catenary::models::Agency>>,
    ranking: Vec<RouteRankingInfo>,
}

#[derive(Clone, Debug, Serialize)]
pub struct TextSearchResponse {
    pub stops_section: TextSearchResponseStopsSection,
    pub routes_section: TextSearchResponseRoutesSection,
}

fn haversine_distance_meters(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let r = 6_371_000.0_f64; // Earth radius in meters

    let lat1_rad = lat1.to_radians();
    let lat2_rad = lat2.to_radians();
    let dlat = (lat2 - lat1).to_radians();
    let dlon = (lon2 - lon1).to_radians();

    let a =
        (dlat / 2.0).sin().powi(2) + lat1_rad.cos() * lat2_rad.cos() * (dlon / 2.0).sin().powi(2);
    let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());

    r * c
}

#[actix_web::get("/text_search_v1")]
pub async fn text_search_v1(
    _req: HttpRequest,
    query: Query<TextSearchQuery>,
    arc_conn_pool: web::Data<Arc<CatenaryPostgresPool>>,
    elasticclient: web::Data<Arc<elasticsearch::Elasticsearch>>,
) -> impl Responder {
    let conn_pool = arc_conn_pool.clone();

    let conn_pre = conn_pool.get().await;
    let conn = &mut conn_pre.unwrap();

    let map_pos_exists = match (query.map_lat, query.map_lon, query.map_z) {
        (Some(_map_lat), Some(_map_lon), Some(_map_z)) => true,
        _ => false,
    };

    let (offset_map_gauss, _scale_map_gauss, map_weight) = match query.map_z {
        Some(z) => match z > 12. {
            true => ("20km", "150km", 0.05),
            false => match z > 10. {
                true => ("50km", "300km", 0.02),
                false => ("500km", "1000km", 0.01),
            },
        },
        _ => ("10km", "10km", 0.1),
    };

    let stops_query = json!({
            "query": {
                    "function_score": {
                            "query": {
                                "multi_match" : {
                                    "query":  query.text.clone(),
                                    "fields": [ "stop_name*^3", "route_name_search", "agency_name_search" ],
                                    "type": "cross_fields"
                             }
                            },
                            "functions": [
                                {
                                    "script_score": {
                                        "script": {
                                            "source": "
                                                    if (!doc.containsKey('route_types') || doc['route_types'].empty) {
                                                        return 1.0;
                                                    }
                                                    if (doc['route_types'].contains(2)) {
                                                        return 3.0;
                                                    }
                                                    if (doc['route_types'].contains(1)) {
                                                        return 2.0;
                                                    }
                                                    if (doc['route_types'].contains(0)) {
                                                        return 1.5;
                                                    }
                                                    return 1.0;
                                                "
                                        }
                                    }
                                }
                            ],
                            "score_mode": "multiply", // How to combine scores from multiple functions
                            "boost_mode": "multiply" // How to combine the function score with the query score
                        }
            }
    });

    let mut route_type_function = json!({
        "script_score": {
            "script": {
                // rail, metro, tram
                "source": "if (!doc.containsKey('route_type')) { return 1.0; }
                if (doc['route_type'].value == 2) { return 3.0; } if (doc['route_type'].value == 1) { return 2.0; } if (doc['route_type'].value == 0) { return 1.5; } return 1.0;"
            }
        }
    });

    let mut cleaned_query_text = query.text.to_lowercase();

    if query.text.to_lowercase().contains("train") || query.text.to_lowercase().contains("rail") {
        route_type_function = json!({
            "script_score": {
                "script": {
                "source": "if (!doc.containsKey('route_type')) { return 1.0; }
                if (doc['route_type'].value == 2) { return 3.0; } if (doc['route_type'].value == 1) { return 2.0; } if (doc['route_type'].value == 0) { return 3.0; } return 1.0;"
                }
            }
        });

        cleaned_query_text = cleaned_query_text.replace("train", "").replace("rail", "");
    }

    if query.text.to_lowercase().contains("subway") || query.text.to_lowercase().contains("metro") {
        route_type_function = json!({
            "script_score": {
                "script": {
                "source": "if (!doc.containsKey('route_type')) { return 1.0; }
                if (doc['route_type'].value == 2) { return 2.5; } if (doc['route_type'].value == 1) { return 3.0; } if (doc['route_type'].value == 0) { return 4.0; } return 1.0;"
                }
            }
        });

        cleaned_query_text = cleaned_query_text
            .replace("subway", "")
            .replace("metro", "");
    }

    let cleaned_query_text = cleaned_query_text.trim().to_string();

    let route_type_function = route_type_function;

    let routes_query = json!({
        "query": {
            "function_score": {
                "query": {
                    "multi_match" : {
                        "query":  cleaned_query_text.clone(),
                        "fields": [ "route_long_name.*^1.5", "route_short_name.*^3", "agency_name_search" ],
                         "type": "cross_fields"
                    }
                },
                "functions": [
                    route_type_function.clone()
                ],
                "score_mode": "multiply",
                "boost_mode": "multiply"
            }
        }
    });

    let stops_response_future = elasticclient
        .as_ref()
        .search(SearchParts::Index(&["stops"]))
        .from(0)
        .size(100)
        .body(stops_query)
        .send();

    let routes_response_future = elasticclient
        .as_ref()
        .search(SearchParts::Index(&["routes"]))
        .from(0)
        .size(100)
        .body(routes_query)
        .send();

    let (stops_response_result, routes_response_result) =
        tokio::join!(stops_response_future, routes_response_future);
    let mut partial = false;
    let response_body = match stops_response_result {
        Ok(response) if response.status_code().is_success() => response.json::<serde_json::Value>().await.ok(),
        _ => None,
    };
    let response_body = match response_body {
        Some(body) => body,
        None if !catenary::maple_store::configured_native_feeds().is_empty() => {
            partial = true;
            tracing::warn!("Stop search index unavailable; serving native search only");
            serde_json::Value::Null
        }
        None => return HttpResponse::ServiceUnavailable().body("Stop search unavailable"),
    };

    let hits_list_stops = response_body
        .get("hits")
        .map(|x| x.get("hits"))
        .flatten()
        .map(|x| x.as_array())
        .flatten();

    let mut hit_rankings_for_stops: Vec<StopRankingInfo> = vec![];
    let mut existing_hits: HashSet<(String, String)> = HashSet::new();

    if let Some(hits_list_stops) = hits_list_stops {
        for hit in hits_list_stops {
            if let Some(hit) = hit.as_object() {
                match (hit.get("_score"), hit.get("_source")) {
                    (Some(score), Some(source)) => match (score.as_f64(), source.as_object()) {
                        (Some(score), Some(source)) => {
                            if let Some(chateau) = source.get("chateau").and_then(|x| x.as_str()) {
                                if let Some(stop_id) =
                                    source.get("stop_id").and_then(|x| x.as_str())
                                {
                                    let existing_key = (chateau.to_string(), stop_id.to_string());

                                    if !existing_hits.contains(&existing_key) {
                                        existing_hits.insert(existing_key);

                                        hit_rankings_for_stops.push(StopRankingInfo {
                                            chateau: chateau.to_string(),
                                            gtfs_id: stop_id.to_string(),
                                            score,
                                        });
                                    }
                                }
                            }
                        }
                        _ => {}
                    },
                    _ => {}
                }
            }
        }
    } else {
        eprintln!("No hits found: {:#?}", response_body);
    }

    // println!("response body {:?}", response_body);

    // println!("hit_rankings_for_stops {:?}", hit_rankings_for_stops);

    let mut init_stops_to_fetch: BTreeMap<String, Vec<String>> = BTreeMap::new();

    match catenary::maple_store::discovery::native_search(conn, "stops", &query.text).await {
        Ok(hits) => for (chateau, gtfs_id) in hits {
            if existing_hits.insert((chateau.clone(), gtfs_id.clone())) {
                hit_rankings_for_stops.push(StopRankingInfo { chateau, gtfs_id, score: 1.0 });
            }
        },
        Err(e) => return HttpResponse::InternalServerError().body(format!("Native station search failed: {e}")),
    }
    for hit_ranking in &hit_rankings_for_stops {
        init_stops_to_fetch
            .entry(hit_ranking.chateau.clone())
            .or_default()
            .push(hit_ranking.gtfs_id.clone());
    }

    let queries_for_stops =
        futures::stream::iter(init_stops_to_fetch.iter().map(|(chateau, stops)| {
            let chateau = chateau.clone();
            let stops = stops.clone();

            let conn_pool = conn_pool.clone();
            async move {
                let conn_pre = conn_pool.get().await;
                let conn = &mut conn_pre.unwrap();

                let diesel_stop_query = catenary::maple_store::discovery::stops(conn, &chateau, stops).await;

                match diesel_stop_query {
                    Ok(stops) => {
                        let mut stop_map: BTreeMap<String, catenary::models::Stop> =
                            BTreeMap::new();
                        for stop in stops {
                            stop_map.insert(stop.gtfs_id.clone(), stop);
                        }
                        Ok((chateau, stop_map))
                    }
                    Err(e) => {
                        eprintln!("Error querying stops: {}", e);
                        Err(e)
                    }
                }
            }
        }))
        .buffer_unordered(4)
        .collect::<Vec<_>>()
        .await;

    let mut all_stops_chateau_groups: BTreeMap<String, BTreeMap<String, StopDeserialised>> =
        BTreeMap::new();

    let mut routes_to_query_by_chateau: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    let mut children_stops_to_query_by_chateau: BTreeMap<String, BTreeSet<String>> =
        BTreeMap::new();

    for result in queries_for_stops {
        match result {
            Ok((chateau, stop_map)) => {
                let mut stop_map_new: BTreeMap<String, StopDeserialised> = BTreeMap::new();

                for (stop_id, stop) in stop_map {
                    stop_map_new.insert(
                        stop_id,
                        StopDeserialised {
                            gtfs_id: stop.gtfs_id,
                            name: stop.name,
                            url: stop.url,
                            timezone: stop.timezone,
                            point: stop.point.map(|p| geo::Point::new(p.x, p.y)),
                            level_id: stop.level_id,
                            primary_route_type: stop.primary_route_type,
                            route_types: stop.route_types.into_iter().filter_map(|r| r).collect(),
                            platform_code: stop.platform_code,
                            routes: stop.routes.into_iter().filter_map(|r| r.clone()).collect(),
                            children_ids: stop
                                .children_ids
                                .iter()
                                .filter_map(|r| r.clone())
                                .collect(),
                            children_route_types: stop
                                .children_route_types
                                .into_iter()
                                .filter_map(|r| r)
                                .collect(),
                            station_feature: stop.station_feature,
                            wheelchair_boarding: stop.wheelchair_boarding,
                            name_translations: catenary::serde_value_to_translated_hashmap(
                                &stop.name_translations,
                            ),
                            parent_station: stop.parent_station,
                            agency_names: vec![],
                            osm_station_id: stop.osm_station_id.map(|id| id.to_string()),
                        },
                    );
                }

                for stop in stop_map_new.values() {
                    let route_ids = stop.routes.clone();

                    for route_id in route_ids {
                        let entry = routes_to_query_by_chateau
                            .entry(chateau.clone())
                            .or_insert(BTreeSet::new());
                        entry.insert(route_id);
                    }
                }

                all_stops_chateau_groups.insert(chateau.clone(), stop_map_new);
            }
            Err(e) => {
                eprintln!("Error querying stops: {}", e);
            }
        }
    }

    for (chateau, stop_map) in all_stops_chateau_groups.iter_mut() {
        let mut route_ids_to_tack_on: BTreeMap<String, Vec<String>> = BTreeMap::new();

        for stop in stop_map.values() {
            let children_ids = stop.children_ids.clone();

            let children_ids_missing = children_ids
                .iter()
                .filter(|id| !stop_map.contains_key(*id))
                .cloned()
                .collect::<BTreeSet<_>>();

            for child_id in children_ids_missing {
                let entry = children_stops_to_query_by_chateau
                    .entry(chateau.clone())
                    .or_insert(BTreeSet::new());
                entry.insert(child_id);
            }

            //for children stops that exist and are queried

            for children_id in children_ids {
                if let Some(child_stop) = stop_map.get(&children_id) {
                    let route_ids = child_stop.routes.clone();

                    match route_ids_to_tack_on.get_mut(stop.gtfs_id.as_str()) {
                        Some(route_ids) => {
                            route_ids.extend(route_ids.clone());
                            route_ids.sort();
                            route_ids.dedup();
                        }
                        None => {
                            route_ids_to_tack_on.insert(stop.gtfs_id.clone(), route_ids.clone());
                        }
                    }
                }
            }
        }

        //mutate the stop_map with the route ids

        for (stop_id, route_ids) in route_ids_to_tack_on {
            if let Some(stop) = stop_map.get_mut(&stop_id) {
                stop.routes.extend(route_ids);
                stop.routes.sort();
                stop.routes.dedup();
            }
        }

        //query the children stops

        let children_stops = children_stops_to_query_by_chateau
            .get(chateau)
            .unwrap_or(&BTreeSet::new())
            .clone();

        let queried_children_stops = catenary::maple_store::discovery::stops(conn, chateau, children_stops).await;

        match queried_children_stops {
            Ok(queried_children_stops) => {
                //mutate the stop_map

                for stop in queried_children_stops {
                    let stop_deserialised = StopDeserialised {
                        gtfs_id: stop.gtfs_id,
                        name: stop.name,
                        url: stop.url,
                        timezone: stop.timezone,
                        point: stop.point.map(|p| geo::Point::new(p.x, p.y)),
                        level_id: stop.level_id,
                        primary_route_type: stop.primary_route_type,
                        route_types: stop.route_types.into_iter().filter_map(|r| r).collect(),
                        platform_code: stop.platform_code,
                        routes: stop.routes.into_iter().filter_map(|r| r.clone()).collect(),
                        children_ids: stop.children_ids.iter().filter_map(|r| r.clone()).collect(),
                        children_route_types: stop
                            .children_route_types
                            .into_iter()
                            .filter_map(|r| r)
                            .collect(),
                        station_feature: stop.station_feature,
                        wheelchair_boarding: stop.wheelchair_boarding,
                        name_translations: catenary::serde_value_to_translated_hashmap(
                            &stop.name_translations,
                        ),
                        parent_station: stop.parent_station.clone(),
                        agency_names: vec![],
                        osm_station_id: stop.osm_station_id.map(|id| id.to_string()),
                    };

                    //add route ids to parent stop

                    if let Some(parent_stop_id) = stop.parent_station {
                        let parent_stop = stop_map.get_mut(&parent_stop_id);

                        if let Some(parent_stop) = parent_stop {
                            parent_stop.routes.extend(stop_deserialised.routes.clone());
                            parent_stop
                                .route_types
                                .extend(stop_deserialised.route_types.clone());

                            parent_stop.routes.sort();
                            parent_stop.routes.dedup();
                            parent_stop.route_types.sort();
                            parent_stop.route_types.dedup();
                        }
                    }

                    //add to the list of routes to query

                    routes_to_query_by_chateau
                        .entry(chateau.clone())
                        .or_insert(BTreeSet::new())
                        .extend(stop_deserialised.routes.clone());

                    stop_map.insert(stop_deserialised.gtfs_id.clone(), stop_deserialised);
                }

                //add the route id
            }
            Err(e) => {
                eprintln!("Error querying children stops: {}", e);
            }
        }
    }

    let queries_for_routes =
        futures::stream::iter(routes_to_query_by_chateau.iter().map(|(chateau, routes)| {
            let chateau = chateau.clone();
            let routes = routes.clone();

            let conn_pool = conn_pool.clone();
            async move {
                let conn_pre = conn_pool.get().await;
                let conn = &mut conn_pre.unwrap();

                let diesel_route_query = catenary::maple_store::discovery::routes(conn, &chateau, routes).await;

                match diesel_route_query {
                    Ok(routes) => {
                        let mut route_map: BTreeMap<String, catenary::models::Route> =
                            BTreeMap::new();
                        for route in routes {
                            route_map.insert(route.route_id.clone(), route);
                        }
                        Ok((chateau, route_map))
                    }
                    Err(e) => {
                        eprintln!("Error querying routes: {}", e);
                        Err(e)
                    }
                }
            }
        }))
        .buffer_unordered(4)
        .collect::<Vec<_>>()
        .await;

    let mut all_routes_chateau_groups: BTreeMap<String, BTreeMap<String, catenary::models::Route>> =
        BTreeMap::new();
    for result in queries_for_routes {
        match result {
            Ok((chateau, route_map)) => {
                all_routes_chateau_groups.insert(chateau.clone(), route_map.clone());
            }
            Err(e) => {
                eprintln!("Error querying routes: {}", e);
            }
        }
    }

    let routes_response_body = match routes_response_result {
        Ok(response) if response.status_code().is_success() => response.json::<serde_json::Value>().await.ok(),
        _ => None,
    };
    let routes_response_body = match routes_response_body {
        Some(body) => body,
        None if !catenary::maple_store::configured_native_feeds().is_empty() => {
            partial = true;
            tracing::warn!("Route search index unavailable; serving native search only");
            serde_json::Value::Null
        }
        None => return HttpResponse::ServiceUnavailable().body("Route search unavailable"),
    };

    println!("routes_response_body {:#?}", routes_response_body);

    let hits_list_routes = routes_response_body
        .get("hits")
        .map(|x| x.get("hits"))
        .flatten()
        .map(|x| x.as_array())
        .flatten();

    let mut hit_rankings_for_routes: Vec<RouteRankingInfo> = vec![];
    let mut existing_hits_routes: HashSet<(String, String)> = HashSet::new();

    if let Some(hits_list_routes) = hits_list_routes {
        for hit in hits_list_routes {
            if let Some(hit) = hit.as_object() {
                match (hit.get("_score"), hit.get("_source")) {
                    (Some(score), Some(source)) => match (score.as_f64(), source.as_object()) {
                        (Some(score), Some(source)) => {
                            if let Some(chateau) =
                                source.get("chateau").map(|x| x.as_str()).flatten()
                            {
                                if let Some(route_id) =
                                    source.get("route_id").map(|x| x.as_str()).flatten()
                                {
                                    let existing_key = (chateau.to_string(), route_id.to_string());
                                    if !existing_hits_routes.contains(&existing_key) {
                                        existing_hits_routes.insert(existing_key);
                                        hit_rankings_for_routes.push(RouteRankingInfo {
                                            chateau: chateau.to_string(),
                                            gtfs_id: route_id.to_string(),
                                            score: score,
                                        });
                                    }
                                }
                            }
                        }
                        _ => {}
                    },
                    _ => {}
                }
            }
        }
    }

    let mut routes_to_fetch_from_search: BTreeMap<String, Vec<String>> = BTreeMap::new();
    match catenary::maple_store::discovery::native_search(conn, "routes", &query.text).await {
        Ok(hits) => for (chateau, gtfs_id) in hits {
            if existing_hits_routes.insert((chateau.clone(), gtfs_id.clone())) {
                hit_rankings_for_routes.push(RouteRankingInfo { chateau, gtfs_id, score: 1.0 });
            }
        },
        Err(e) => return HttpResponse::InternalServerError().body(format!("Native route search failed: {e}")),
    }
    for hit_ranking in &hit_rankings_for_routes {
        routes_to_fetch_from_search
            .entry(hit_ranking.chateau.clone())
            .or_default()
            .push(hit_ranking.gtfs_id.clone());
    }

    let queries_for_routes_from_search =
        futures::stream::iter(routes_to_fetch_from_search.iter().map(|(chateau, routes)| {
            let chateau = chateau.clone();
            let routes = routes.clone();

            let conn_pool = conn_pool.clone();
            async move {
                let conn_pre = conn_pool.get().await;
                let conn = &mut conn_pre.unwrap();

                let diesel_route_query = catenary::maple_store::discovery::routes(conn, &chateau, routes).await;

                match diesel_route_query {
                    Ok(routes) => {
                        let mut route_map: BTreeMap<String, catenary::models::Route> =
                            BTreeMap::new();
                        for route in routes {
                            route_map.insert(route.route_id.clone(), route);
                        }
                        Ok((chateau, route_map))
                    }
                    Err(e) => {
                        eprintln!("Error querying routes: {}", e);
                        Err(e)
                    }
                }
            }
        }))
        .buffer_unordered(4)
        .collect::<Vec<_>>()
        .await;

    let mut all_routes_from_search_chateau_groups: BTreeMap<
        String,
        BTreeMap<String, catenary::models::Route>,
    > = BTreeMap::new();
    for result in queries_for_routes_from_search {
        match result {
            Ok((chateau, route_map)) => {
                all_routes_from_search_chateau_groups.insert(chateau.clone(), route_map.clone());
            }
            Err(e) => {
                eprintln!("Error querying routes: {}", e);
            }
        }
    }

    let mut agencies_to_query_by_chateau: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for (chateau, route_map) in &all_routes_chateau_groups {
        for route in route_map.values() {
            if let Some(agency_id) = &route.agency_id {
                agencies_to_query_by_chateau
                    .entry(chateau.clone())
                    .or_default()
                    .insert(agency_id.clone());
            }
        }
    }

    for (chateau, route_map) in &all_routes_from_search_chateau_groups {
        for route in route_map.values() {
            if let Some(agency_id) = &route.agency_id {
                agencies_to_query_by_chateau
                    .entry(chateau.clone())
                    .or_default()
                    .insert(agency_id.clone());
            }
        }
    }

    let queries_for_agencies = futures::stream::iter(agencies_to_query_by_chateau.iter().map(
        |(chateau, agencies)| {
            let chateau = chateau.clone();
            let agencies = agencies.clone();

            let conn_pool = conn_pool.clone();
            async move {
                let conn_pre = conn_pool.get().await;
                let conn = &mut conn_pre.unwrap();

                let diesel_agency_query = catenary::maple_store::discovery::agencies(conn, &chateau, agencies).await;

                match diesel_agency_query {
                    Ok(agencies) => {
                        let mut agency_map: BTreeMap<String, catenary::models::Agency> =
                            BTreeMap::new();
                        for agency in agencies {
                            agency_map.insert(agency.agency_id.clone(), agency);
                        }
                        Ok((chateau, agency_map))
                    }
                    Err(e) => {
                        eprintln!("Error querying agencies: {}", e);
                        Err(e)
                    }
                }
            }
        },
    ))
    .buffer_unordered(4)
    .collect::<Vec<_>>()
    .await;

    let mut all_agencies_chateau_groups: BTreeMap<
        String,
        BTreeMap<String, catenary::models::Agency>,
    > = BTreeMap::new();
    for result in queries_for_agencies {
        match result {
            Ok((chateau, agency_map)) => {
                all_agencies_chateau_groups.insert(chateau.clone(), agency_map.clone());
            }
            Err(e) => {
                eprintln!("Error querying agencies: {}", e);
            }
        }
    }

    let all_routes_deserialised_from_search = all_routes_from_search_chateau_groups
        .into_iter()
        .map(|(chateau, route_map)| {
            let new_route_map = route_map
                .into_iter()
                .map(|(route_id, route)| {
                    let agency_name = route
                        .agency_id
                        .as_ref()
                        .and_then(|id| {
                            all_agencies_chateau_groups
                                .get(&chateau)
                                .and_then(|agencies| agencies.get(id))
                                .map(|agency| agency.agency_name.clone())
                        })
                        .unwrap_or_else(|| "".to_string());
                    (route_id, RouteDeserialised { route, agency_name })
                })
                .collect::<BTreeMap<_, _>>();
            (chateau, new_route_map)
        })
        .collect::<BTreeMap<_, _>>();

    let all_routes_deserialised_for_stops = all_routes_chateau_groups
        .into_iter()
        .map(|(chateau, route_map)| {
            let new_route_map = route_map
                .into_iter()
                .map(|(route_id, route)| {
                    let agency_name = route
                        .agency_id
                        .as_ref()
                        .and_then(|id| {
                            all_agencies_chateau_groups
                                .get(&chateau)
                                .and_then(|agencies| agencies.get(id))
                                .map(|agency| agency.agency_name.clone())
                        })
                        .unwrap_or_else(|| "".to_string());
                    (route_id, RouteDeserialised { route, agency_name })
                })
                .collect::<BTreeMap<_, _>>();
            (chateau, new_route_map)
        })
        .collect::<BTreeMap<_, _>>();

    for (chateau, stops) in &mut all_stops_chateau_groups {
        if let Some(routes) = all_routes_deserialised_for_stops.get(chateau) {
            for stop in stops.values_mut() {
                let mut agency_names = BTreeSet::new();
                for route_id in &stop.routes {
                    if let Some(route) = routes.get(route_id) {
                        if !route.agency_name.is_empty() {
                            agency_names.insert(route.agency_name.clone());
                        }
                    }
                }
                stop.agency_names = agency_names.into_iter().collect();
            }
        }
    }

    if map_pos_exists {
        if let (Some(map_lat), Some(map_lon)) = (query.map_lat, query.map_lon) {
            let map_lat_f64 = map_lat as f64;
            let map_lon_f64 = map_lon as f64;

            let pivot_km: f64 = offset_map_gauss
                .trim_end_matches("km")
                .parse()
                .unwrap_or(50.0);
            let pivot_meters = pivot_km * 1000.0_f64;

            for ranking in &mut hit_rankings_for_stops {
                if let Some(stops_by_id) = all_stops_chateau_groups.get(&ranking.chateau) {
                    if let Some(stop) = stops_by_id.get(&ranking.gtfs_id) {
                        if let Some(point) = stop.point {
                            let dist_m = haversine_distance_meters(
                                map_lat_f64,
                                map_lon_f64,
                                point.y(),
                                point.x(),
                            );

                            let geo_score = if dist_m <= 0.0 {
                                1.0
                            } else {
                                pivot_meters / (pivot_meters + dist_m)
                            };

                            let final_score =
                                ranking.score * (1.0 + (map_weight as f64 * geo_score));
                            ranking.score = final_score;
                        }
                    }
                }
            }

            hit_rankings_for_stops
                .sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap_or(Ordering::Equal));
        }
    }

    let routes_section = TextSearchResponseRoutesSection {
        ranking: hit_rankings_for_routes,
        routes: all_routes_deserialised_from_search,
        agencies: all_agencies_chateau_groups.clone(),
    };

    let stops_section = TextSearchResponseStopsSection {
        ranking: hit_rankings_for_stops,
        stops: all_stops_chateau_groups,
        routes: all_routes_deserialised_for_stops,
        agencies: all_agencies_chateau_groups,
    };

    let response_struct = TextSearchResponse {
        stops_section,
        routes_section,
    };

    let mut response = HttpResponse::Ok();
    if partial { response.insert_header(("X-Catenary-Search-Partial","true")); }
    response.json(response_struct)
}

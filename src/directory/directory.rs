use actix_web::{HttpResponse, Responder, get, web};
use catenary::region_names::{AgencyRegionOverrideMode, GeoKind, GeographyIndex, RegionNamesStore};
use serde::Serialize;
use sqlx::{PgPool, Row};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const REGION_CACHE_CONTROL: &str =
    "public, max-age=300, s-maxage=21600, stale-while-revalidate=86400";
const AGENCY_CACHE_CONTROL: &str =
    "public, max-age=300, s-maxage=3600, stale-while-revalidate=86400";
const ROUTE_CACHE_CONTROL: &str =
    "public, max-age=300, s-maxage=3600, stale-while-revalidate=86400";

#[derive(Debug, Serialize)]
struct DirectoryErrorResponse {
    error: String,
}

#[derive(Debug, Serialize)]
pub struct LocalizedName {
    pub locale: String,
    pub name: String,
}

#[derive(Debug, Serialize)]
pub struct RegionLink {
    pub id: String,
    pub name: String,
    pub kind: GeoKind,
    pub path: String,
    pub official_languages: Vec<String>,
    pub official_names: Vec<LocalizedName>,
}

#[derive(Debug, Serialize)]
pub struct RegionLocaleLink {
    pub locale: String,
    pub path: String,
    pub name: String,
    pub country_official: bool,
    pub region_official: bool,
}

#[derive(Debug, Serialize)]
pub struct StableLocaleLink {
    pub locale: String,
    pub path: String,
}

#[derive(Debug, Serialize)]
pub struct AgencyCard {
    pub id: String,
    pub name: String,
    pub path: String,
    pub has_rail: bool,
    pub has_tram: bool,
    pub has_metro: bool,
    pub has_ferry: bool,
    pub has_bus: bool,
    pub is_national_railway_operator: bool,
    pub primary_level_0: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct DirectoryLocalesResponse {
    pub schema_version: u32,
    pub fallback_locale: String,
    pub public_locales: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct DirectoryRootResponse {
    pub schema_version: u32,
    pub locale: String,
    pub countries: Vec<RegionLink>,
}

#[derive(Debug, Serialize)]
pub struct RegionPageRegion {
    pub id: String,
    pub name: String,
    pub kind: GeoKind,
    pub depth: usize,
    pub official_languages: Vec<String>,
    pub official_names: Vec<LocalizedName>,
    pub canonical_path: String,
}

#[derive(Debug, Serialize)]
pub struct CountryContext {
    pub id: String,
    pub name: String,
    pub official_languages: Vec<String>,
    pub official_names: Vec<LocalizedName>,
    pub path: String,
}

#[derive(Debug, Serialize)]
pub struct RegionPageResponse {
    pub schema_version: u32,
    pub canonical: bool,
    pub locale: String,
    pub region: RegionPageRegion,
    pub country: CountryContext,
    pub breadcrumbs: Vec<RegionLink>,
    pub alternate_locales: Vec<RegionLocaleLink>,
    pub children: Vec<RegionLink>,
    pub railways: Vec<AgencyCard>,
    pub national_operators: Vec<AgencyCard>,
    pub agencies: Vec<AgencyCard>,
}

#[derive(Debug, Serialize)]
pub struct RouteCard {
    pub route_key: String,
    pub chateau: String,
    pub route_id: String,
    pub short_name: Option<String>,
    pub long_name: Option<String>,
    pub route_type: i16,
    pub color: Option<String>,
    pub text_color: Option<String>,
    pub gtfs_order: Option<i64>,
    pub path: String,
}

#[derive(Debug, Serialize)]
pub struct AgencyPageAgency {
    pub id: String,
    pub name: String,
    pub has_rail: bool,
    pub has_tram: bool,
    pub has_metro: bool,
    pub has_ferry: bool,
    pub has_bus: bool,
    pub is_national_railway_operator: bool,
}

#[derive(Debug, Serialize)]
pub struct AgencyPageResponse {
    pub schema_version: u32,
    pub locale: String,
    pub canonical_path: String,
    pub agency: AgencyPageAgency,
    pub primary_region: Option<RegionLink>,
    pub regions: Vec<RegionLink>,
    pub alternate_locales: Vec<StableLocaleLink>,
    pub routes: Vec<RouteCard>,
}

#[derive(Debug, Serialize)]
pub struct RoutePageRoute {
    pub route_key: String,
    pub chateau: String,
    pub route_id: String,
    pub short_name: Option<String>,
    pub long_name: Option<String>,
    pub description: Option<String>,
    pub route_type: i16,
    pub color: Option<String>,
    pub text_color: Option<String>,
    pub url: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct RoutePageAgency {
    pub id: String,
    pub name: String,
    pub path: String,
}

#[derive(Debug, Serialize)]
pub struct RouteStop {
    pub stop_id: String,
    pub name: String,
    pub code: Option<String>,
    pub sequence: i64,
}

#[derive(Debug, Serialize)]
pub struct RouteDirectionPattern {
    pub id: String,
    pub headsign: String,
    pub direction_id: Option<bool>,
    pub stops: Vec<RouteStop>,
}

#[derive(Debug, Serialize)]
pub struct ConnectingRouteCard {
    pub chateau: String,
    pub route_id: String,
    pub short_name: Option<String>,
    pub long_name: Option<String>,
    pub route_type: i16,
    pub color: Option<String>,
    pub text_color: Option<String>,
    pub path: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct RoutePageResponse {
    pub schema_version: u32,
    pub locale: String,
    pub canonical_path: String,
    pub route: RoutePageRoute,
    pub agency: RoutePageAgency,
    pub region_breadcrumbs: Vec<RegionLink>,
    pub direction_patterns: Vec<RouteDirectionPattern>,
    pub connections_per_stop: BTreeMap<String, Vec<ConnectingRouteCard>>,
    pub alternate_locales: Vec<StableLocaleLink>,
    pub map_deeplink: String,
}

#[derive(Debug)]
struct UnifiedAgencyDb {
    id: String,
    name: String,
    primary_level_0: Option<String>,
    primary_level_1: Option<String>,
    level_0s: Vec<String>,
    level_1s: Vec<String>,
    has_rail: bool,
    has_tram: bool,
    has_metro: bool,
    has_ferry: bool,
    has_bus: bool,
    is_national_railway_operator: bool,
}

#[derive(Debug)]
struct RouteDb {
    url_slug_for_unified_agency: Option<String>,
    onestop_feed_id: String,
    chateau: String,
    route_id: String,
    short_name: Option<String>,
    long_name: Option<String>,
    description: Option<String>,
    route_type: i16,
    url: Option<String>,
    agency_id: Option<String>,
    color: Option<String>,
    text_color: Option<String>,
    gtfs_order: Option<i64>,
}

fn json_error(status: actix_web::http::StatusCode, message: impl Into<String>) -> HttpResponse {
    HttpResponse::build(status).json(DirectoryErrorResponse {
        error: message.into(),
    })
}

fn json_cached<T: Serialize>(body: T, cache_control: &'static str) -> HttpResponse {
    HttpResponse::Ok()
        .insert_header(("Cache-Control", cache_control))
        .json(body)
}

fn locale_supported(index: &GeographyIndex, locale: &str) -> bool {
    locale == index.config().fallback_locale.as_str()
        || index
            .config()
            .public_locales
            .iter()
            .any(|candidate| candidate == locale)
}

fn official_names(index: &GeographyIndex, id: &str) -> Vec<LocalizedName> {
    let Some(node) = index.node(id) else {
        return Vec::new();
    };

    node.official_languages
        .iter()
        .filter_map(|locale| {
            node.names.get(locale).map(|name| LocalizedName {
                locale: locale.clone(),
                name: name.clone(),
            })
        })
        .collect()
}

fn localized_region_path(index: &GeographyIndex, id: &str, locale: &str) -> Option<String> {
    let parts = index.localized_path(id, locale).ok()?;
    Some(format!("/{locale}/region/{}", parts.join("/")))
}

fn build_region_link(index: &GeographyIndex, id: &str, locale: &str) -> Option<RegionLink> {
    let node = index.node(id)?;
    Some(RegionLink {
        id: id.to_string(),
        name: index.name(id, locale)?.to_string(),
        kind: node.kind.clone(),
        path: localized_region_path(index, id, locale)?,
        official_languages: node.official_languages.clone(),
        official_names: official_names(index, id),
    })
}

fn agency_path(locale: &str, unified_agency_id: &str) -> String {
    format!(
        "/{locale}/agency/{}",
        urlencoding::encode(unified_agency_id)
    )
}

fn route_path(locale: &str, unified_agency_id: &str, route_key: &str) -> String {
    format!(
        "{}/route/{}",
        agency_path(locale, unified_agency_id),
        urlencoding::encode(route_key)
    )
}

fn region_locale_links(
    index: &GeographyIndex,
    region_id: &str,
    country_id: &str,
) -> Vec<RegionLocaleLink> {
    let Some(region) = index.node(region_id) else {
        return Vec::new();
    };
    let Some(country) = index.node(country_id) else {
        return Vec::new();
    };

    index
        .config()
        .public_locales
        .iter()
        .filter_map(|locale| {
            Some(RegionLocaleLink {
                locale: locale.clone(),
                path: localized_region_path(index, region_id, locale)?,
                name: index.name(region_id, locale)?.to_string(),
                country_official: country.official_languages.contains(locale),
                region_official: region.official_languages.contains(locale),
            })
        })
        .collect()
}

fn stable_locale_links(
    index: &GeographyIndex,
    path_for_locale: impl Fn(&str) -> String,
) -> Vec<StableLocaleLink> {
    index
        .config()
        .public_locales
        .iter()
        .map(|locale| StableLocaleLink {
            locale: locale.clone(),
            path: path_for_locale(locale),
        })
        .collect()
}

fn inferred_direct_region_ids(agency: &UnifiedAgencyDb) -> Vec<String> {
    if !agency.level_1s.is_empty() {
        return agency.level_1s.clone();
    }
    if let Some(primary_level_1) = &agency.primary_level_1 {
        return vec![primary_level_1.clone()];
    }
    if !agency.level_0s.is_empty() {
        return agency.level_0s.clone();
    }
    agency.primary_level_0.iter().cloned().collect()
}

fn configured_region_ids(store: &RegionNamesStore, agency: &UnifiedAgencyDb) -> Vec<String> {
    let inferred = inferred_direct_region_ids(agency);
    let Some(configured) = store.agency_overrides.get(&agency.id) else {
        return inferred;
    };

    match configured.mode {
        AgencyRegionOverrideMode::Lock => configured.regions.clone(),
        AgencyRegionOverrideMode::Augment => {
            let mut result = inferred;
            for region in &configured.regions {
                if !result.contains(region) {
                    result.push(region.clone());
                }
            }
            result
        }
    }
}

fn single_region_id_at_depth(
    store: &RegionNamesStore,
    agency: &UnifiedAgencyDb,
    depth: usize,
) -> Option<String> {
    let mut ids = BTreeSet::new();

    let inferred = match depth {
        0 => &agency.level_0s,
        1 => &agency.level_1s,
        _ => return None,
    };
    ids.extend(inferred.iter().cloned());

    if let Some(configured) = store.agency_overrides.get(&agency.id) {
        if configured.mode == AgencyRegionOverrideMode::Lock {
            ids.clear();
        }

        for region_id in &configured.regions {
            if store
                .geography
                .node(region_id)
                .is_some_and(|node| node.depth == depth)
            {
                ids.insert(region_id.clone());
            }
        }
    }

    if ids.len() == 1 {
        ids.into_iter().next()
    } else {
        None
    }
}

fn primary_region_id_at_depth(
    store: &RegionNamesStore,
    agency: &UnifiedAgencyDb,
    depth: usize,
) -> Option<String> {
    if let Some(configured) = store.agency_overrides.get(&agency.id) {
        if let Some(primary) = &configured.primary_region {
            if store
                .geography
                .node(primary)
                .is_some_and(|node| node.depth == depth)
            {
                return Some(primary.clone());
            }
        }
    }

    let explicit = match depth {
        0 => agency.primary_level_0.clone(),
        1 => agency.primary_level_1.clone(),
        _ => None,
    };

    explicit.or_else(|| single_region_id_at_depth(store, agency, depth))
}

fn primary_region_id(store: &RegionNamesStore, agency: &UnifiedAgencyDb) -> Option<String> {
    primary_region_id_at_depth(store, agency, 1)
        .or_else(|| primary_region_id_at_depth(store, agency, 0))
}

fn agency_region_breadcrumbs(
    store: &RegionNamesStore,
    agency: &UnifiedAgencyDb,
    locale: &str,
) -> Vec<RegionLink> {
    let country_id = primary_region_id_at_depth(store, agency, 0);
    let level_1_id = primary_region_id_at_depth(store, agency, 1).filter(|region_id| {
        country_id.as_deref().map_or(true, |country_id| {
            region_is_in_country(&store.geography, region_id, country_id)
        })
    });

    [country_id, level_1_id]
        .into_iter()
        .flatten()
        .filter_map(|id| build_region_link(&store.geography, &id, locale))
        .collect()
}

fn region_is_in_country(index: &GeographyIndex, region_id: &str, country_id: &str) -> bool {
    index
        .lineage_ids(region_id)
        .ok()
        .and_then(|lineage| lineage.into_iter().next())
        .is_some_and(|root| root == country_id)
}

fn agency_relevant_to_country(
    store: &RegionNamesStore,
    agency: &UnifiedAgencyDb,
    country_id: &str,
) -> bool {
    configured_region_ids(store, agency)
        .iter()
        .any(|region| region_is_in_country(&store.geography, region, country_id))
        || agency.primary_level_0.as_deref() == Some(country_id)
        || agency.level_0s.iter().any(|region| region == country_id)
}

fn agency_directly_assigned_to_region(
    store: &RegionNamesStore,
    agency: &UnifiedAgencyDb,
    region_id: &str,
) -> bool {
    let Some(node) = store.geography.node(region_id) else {
        return false;
    };

    if let Some(configured) = store.agency_overrides.get(&agency.id) {
        if configured.regions.iter().any(|region| region == region_id) {
            return true;
        }
        if configured.mode == AgencyRegionOverrideMode::Lock {
            return false;
        }
    }

    match node.depth {
        0 => {
            agency.level_1s.is_empty()
                && agency.primary_level_1.is_none()
                && (agency.primary_level_0.as_deref() == Some(region_id)
                    || agency.level_0s.iter().any(|region| region == region_id))
        }
        1 => {
            agency.primary_level_1.as_deref() == Some(region_id)
                || agency.level_1s.iter().any(|region| region == region_id)
        }
        _ => false,
    }
}

fn agency_card(agency: &UnifiedAgencyDb, locale: &str) -> AgencyCard {
    AgencyCard {
        id: agency.id.clone(),
        name: agency.name.clone(),
        path: agency_path(locale, &agency.id),
        has_rail: agency.has_rail,
        has_tram: agency.has_tram,
        has_metro: agency.has_metro,
        has_ferry: agency.has_ferry,
        has_bus: agency.has_bus,
        is_national_railway_operator: agency.is_national_railway_operator,
        primary_level_0: agency.primary_level_0.clone(),
    }
}

async fn fetch_country_agency_candidates(
    pool: &PgPool,
    country_id: &str,
    country_level_1_ids: &[String],
) -> Result<Vec<UnifiedAgencyDb>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        SELECT
            id,
            name,
            primary_level_0,
            primary_level_1,
            COALESCE(array_remove(level_0s, NULL::text), ARRAY[]::text[]) AS level_0s_clean,
            COALESCE(array_remove(level_1s, NULL::text), ARRAY[]::text[]) AS level_1s_clean,
            has_rail,
            has_tram,
            has_metro,
            has_ferry,
            has_bus,
            is_national_railway_operator
        FROM gtfs.unified_agency
        WHERE primary_level_0 = $1
           OR level_0s @> ARRAY[$1]::text[]
           OR primary_level_1 = ANY($2::text[])
           OR level_1s && $2::text[]
        ORDER BY name, id
        "#,
    )
    .bind(country_id)
    .bind(country_level_1_ids.to_vec())
    .fetch_all(pool)
    .await?;

    rows.iter().map(unified_agency_from_row).collect()
}

async fn fetch_unified_agency(
    pool: &PgPool,
    unified_agency_id: &str,
) -> Result<Option<UnifiedAgencyDb>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        SELECT
            id,
            name,
            primary_level_0,
            primary_level_1,
            COALESCE(array_remove(level_0s, NULL::text), ARRAY[]::text[]) AS level_0s_clean,
            COALESCE(array_remove(level_1s, NULL::text), ARRAY[]::text[]) AS level_1s_clean,
            has_rail,
            has_tram,
            has_metro,
            has_ferry,
            has_bus,
            is_national_railway_operator
        FROM gtfs.unified_agency
        WHERE id = $1
        LIMIT 1
        "#,
    )
    .bind(unified_agency_id)
    .fetch_optional(pool)
    .await?;

    row.as_ref().map(unified_agency_from_row).transpose()
}

fn unified_agency_from_row(row: &sqlx::postgres::PgRow) -> Result<UnifiedAgencyDb, sqlx::Error> {
    Ok(UnifiedAgencyDb {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        primary_level_0: row.try_get("primary_level_0")?,
        primary_level_1: row.try_get("primary_level_1")?,
        level_0s: row.try_get("level_0s_clean")?,
        level_1s: row.try_get("level_1s_clean")?,
        has_rail: row.try_get("has_rail")?,
        has_tram: row.try_get("has_tram")?,
        has_metro: row.try_get("has_metro")?,
        has_ferry: row.try_get("has_ferry")?,
        has_bus: row.try_get("has_bus")?,
        is_national_railway_operator: row.try_get("is_national_railway_operator")?,
    })
}

// A server-side timeout also stops work when a client abandons the request.
// SET LOCAL is scoped to this transaction and cannot leak into the shared pool.
async fn directory_route_transaction(
    pool: &PgPool,
) -> Result<sqlx::Transaction<'_, sqlx::Postgres>, sqlx::Error> {
    let mut transaction = pool.begin().await?;
    sqlx::query("SET LOCAL statement_timeout = '5s'")
        .execute(&mut *transaction)
        .await?;
    Ok(transaction)
}

async fn fetch_routes_for_unified_agency(
    pool: &PgPool,
    unified_agency_id: &str,
) -> Result<Vec<RouteDb>, sqlx::Error> {
    let mut transaction = directory_route_transaction(pool).await?;
    let rows = sqlx::query(include_str!("sql/directory_agency_routes.sql"))
        .bind(unified_agency_id)
        .fetch_all(&mut *transaction)
        .await?;
    transaction.commit().await?;

    rows.iter().map(route_from_row).collect()
}

fn route_from_row(row: &sqlx::postgres::PgRow) -> Result<RouteDb, sqlx::Error> {
    Ok(RouteDb {
        url_slug_for_unified_agency: row.try_get("url_slug_for_unified_agency")?,
        onestop_feed_id: row.try_get("onestop_feed_id")?,
        chateau: row.try_get("chateau")?,
        route_id: row.try_get("route_id")?,
        short_name: row.try_get("short_name")?,
        long_name: row.try_get("long_name")?,
        description: row.try_get("gtfs_desc")?,
        route_type: row.try_get("route_type")?,
        url: row.try_get("url")?,
        agency_id: row.try_get("agency_id")?,
        color: row.try_get("color")?,
        text_color: row.try_get("text_color")?,
        gtfs_order: row.try_get("gtfs_order")?,
    })
}

async fn fetch_route(
    pool: &PgPool,
    chateau: &str,
    route_id: &str,
) -> Result<Option<RouteDb>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        SELECT
            url_slug_for_unified_agency,
            onestop_feed_id,
            chateau,
            route_id,
            short_name,
            long_name,
            gtfs_desc,
            route_type,
            url,
            agency_id,
            color,
            text_color,
            gtfs_order::bigint AS gtfs_order
        FROM gtfs.routes
        WHERE chateau = $1 AND route_id = $2
        ORDER BY gtfs_order NULLS LAST, onestop_feed_id
        LIMIT 1
        "#,
    )
    .bind(chateau)
    .bind(route_id)
    .fetch_optional(pool)
    .await?;

    if let Some(row) = row.as_ref() { return route_from_row(row).map(Some); }
    let native_feeds = catenary::maple_store::configured_native_feeds();
    if native_feeds.is_empty() { return Ok(None); }
    let registered = sqlx::query_scalar::<_,String>(
        "SELECT DISTINCT onestop_feed_id FROM gtfs.source_registry WHERE onestop_feed_id=ANY($1)")
        .bind(&native_feeds).fetch_all(pool).await?.into_iter().collect();
    let routes = catenary::maple_store::discovery::native_routes_excluding_registered(Some(chateau),None,Some(route_id),&registered)
        .map_err(|e| sqlx::Error::Protocol(e.to_string()))?;
    Ok(routes.into_iter().next().map(|r| RouteDb {
        url_slug_for_unified_agency:r.url_slug_for_unified_agency,onestop_feed_id:r.onestop_feed_id,
        chateau:r.chateau,route_id:r.route_id,short_name:r.short_name,long_name:r.long_name,description:r.gtfs_desc,
        route_type:r.route_type,url:r.url,agency_id:r.agency_id,color:r.color,text_color:r.text_color,
        gtfs_order:r.gtfs_order.map(i64::from),
    }))
}

async fn fetch_route_agency(
    pool: &PgPool,
    route: &RouteDb,
) -> Result<Option<(String, String)>, sqlx::Error> {
    let row = sqlx::query(
        r#"
        WITH feed_agencies AS (
            SELECT DISTINCT a.agency_id, a.unified_agency_id
            FROM gtfs.agencies a
            WHERE a.chateau = $1
              AND a.static_onestop_id = $2
        ),
        feed_count AS (
            SELECT COUNT(*) AS agency_count
            FROM feed_agencies
        )
        SELECT f.unified_agency_id, u.name
        FROM feed_agencies f
        CROSS JOIN feed_count c
        JOIN gtfs.unified_agency u ON u.id = f.unified_agency_id
        WHERE ($3::text IS NOT NULL AND f.agency_id = $3)
           OR ($3::text IS NULL AND c.agency_count = 1)
        LIMIT 1
        "#,
    )
    .bind(&route.chateau)
    .bind(&route.onestop_feed_id)
    .bind(route.agency_id.as_deref())
    .fetch_optional(pool)
    .await?;

    row.map(|row| Ok((row.try_get("unified_agency_id")?, row.try_get("name")?)))
        .transpose()
}

async fn fetch_direction_patterns(
    pool: &PgPool,
    chateau: &str,
    route_id: &str,
) -> Result<Vec<RouteDirectionPattern>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        WITH picked_patterns AS (
            SELECT DISTINCT ON (direction_pattern_id)
                direction_pattern_id,
                headsign_or_destination,
                direction_id,
                onestop_feed_id,
                attempt_id,
                source_id
            FROM gtfs.source_direction_pattern_meta
            WHERE chateau = $1 AND route_id = $2
            ORDER BY direction_pattern_id, onestop_feed_id, attempt_id
        )
        SELECT
            p.direction_pattern_id,
            p.headsign_or_destination,
            p.direction_id,
            d.stop_id,
            d.stop_sequence::bigint AS stop_sequence,
            COALESCE(s.displayname, s.name, d.stop_id) AS stop_name,
            s.code AS stop_code
        FROM picked_patterns p
        JOIN gtfs.source_direction_pattern d
          ON d.chateau = $1
         AND d.direction_pattern_id = p.direction_pattern_id
         AND d.source_id = p.source_id
        LEFT JOIN gtfs.source_stops s
          ON s.chateau = d.chateau
         AND s.source_id = d.source_id
         AND s.gtfs_id = d.stop_id
        ORDER BY p.direction_pattern_id, d.stop_sequence
        "#,
    )
    .bind(chateau)
    .bind(route_id)
    .fetch_all(pool)
    .await?;

    let mut patterns: BTreeMap<String, RouteDirectionPattern> = BTreeMap::new();
    for row in rows {
        let pattern_id: String = row.try_get("direction_pattern_id")?;
        let pattern = patterns
            .entry(pattern_id.clone())
            .or_insert_with(|| RouteDirectionPattern {
                id: pattern_id,
                headsign: row
                    .try_get::<String, _>("headsign_or_destination")
                    .unwrap_or_default(),
                direction_id: row.try_get("direction_id").ok().flatten(),
                stops: Vec::new(),
            });

        pattern.stops.push(RouteStop {
            stop_id: row.try_get("stop_id")?,
            name: row.try_get("stop_name")?,
            code: row.try_get("stop_code")?,
            sequence: row.try_get("stop_sequence")?,
        });
    }

    Ok(patterns.into_values().collect())
}

// Find route connections for all stops with one spatial query. Nearby platforms
// can belong to other GTFS feeds/chateaux, so use both identities.
async fn fetch_route_connections(
    pool: &PgPool,
    chateau: &str,
    route_id: &str,
    input_route_type: i16,
    locale: &str,
    patterns: &[RouteDirectionPattern],
) -> Result<BTreeMap<String, Vec<ConnectingRouteCard>>, sqlx::Error> {
    let stop_ids: Vec<String> = patterns
        .iter()
        .flat_map(|pattern| pattern.stops.iter().map(|stop| stop.stop_id.clone()))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if stop_ids.is_empty() {
        return Ok(BTreeMap::new());
    }

    // Combine exact-stop services with the same mode-dependent transfer
    // distances as route_info::connections_lookup. The broad 0.006-degree
    // spatial search is followed by a distance-in-metres filter. Exact-stop
    // transfers do not depend on geometry.
    let rows = sqlx::query(
        r#"
         WITH base AS (
             -- Follow the feed/attempt selected for the displayed route's
             -- direction patterns, rather than an arbitrary stop version.
             SELECT DISTINCT
                 d.stop_id AS gtfs_id,
                 d.chateau,
                 d.source_id,
                 s.point,
                 s.allowed_spatial_query
             FROM gtfs.source_direction_pattern_meta p
             JOIN gtfs.source_direction_pattern d
               ON d.chateau = p.chateau
              AND d.source_id = p.source_id
              AND d.direction_pattern_id = p.direction_pattern_id
             LEFT JOIN gtfs.source_stops s
               ON s.chateau = d.chateau
              AND s.source_id = d.source_id
              AND s.gtfs_id = d.stop_id
             WHERE p.chateau = $1
               AND p.route_id = $3
               AND d.stop_id = ANY($2)
         ),
         candidate_routes AS (
             -- Exact GTFS stop identity: do not require coordinates,
             -- allowed_spatial_query, or a populated stops.routes array.
             SELECT DISTINCT
                 b.gtfs_id AS base_stop_id,
                 m.chateau,
                 m.source_id,
                 m.route_id
             FROM base b
             JOIN gtfs.source_direction_pattern d
               ON d.chateau = b.chateau
              AND d.source_id = b.source_id
              AND d.stop_id = b.gtfs_id
             JOIN gtfs.source_direction_pattern_meta m
               ON m.chateau = d.chateau
              AND m.source_id = d.source_id
              AND m.direction_pattern_id = d.direction_pattern_id
             WHERE m.route_id IS NOT NULL

             UNION

             -- Retain transfers to nearby platforms and neighboring stops.
             SELECT
                 b.gtfs_id AS base_stop_id,
                 nearby.chateau,
                 nearby.source_id,
                 unnest(nearby.routes) AS route_id
             FROM base b
             JOIN gtfs.source_stops nearby
               ON b.point IS NOT NULL
              AND b.allowed_spatial_query = TRUE
              AND nearby.allowed_spatial_query = TRUE
              AND nearby.point && ST_Expand(b.point, 0.006)
              AND ST_DWithin(nearby.point, b.point, 0.006)
              AND ST_DistanceSphere(nearby.point, b.point) <=
                  CASE
                      WHEN $4 IN (0, 1) THEN
                          CASE nearby.primary_route_type
                              WHEN 3 THEN 150.0
                              WHEN 0 THEN 200.0
                              WHEN 1 THEN 200.0
                              WHEN 2 THEN 400.0
                              ELSE 300.0
                          END
                      WHEN $4 = 2 THEN
                          CASE nearby.primary_route_type
                              WHEN 3 THEN 200.0
                              WHEN 0 THEN 300.0
                              WHEN 1 THEN 300.0
                              WHEN 2 THEN 300.0
                              ELSE 300.0
                          END
                      ELSE
                          CASE nearby.primary_route_type
                              WHEN 3 THEN 150.0
                              WHEN 0 THEN 200.0
                              WHEN 1 THEN 200.0
                              WHEN 2 THEN 300.0
                              ELSE 300.0
                          END
                  END
         )
         SELECT DISTINCT
             c.base_stop_id,
             r.chateau,
             r.route_id,
             r.short_name,
             r.long_name,
             r.route_type,
             r.color,
             r.text_color,
             a.unified_agency_id,
             r.url_slug_for_unified_agency
         FROM candidate_routes c
         JOIN gtfs.source_routes r
           ON r.chateau = c.chateau
          AND r.source_id = c.source_id
          AND r.route_id = c.route_id
         LEFT JOIN gtfs.source_agencies a
           ON a.source_id = r.source_id
          AND a.chateau = r.chateau
          AND a.agency_id = r.agency_id
         WHERE NOT (r.chateau = $1 AND r.route_id = $3)
           AND r.route_type NOT BETWEEN 200 AND 209
         "#,
    )
    .bind(chateau)
    .bind(&stop_ids)
    .bind(route_id)
    .bind(input_route_type)
    .fetch_all(pool)
    .await?;

    let mut result: BTreeMap<String, BTreeMap<(String, String), ConnectingRouteCard>> =
        BTreeMap::new();
    for row in rows {
        let stop_id: String = row.try_get("base_stop_id")?;
        let connection_chateau: String = row.try_get("chateau")?;
        let connection_route: String = row.try_get("route_id")?;
        let agency_id: Option<String> = row.try_get("unified_agency_id")?;
        let slug: Option<String> = row.try_get("url_slug_for_unified_agency")?;
        let path = agency_id
            .zip(slug)
            .map(|(agency, slug)| route_path(locale, &agency, &slug));
        let card = ConnectingRouteCard {
            chateau: connection_chateau.clone(),
            route_id: connection_route.clone(),
            short_name: row.try_get("short_name")?,
            long_name: row.try_get("long_name")?,
            route_type: row.try_get("route_type")?,
            color: row.try_get("color")?,
            text_color: row.try_get("text_color")?,
            path,
        };
        let entry = result.entry(stop_id).or_default();
        entry
            .entry((connection_chateau, connection_route))
            .and_modify(|previous| {
                if previous.path.is_none() && card.path.is_some() {
                    previous.path = card.path.clone();
                }
            })
            .or_insert(card);
    }
    Ok(result
        .into_iter()
        .map(|(stop, routes)| {
            let mut routes: Vec<_> = routes.into_values().collect();
            routes.sort_by(|a, b| {
                a.route_type
                    .cmp(&b.route_type)
                    .then_with(|| a.short_name.cmp(&b.short_name))
                    .then_with(|| a.route_id.cmp(&b.route_id))
            });
            (stop, routes)
        })
        .collect())
}

async fn resolve_route_slug(
    pool: &PgPool,
    unified_agency_id: &str,
    route_slug: &str,
) -> Result<Option<(String, String)>, sqlx::Error> {
    let mut transaction = directory_route_transaction(pool).await?;
    let row = sqlx::query(include_str!("sql/directory_resolve_route_slug.sql"))
        .bind(unified_agency_id)
        .bind(route_slug)
        .fetch_optional(&mut *transaction)
        .await?;
    transaction.commit().await?;

    row.map(|row| Ok((row.try_get("chateau")?, row.try_get("route_id")?)))
        .transpose()
}

#[get("/directory/v1/locales")]
pub async fn directory_locales(store: web::Data<Arc<RegionNamesStore>>) -> impl Responder {
    json_cached(
        DirectoryLocalesResponse {
            schema_version: 1,
            fallback_locale: store.geography.config().fallback_locale.clone(),
            public_locales: store.geography.config().public_locales.clone(),
        },
        REGION_CACHE_CONTROL,
    )
}

#[get("/directory/v1/regions/{locale}")]
pub async fn directory_regions(
    path: web::Path<String>,
    store: web::Data<Arc<RegionNamesStore>>,
) -> impl Responder {
    let locale = path.into_inner();
    if !locale_supported(&store.geography, &locale) {
        return json_error(
            actix_web::http::StatusCode::NOT_FOUND,
            "unsupported directory locale",
        );
    }

    let mut countries = store
        .geography
        .roots()
        .filter_map(|node| build_region_link(&store.geography, &node.id, &locale))
        .collect::<Vec<_>>();
    countries.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));

    json_cached(
        DirectoryRootResponse {
            schema_version: 1,
            locale,
            countries,
        },
        REGION_CACHE_CONTROL,
    )
}

#[get("/directory/v1/region/{locale}/{tail:.*}")]
pub async fn directory_region(
    path: web::Path<(String, String)>,
    store: web::Data<Arc<RegionNamesStore>>,
    pool: web::Data<Arc<PgPool>>,
) -> impl Responder {
    let (locale, tail) = path.into_inner();
    if !locale_supported(&store.geography, &locale) {
        return json_error(
            actix_web::http::StatusCode::NOT_FOUND,
            "unsupported directory locale",
        );
    }

    let slugs = tail
        .split('/')
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>();
    if slugs.is_empty() {
        return json_error(
            actix_web::http::StatusCode::BAD_REQUEST,
            "region path is empty",
        );
    }

    let Some(resolved) = store.geography.resolve_path(&locale, &slugs) else {
        return json_error(
            actix_web::http::StatusCode::NOT_FOUND,
            "region path was not found",
        );
    };
    let Some(region_node) = store.geography.node(&resolved.region_id) else {
        return json_error(
            actix_web::http::StatusCode::NOT_FOUND,
            "region was not found",
        );
    };

    let lineage = match store.geography.lineage_ids(&region_node.id) {
        Ok(lineage) => lineage,
        Err(error) => {
            return json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                error.to_string(),
            );
        }
    };
    let Some(country_id) = lineage.first().cloned() else {
        return json_error(
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
            "region has no root country",
        );
    };

    let Some(canonical_path) = localized_region_path(&store.geography, &region_node.id, &locale)
    else {
        return json_error(
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
            "region has no localized canonical path",
        );
    };

    let Some(country_link) = build_region_link(&store.geography, &country_id, &locale) else {
        return json_error(
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
            "country could not be localized",
        );
    };

    let mut children = store
        .geography
        .children_of(&region_node.id)
        .into_iter()
        .filter_map(|child| build_region_link(&store.geography, &child.id, &locale))
        .collect::<Vec<_>>();
    children.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));

    let breadcrumbs = lineage
        .iter()
        .filter_map(|id| build_region_link(&store.geography, id, &locale))
        .collect::<Vec<_>>();

    let is_country_page = region_node.depth == 0;
    // Pass the configured level-1 IDs into PostgreSQL instead of doing a
    // prefix scan over every level_1s array. This keeps the candidate query
    // exact and lets the GIN level_1s index service the overlap predicate.
    let country_level_1_ids = store
        .geography
        .children_of(&country_id)
        .into_iter()
        .filter(|node| node.depth == 1)
        .map(|node| node.id.clone())
        .collect::<Vec<_>>();
    let agency_candidates = match fetch_country_agency_candidates(
        pool.get_ref().as_ref(),
        &country_id,
        &country_level_1_ids,
    )
    .await
    {
        Ok(agencies) => agencies,
        Err(error) => {
            eprintln!("directory region agency query failed: {error}");
            return json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "could not query transit agencies",
            );
        }
    };

    let mut railways = Vec::new();
    let mut national_operators = Vec::new();
    let mut agencies = Vec::new();
    for agency in agency_candidates {
        let relevant_to_country =
            agency_relevant_to_country(store.get_ref().as_ref(), &agency, &country_id);
        let is_home_national_operator = agency.is_national_railway_operator
            && agency.primary_level_0.as_deref() == Some(country_id.as_str());

        // A level-0 page should surface every railway that is relevant to the
        // country before the administrative subdivisions. This intentionally
        // includes regional and cross-border rail operators, not only agencies
        // marked as a national railway operator.
        if is_country_page && agency.has_rail && relevant_to_country {
            railways.push(agency_card(&agency, &locale));
        }

        // National-operator status is scoped to the operator's home country.
        // Cross-border service still makes the operator a railway in the
        // visited country, but does not make it that country's national railway.
        if is_country_page && is_home_national_operator {
            national_operators.push(agency_card(&agency, &locale));
        }

        if agency_directly_assigned_to_region(store.get_ref().as_ref(), &agency, &region_node.id)
            && !(is_country_page && agency.has_rail)
        {
            agencies.push(agency_card(&agency, &locale));
        }
    }
    railways.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
    national_operators.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
    agencies.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));

    let country_node = store
        .geography
        .node(&country_id)
        .expect("lineage root exists");
    let region_name = store
        .geography
        .name(&region_node.id, &locale)
        .unwrap_or(&region_node.id)
        .to_string();

    json_cached(
        RegionPageResponse {
            schema_version: 1,
            canonical: resolved.canonical,
            locale: locale.clone(),
            region: RegionPageRegion {
                id: region_node.id.clone(),
                name: region_name,
                kind: region_node.kind.clone(),
                depth: region_node.depth,
                official_languages: region_node.official_languages.clone(),
                official_names: official_names(&store.geography, &region_node.id),
                canonical_path,
            },
            country: CountryContext {
                id: country_id.clone(),
                name: country_link.name,
                official_languages: country_node.official_languages.clone(),
                official_names: official_names(&store.geography, &country_id),
                path: country_link.path,
            },
            breadcrumbs,
            alternate_locales: region_locale_links(&store.geography, &region_node.id, &country_id),
            children,
            railways,
            national_operators,
            agencies,
        },
        REGION_CACHE_CONTROL,
    )
}

#[get("/directory/v1/agency/{locale}/{unified_agency_id}")]
pub async fn directory_agency(
    path: web::Path<(String, String)>,
    store: web::Data<Arc<RegionNamesStore>>,
    pool: web::Data<Arc<PgPool>>,
) -> impl Responder {
    let (locale, unified_agency_id) = path.into_inner();
    if !locale_supported(&store.geography, &locale) {
        return json_error(
            actix_web::http::StatusCode::NOT_FOUND,
            "unsupported directory locale",
        );
    }

    let agency = match fetch_unified_agency(pool.get_ref().as_ref(), &unified_agency_id).await {
        Ok(Some(agency)) => agency,
        Ok(None) => {
            return json_error(
                actix_web::http::StatusCode::NOT_FOUND,
                "unified agency was not found",
            );
        }
        Err(error) => {
            eprintln!("directory agency query failed: {error}");
            return json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "could not query unified agency",
            );
        }
    };

    let mut region_ids = configured_region_ids(store.get_ref().as_ref(), &agency);
    region_ids.retain(|id| store.geography.contains(id));
    region_ids.sort();
    region_ids.dedup();

    let mut regions = region_ids
        .iter()
        .filter_map(|id| build_region_link(&store.geography, id, &locale))
        .collect::<Vec<_>>();
    regions.sort_by(|a, b| {
        let depth_a = store
            .geography
            .node(&a.id)
            .map_or(usize::MAX, |node| node.depth);
        let depth_b = store
            .geography
            .node(&b.id)
            .map_or(usize::MAX, |node| node.depth);
        depth_a
            .cmp(&depth_b)
            .then_with(|| a.name.cmp(&b.name))
            .then_with(|| a.id.cmp(&b.id))
    });

    let primary_region = primary_region_id(store.get_ref().as_ref(), &agency)
        .filter(|id| store.geography.contains(id))
        .and_then(|id| build_region_link(&store.geography, &id, &locale));

    let mut routes =
        match fetch_routes_for_unified_agency(pool.get_ref().as_ref(), &agency.id).await {
            Ok(routes) => routes,
            Err(error) => {
                eprintln!("directory route list query failed: {error}");
                return json_error(
                    actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                    "could not query agency routes",
                );
            }
        };
    routes.sort_by(|a, b| {
        a.route_type
            .cmp(&b.route_type)
            .then_with(|| a.gtfs_order.cmp(&b.gtfs_order))
            .then_with(|| a.short_name.cmp(&b.short_name))
            .then_with(|| a.long_name.cmp(&b.long_name))
            .then_with(|| a.route_id.cmp(&b.route_id))
    });

    let mut seen_route_ids = BTreeSet::new();

    let route_cards = routes
        .into_iter()
        .filter_map(|route| {
            if !seen_route_ids.insert(route.route_id.clone()) {
                return None;
            }
            let route_key = route
                .url_slug_for_unified_agency
                .unwrap_or_else(|| route.route_id.clone());
            Some(RouteCard {
                route_key: route_key.clone(),
                chateau: route.chateau,
                route_id: route.route_id,
                short_name: route.short_name,
                long_name: route.long_name,
                route_type: route.route_type,
                color: route.color,
                text_color: route.text_color,
                gtfs_order: route.gtfs_order,
                path: route_path(&locale, &agency.id, &route_key),
            })
        })
        .collect();

    json_cached(
        AgencyPageResponse {
            schema_version: 1,
            locale: locale.clone(),
            canonical_path: agency_path(&locale, &agency.id),
            agency: AgencyPageAgency {
                id: agency.id.clone(),
                name: agency.name.clone(),
                has_rail: agency.has_rail,
                has_tram: agency.has_tram,
                has_metro: agency.has_metro,
                has_ferry: agency.has_ferry,
                has_bus: agency.has_bus,
                is_national_railway_operator: agency.is_national_railway_operator,
            },
            primary_region,
            regions,
            alternate_locales: stable_locale_links(&store.geography, |alternate_locale| {
                agency_path(alternate_locale, &agency.id)
            }),
            routes: route_cards,
        },
        AGENCY_CACHE_CONTROL,
    )
}

#[get("/directory/v1/route/{locale}/{unified_agency_id}/{route_slug}")]
pub async fn directory_route(
    path: web::Path<(String, String, String)>,
    store: web::Data<Arc<RegionNamesStore>>,
    pool: web::Data<Arc<PgPool>>,
) -> impl Responder {
    let (locale, requested_unified_agency_id, route_slug) = path.into_inner();
    if !locale_supported(&store.geography, &locale) {
        return json_error(
            actix_web::http::StatusCode::NOT_FOUND,
            "unsupported directory locale",
        );
    }

    let (chateau, route_id) = match resolve_route_slug(
        pool.get_ref().as_ref(),
        &requested_unified_agency_id,
        &route_slug,
    )
    .await
    {
        Ok(Some(route_identity)) => route_identity,
        Ok(None) => {
            return json_error(
                actix_web::http::StatusCode::NOT_FOUND,
                "route slug was not found for this unified agency",
            );
        }
        Err(error) => {
            eprintln!("directory route slug query failed: {error}");
            return json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "could not resolve route slug",
            );
        }
    };

    let route = match fetch_route(pool.get_ref().as_ref(), &chateau, &route_id).await {
        Ok(Some(route)) => route,
        Ok(None) => {
            return json_error(
                actix_web::http::StatusCode::NOT_FOUND,
                "route was not found",
            );
        }
        Err(error) => {
            eprintln!("directory route query failed: {error}");
            return json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "could not query route",
            );
        }
    };

    let (unified_agency_id, agency_name) =
        match fetch_route_agency(pool.get_ref().as_ref(), &route).await {
            Ok(Some(agency)) => agency,
            Ok(None) => {
                return json_error(
                    actix_web::http::StatusCode::NOT_FOUND,
                    "route does not resolve to a unified agency",
                );
            }
            Err(error) => {
                eprintln!("directory route agency query failed: {error}");
                return json_error(
                    actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                    "could not resolve route agency",
                );
            }
        };

    if unified_agency_id != requested_unified_agency_id {
        return json_error(
            actix_web::http::StatusCode::NOT_FOUND,
            "route slug does not belong to this unified agency",
        );
    }

    let region_breadcrumbs = match fetch_unified_agency(pool.get_ref().as_ref(), &unified_agency_id)
        .await
    {
        Ok(Some(agency)) => agency_region_breadcrumbs(store.get_ref().as_ref(), &agency, &locale),
        Ok(None) => Vec::new(),
        Err(error) => {
            eprintln!("directory route unified agency query failed: {error}");
            return json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "could not query unified agency geography",
            );
        }
    };

    let direction_patterns =
        match fetch_direction_patterns(pool.get_ref().as_ref(), &chateau, &route_id).await {
            Ok(patterns) => patterns,
            Err(error) => {
                eprintln!("directory direction pattern query failed: {error}");
                return json_error(
                    actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                    "could not query route direction patterns",
                );
            }
        };

    let connections_per_stop = match fetch_route_connections(
        pool.get_ref().as_ref(),
        &chateau,
        &route_id,
        route.route_type,
        &locale,
        &direction_patterns,
    )
    .await
    {
        Ok(connections) => connections,
        Err(error) => {
            eprintln!("directory route connections query failed: {error}");
            return json_error(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                "could not query connecting routes",
            );
        }
    };

    let map_deeplink = format!(
        "https://maps.catenarymaps.org/?page=route&chateau={}&route={}",
        urlencoding::encode(&chateau),
        urlencoding::encode(&route_id)
    );

    json_cached(
        RoutePageResponse {
            schema_version: 1,
            locale: locale.clone(),
            canonical_path: route_path(&locale, &unified_agency_id, &route_slug),
            route: RoutePageRoute {
                route_key: route_slug.clone(),
                chateau: route.chateau,
                route_id: route.route_id,
                short_name: route.short_name,
                long_name: route.long_name,
                description: route.description,
                route_type: route.route_type,
                color: route.color,
                text_color: route.text_color,
                url: route.url,
            },
            agency: RoutePageAgency {
                id: unified_agency_id.clone(),
                name: agency_name,
                path: agency_path(&locale, &unified_agency_id),
            },
            region_breadcrumbs,
            direction_patterns,
            connections_per_stop,
            alternate_locales: stable_locale_links(&store.geography, |alternate_locale| {
                route_path(alternate_locale, &unified_agency_id, &route_slug)
            }),
            map_deeplink,
        },
        ROUTE_CACHE_CONTROL,
    )
}

#[cfg(test)]
mod tests {
    use super::route_path;

    #[test]
    fn route_path_uses_human_readable_slug() {
        assert_eq!(
            route_path("en", "BCTransit", "1-comex-mall"),
            "/en/agency/BCTransit/route/1-comex-mall"
        );
    }
}

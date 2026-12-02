// The landing page only needs route-level service alerts, not Birch's
// expensive route_info_v2 shapes, directions, connections and stop queries.
use actix_web::{HttpResponse, Responder, get, web};
use catenary::aspen::lib::AspenChateauCache;
use catenary::aspen_dataset::AspenisedAlert;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
use tarpc::context;

#[derive(Deserialize)]
struct RouteAlertsQuery {
    chateau: String,
    route_id: String,
}

#[derive(Serialize)]
struct RouteAlertsResponse {
    alert_id_to_alert: BTreeMap<String, AspenisedAlert>,
}

#[get("/directory/v1/route-alerts")]
pub async fn directory_route_alerts(
    query: web::Query<RouteAlertsQuery>,
    aspen_chateau_cache: web::Data<Arc<AspenChateauCache>>,
) -> impl Responder {
    if query.chateau.is_empty() || query.route_id.is_empty() {
        return HttpResponse::BadRequest().finish();
    }

    let Some(assigned) = aspen_chateau_cache.get(&query.chateau) else {
        // No Aspen assignment means no route-level realtime alerts.
        return HttpResponse::Ok().json(RouteAlertsResponse { alert_id_to_alert: BTreeMap::new() });
    };

    let client = match catenary::aspen::lib::spawn_aspen_client_from_ip(&assigned.socket).await {
        Ok(client) => client,
        Err(error) => {
            eprintln!("directory: unable to reach Aspen for {}: {error}", query.chateau);
            return HttpResponse::BadGateway().finish();
        }
    };

    match client.get_alerts_from_route_id(
        context::current(),
        query.chateau.clone(),
        query.route_id.clone(),
    ).await {
        Ok(alerts) => HttpResponse::Ok().json(RouteAlertsResponse {
            alert_id_to_alert: alerts.unwrap_or_default().into_iter().collect(),
        }),
        Err(error) => {
            eprintln!("directory: unable to fetch route alerts for {}: {error}", query.chateau);
            HttpResponse::BadGateway().finish()
        }
    }
}

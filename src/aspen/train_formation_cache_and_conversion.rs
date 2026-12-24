use catenary::aspen_dataset::AspenisedData;
use scc::HashMap as SccHashMap;
use std::sync::Arc;
use tokio::time::{Duration, sleep};

use std::collections::HashMap;

use catenary::agency_specific_types::mta_rail::MtaTrain;
use catenary::agency_specific_types::mta_subway;
use catenary::agency_specific_types::mta_subway::{MtaSubwayTrips, Trip};
use catenary::formation_v1::{
    Amenity, AmenityStatus, AmenityType, ConsistGroup, FormationStatus, Orientation,
    PassengerClass, SiriOccupancy, UnifiedConsist, VehicleElement,
};
use ecow::EcoString;
use reqwest::Client;

/// Maps an NYCT Subway Trip to a UnifiedConsist structure.
pub fn map_nyct_trip_to_consist(trip: &Trip) -> UnifiedConsist {
    let mut vehicles = Vec::new();

    // NYCT Subway uses static positions and cars usually don't have distinct amenity status.
    for (idx, car) in trip.consist_cars.iter().flatten().enumerate() {
        vehicles.push(VehicleElement {
            uic_number: EcoString::from(car.number.as_str()),
            label: Some(EcoString::from(car.number.as_str())),
            order: idx as u8,
            position_on_platform: None,
            facilities: vec![],
            occupancy: Some(SiriOccupancy::Unknown),
            passenger_count: None,
            passenger_class: Some(PassengerClass::Unknown),
            is_locomotive: Some(car.type_field.as_deref() == Some("Locomotive")),
            is_revenue: Some(true),
        });
    }

    let group = ConsistGroup {
        group_name: Some(EcoString::from(trip.nyct_train_id.as_str())),
        destination: Some(EcoString::from(trip.headsign.as_str())),
        vehicles,
        group_orientation: Some(Orientation::Unknown),
    };

    UnifiedConsist {
        global_journey_id: EcoString::from(trip.nyct_train_id.as_str()),
        groups: vec![group],
        formation_status: FormationStatus::MatchesSchedule,
    }
}

/// Background task to fetch subway consists from the configured endpoint.
pub async fn bg_fetch_nyct_consists(
    data_store: Arc<
        tokio::sync::RwLock<
            Option<HashMap<String, catenary::agency_specific_types::mta_subway::Trip>>,
        >,
    >,
) -> Result<(), Box<dyn std::error::Error + Sync + Send>> {
    let Some(url) = catenary::catenaryconfig::config()
        .aspen
        .nyct_subway_trips_url()
    else {
        eprintln!("NYCT subway consist polling disabled: aspen.nyct_subway_trips_url not configured");
        // Aspen supervises this as a long-running task even when polling is disabled.
        return std::future::pending().await;
    };

    let client = Client::new();

    loop {
        match client.get(url).send().await {
            Ok(res) => {
                match res.json::<MtaSubwayTrips>().await {
                    Ok(data) => {
                        println!("Fetched {} subway trips for Consist data", data.trips.len());

                        let mut trip_map = HashMap::new();
                        for trip in data.trips {
                            trip_map.insert(trip.nyct_train_id.clone(), trip);
                        }

                        let mut write_guard = data_store.write().await;
                        *write_guard = Some(trip_map);
                        println!(
                            "Updated authoritative NYCT subway data cache with {} trips",
                            write_guard.as_ref().unwrap().len()
                        );
                    }
                    Err(e) => {
                        eprintln!(
                            "Failed to fetch NYCT subway trips for Consist data: {}",
                            e.without_url()
                        );
                    }
                };
            }
            Err(e) => {
                eprintln!(
                    "Failed to fetch NYCT subway trips for Consist data: {}",
                    e.without_url()
                );
            }
        }

        sleep(Duration::from_secs(10)).await;
    }

    Err(Box::new(std::io::Error::new(
        std::io::ErrorKind::Other,
        "bg_fetch_nyct_consists task terminated unexpectedly",
    )))
}

/// Maps an MTA Rail (LIRR/MNR) Train to a UnifiedConsist structure.
pub fn map_mta_rail_train_to_consist(train: &MtaTrain) -> UnifiedConsist {
    let mut vehicles = Vec::new();

    for (idx, car) in train.consist.cars.iter().enumerate() {
        let occupancy = match car.loading.as_str() {
            "EMPTY" => SiriOccupancy::Empty,
            "LOW" => SiriOccupancy::Low,
            "MEDIUM" => SiriOccupancy::Medium,
            "HIGH" => SiriOccupancy::High,
            _ => SiriOccupancy::Unknown,
        };

        let mut facilities = Vec::new();
        if let Some(bikes) = car.bikes {
            if bikes > 0 {
                facilities.push(Amenity {
                    amenity_type: AmenityType::BikeSpace,
                    status: AmenityStatus::Available,
                    count: Some(bikes as u16),
                });
            }
        }

        vehicles.push(VehicleElement {
            uic_number: EcoString::from(car.number.map(|n| n.to_string()).unwrap_or_default()),
            label: car.number.map(|n| EcoString::from(n.to_string())),
            order: idx as u8,
            position_on_platform: None,
            facilities,
            occupancy: Some(occupancy),
            passenger_count: car.passengers,
            passenger_class: Some(PassengerClass::Unknown),
            is_locomotive: Some(car.locomotive),
            is_revenue: car.revenue,
        });
    }

    let group = ConsistGroup {
        group_name: Some(EcoString::from(train.train_id.as_str())),
        destination: Some(EcoString::from(train.details.headsign.as_str())),
        vehicles,
        group_orientation: Some(Orientation::Unknown),
    };

    UnifiedConsist {
        global_journey_id: EcoString::from(train.train_id.as_str()),
        groups: vec![group],
        formation_status: FormationStatus::MatchesSchedule,
    }
}

use compact_str::CompactString;

#[derive(Debug, serde::Deserialize, serde::Serialize, Clone)]
pub struct DarwinScheduleFormations {
    #[serde(rename = "@rid")]
    pub rid: CompactString,
    #[serde(rename = "formation", default)]
    pub formations: Vec<DarwinFormation>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize, Clone)]
pub struct DarwinFormation {
    #[serde(rename = "@fid")]
    pub fid: CompactString,
    #[serde(rename = "coaches")]
    pub coaches: DarwinCoachList,
}

#[derive(Debug, serde::Deserialize, serde::Serialize, Clone)]
pub struct DarwinCoachList {
    #[serde(rename = "coach", default)]
    pub coaches: Vec<DarwinCoachData>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize, Clone)]
pub struct DarwinCoachData {
    #[serde(rename = "@coachNumber")]
    pub coach_number: CompactString,
    #[serde(rename = "@coachClass")]
    pub coach_class: Option<CompactString>,
    #[serde(rename = "toilet", default)]
    pub toilet: Option<DarwinToiletAvailabilityType>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize, Clone)]
pub struct DarwinToiletAvailabilityType {
    #[serde(rename = "$value", default)]
    pub status: Option<CompactString>,
    #[serde(rename = "@status", default)]
    pub status_attr: Option<CompactString>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize, Clone)]
pub struct DarwinScheduleFormationsV1 {
    #[serde(rename = "@rid")]
    pub rid: CompactString,
    #[serde(rename = "formation", default)]
    pub formations: Vec<DarwinFormationV1>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize, Clone)]
pub struct DarwinFormationV1 {
    #[serde(rename = "@fid")]
    pub fid: CompactString,
    #[serde(rename = "coaches")]
    pub coaches: DarwinCoachListV1,
}

#[derive(Debug, serde::Deserialize, serde::Serialize, Clone)]
pub struct DarwinCoachListV1 {
    #[serde(rename = "coach", default)]
    pub coaches: Vec<DarwinCoachDataV1>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize, Clone)]
pub struct DarwinCoachDataV1 {
    #[serde(rename = "@coachNumber")]
    pub coach_number: CompactString,
    #[serde(rename = "@coachClass")]
    pub coach_class: Option<CompactString>,
}

/// Maps a Darwin formation to a UnifiedConsist structure.
pub fn map_darwin_formation_to_consist(
    trip_id: &str,
    schedule_formation: &DarwinScheduleFormations,
) -> UnifiedConsist {
    let mut groups = Vec::new();

    for formation in &schedule_formation.formations {
        let mut vehicles = Vec::new();
        for (idx, coach) in formation.coaches.coaches.iter().enumerate() {
            let mut facilities = Vec::new();

            if let Some(toilet) = &coach.toilet {
                let status_str = toilet
                    .status
                    .as_deref()
                    .or(toilet.status_attr.as_deref())
                    .unwrap_or("Unknown");
                let status = match status_str {
                    "InService" => AmenityStatus::Available,
                    "NotInService" => AmenityStatus::NotAvailable,
                    _ => AmenityStatus::Unknown,
                };

                facilities.push(Amenity {
                    amenity_type: AmenityType::Toilet,
                    status,
                    count: None,
                });
            }

            let pass_class = match coach.coach_class.as_deref() {
                Some("First") => PassengerClass::First,
                Some("Standard") => PassengerClass::Second,
                Some("Mixed") => PassengerClass::Unknown,
                _ => PassengerClass::Unknown,
            };

            vehicles.push(VehicleElement {
                uic_number: EcoString::from(coach.coach_number.as_str()),
                label: Some(EcoString::from(coach.coach_number.as_str())),
                order: idx as u8,
                position_on_platform: None,
                facilities,
                occupancy: None,
                passenger_count: None,
                passenger_class: Some(pass_class),
                is_locomotive: None,
                is_revenue: Some(true),
            });
        }

        groups.push(ConsistGroup {
            group_name: Some(EcoString::from(formation.fid.as_str())),
            destination: None, // Darwin payload does not directly provide segment destination at coach level
            vehicles,
            group_orientation: Some(Orientation::Unknown),
        });
    }

    UnifiedConsist {
        global_journey_id: EcoString::from(trip_id),
        groups,
        formation_status: FormationStatus::MatchesSchedule,
    }
}

/// Maps a Darwin formation v1 to a UnifiedConsist structure.
pub fn map_darwin_v1_formation_to_consist(
    trip_id: &str,
    schedule_formation: &DarwinScheduleFormationsV1,
) -> UnifiedConsist {
    let mut groups = Vec::new();

    for formation in &schedule_formation.formations {
        let mut vehicles = Vec::new();
        for (idx, coach) in formation.coaches.coaches.iter().enumerate() {
            let pass_class = match coach.coach_class.as_deref() {
                Some("First") => PassengerClass::First,
                Some("Standard") => PassengerClass::Second,
                Some("Mixed") => PassengerClass::Unknown,
                _ => PassengerClass::Unknown,
            };

            vehicles.push(VehicleElement {
                uic_number: EcoString::from(coach.coach_number.as_str()),
                label: Some(EcoString::from(coach.coach_number.as_str())),
                order: idx as u8,
                position_on_platform: None,
                facilities: vec![], // No toilet data in v1
                occupancy: None,
                passenger_count: None,
                passenger_class: Some(pass_class),
                is_locomotive: None,
                is_revenue: Some(true),
            });
        }

        groups.push(ConsistGroup {
            group_name: Some(EcoString::from(formation.fid.as_str())),
            destination: None,
            vehicles,
            group_orientation: Some(Orientation::Unknown),
        });
    }

    UnifiedConsist {
        global_journey_id: EcoString::from(trip_id),
        groups,
        formation_status: FormationStatus::MatchesSchedule,
    }
}

#[derive(Debug, serde::Deserialize, serde::Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct MetrolinxTrainResponse {
    pub last_updated: Option<String>,
    pub count: Option<i32>,
    pub trips: Vec<MetrolinxTrip>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct MetrolinxTrip {
    pub trip_id: Option<compact_str::CompactString>,
    pub engine: Option<compact_str::CompactString>,
    pub line: Option<compact_str::CompactString>,
    pub union: Option<i32>,
    pub lineup: Option<Vec<MetrolinxCar>>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct MetrolinxCar {
    pub position: i32,
    pub number: Option<compact_str::CompactString>,
    pub role: Option<compact_str::CompactString>,
    pub accessible: bool,
    pub bike: bool,
    pub cab: bool,
}

pub fn map_metrolinx_trip_to_consist(
    global_journey_id_gtfs_trip_id: &str,
    trip_data: &MetrolinxTrip,
) -> catenary::formation_v1::UnifiedConsist {
    use catenary::formation_v1::{
        Amenity, AmenityStatus, AmenityType, ConsistGroup, FormationStatus, Orientation,
        PassengerClass, UnifiedConsist, VehicleElement,
    };
    use ecow::EcoString;

    let mut vehicles = Vec::new();

    if let Some(lineup) = &trip_data.lineup {
        let mut sorted_lineup = lineup.clone();

        for car in sorted_lineup {
            let mut facilities = Vec::new();
            if car.accessible {
                facilities.push(Amenity {
                    amenity_type: AmenityType::WheelchairSpace,
                    status: AmenityStatus::Available,
                    count: None,
                });
            }
            if car.bike {
                facilities.push(Amenity {
                    amenity_type: AmenityType::BikeSpace,
                    status: AmenityStatus::Available,
                    count: None,
                });
            }

            let is_engine = car.role.as_ref().map(|x| x.as_str()) == Some("ENGINE");

            vehicles.push(VehicleElement {
                uic_number: EcoString::from(car.number.as_deref().unwrap_or("Unknown")),
                label: car.number.map(|x| x.to_string().into()),
                order: car.position as u8,
                position_on_platform: None,
                facilities,
                occupancy: None,
                passenger_count: None,
                passenger_class: if is_engine {
                    None
                } else {
                    Some(PassengerClass::Unknown)
                },
                is_locomotive: Some(is_engine),
                is_revenue: Some(!is_engine),
            });
        }
    }

    let group = ConsistGroup {
        group_name: trip_data
            .trip_id
            .as_ref()
            .map(|x| EcoString::from(x.as_str())),
        destination: None,
        vehicles,
        group_orientation: Some(Orientation::Unknown),
    };

    UnifiedConsist {
        global_journey_id: EcoString::from(global_journey_id_gtfs_trip_id),
        groups: vec![group],
        formation_status: FormationStatus::MatchesSchedule,
    }
}

//! Native Mapbox vector tiles over immutable, mmap-backed spatial indexes.
//! SQL tile bytes and native tile features share one layer and dictionaries;
//! never concatenate two identically named MVT layers or store mixed tiles in
//! PostgreSQL's existing SQL-only cache.
use super::{Bounds, disk::DiskGeneration, discovery, native_generations_excluding};
use crate::{map_layer_category::MapLayerCategory as Mode, models::{Shape, Stop}};
use prost::Message;
use std::{collections::{HashMap, HashSet}, io, sync::{Arc, OnceLock}};
use tokio::sync::Semaphore;

const EXTENT: u32 = 4096;
const BUFFER: f64 = 64.;
const MIN: f64 = -BUFFER;
const MAX: f64 = EXTENT as f64 + BUFFER;
const MAX_LAT: f64 = 85.0511287798066;
const MAX_FEATURES: usize = 150_000;
const MAX_GEOMETRY_WORDS: usize = 8_000_000;

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TileKind {
    Stops(Mode), RailStops, UnmatchedRailStops, StationFeatures,
    Shapes(Mode), UnifiedRail(Mode), UnprocessedRail(Option<Mode>),
}
impl TileKind {
    fn stops(self) -> bool {
        matches!(self, Self::Stops(_) | Self::RailStops | Self::UnmatchedRailStops | Self::StationFeatures)
    }
    fn visible_stop(self, stop: &Stop) -> bool {
        if self == Self::StationFeatures {
            return matches!(stop.location_type, 2 | 3 | 4) && !stop.hidden && stop.point.is_some();
        }
        if !stop.allowed_spatial_query || stop.hidden { return false; }
        let mut modes = stop.route_types.iter().chain(&stop.children_route_types).flatten().copied();
        match self {
            Self::Stops(mode) => modes.any(|t| mode.contains(t)),
            Self::RailStops => modes.any(|t| Mode::Rail.contains(t) || Mode::Metro.contains(t)),
            Self::UnmatchedRailStops => stop.osm_station_id.is_none()
                && !(stop.chateau == "sncf" && stop.gtfs_id.starts_with("StopArea:"))
                && modes.any(|t| Mode::Rail.contains(t) || Mode::Metro.contains(t)),
            _ => false,
        }
    }
    fn visible_shape(self, shape: &Shape) -> bool {
        if !shape.allowed_spatial_query || !shape.routes.as_ref().is_some_and(|r| r.iter().flatten().any(|id| !id.is_empty())) {
            return false;
        }
        match self {
            Self::Shapes(mode) | Self::UnifiedRail(mode) => mode.contains(shape.route_type),
            Self::UnprocessedRail(Some(mode)) => !shape.rail_segmented && mode.contains(shape.route_type),
            Self::UnprocessedRail(None) => !shape.rail_segmented && (Mode::Rail.contains(shape.route_type) || Mode::Metro.contains(shape.route_type)),
            _ => false,
        }
    }
    fn json_routes(self) -> bool {
        matches!(self, Self::UnifiedRail(_) | Self::UnprocessedRail(_))
    }
}

#[derive(Clone, PartialEq, Message)]
struct Tile {
    #[prost(message, repeated, tag="3")]
    layers: Vec<Layer>,
}
#[derive(Clone, PartialEq, Message)]
struct Layer {
    #[prost(string, required, tag="1")]
    name: String,
    #[prost(message, repeated, tag="2")]
    features: Vec<Feature>,
    #[prost(string, repeated, tag="3")]
    keys: Vec<String>,
    #[prost(message, repeated, tag="4")]
    values: Vec<Value>,
    #[prost(uint32, optional, tag="5")]
    extent: Option<u32>,
    #[prost(uint32, required, tag="15")]
    version: u32,
}
#[derive(Clone, PartialEq, Message)]
struct Feature {
    #[prost(uint64, optional, tag="1")]
    id: Option<u64>,
    #[prost(uint32, repeated, packed="true", tag="2")]
    tags: Vec<u32>,
    #[prost(uint32, optional, tag="3")]
    geometry_type: Option<u32>,
    #[prost(uint32, repeated, packed="true", tag="4")]
    geometry: Vec<u32>,
}
#[derive(Clone, PartialEq, Message)]
struct Value {
    #[prost(string, optional, tag="1")]
    string_value: Option<String>,
    #[prost(float, optional, tag="2")]
    float_value: Option<f32>,
    #[prost(double, optional, tag="3")]
    double_value: Option<f64>,
    #[prost(int64, optional, tag="4")]
    int_value: Option<i64>,
    #[prost(uint64, optional, tag="5")]
    uint_value: Option<u64>,
    #[prost(sint64, optional, tag="6")]
    sint_value: Option<i64>,
    #[prost(bool, optional, tag="7")]
    bool_value: Option<bool>,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Property { Text(String), Int(i64), Bool(bool) }
impl Property {
    fn value(&self) -> Value {
        match self {
            Self::Text(s) => Value { string_value: Some(s.clone()), ..Default::default() },
            Self::Int(i) => Value { int_value: Some(*i), ..Default::default() },
            Self::Bool(b) => Value { bool_value: Some(*b), ..Default::default() },
        }
    }
}
struct Encoder {
    layer: Layer,
    keys: HashMap<String,u32>,
    values: HashMap<Vec<u8>,u32>,
    geometry_words: usize,
}
impl Encoder {
    fn new() -> Self {
        Self { layer: Layer { name: "data".into(), version: 2, extent: Some(EXTENT),
            ..Default::default() }, keys: HashMap::new(), values: HashMap::new(), geometry_words: 0 }
    }
    fn key(&mut self, key: &str) -> io::Result<u32> {
        if let Some(&id) = self.keys.get(key) { return Ok(id); }
        let id = u32::try_from(self.layer.keys.len()).map_err(io::Error::other)?;
        self.layer.keys.push(key.to_owned());
        self.keys.insert(key.to_owned(),id);
        Ok(id)
    }
    fn value(&mut self, value: Value) -> io::Result<u32> {
        let bytes = value.encode_to_vec();
        if let Some(&id) = self.values.get(&bytes) { return Ok(id); }
        let id = u32::try_from(self.layer.values.len()).map_err(io::Error::other)?;
        self.layer.values.push(value);
        self.values.insert(bytes,id);
        Ok(id)
    }
    fn feature(&mut self, feature: Feature) -> io::Result<()> {
        self.geometry_words = self.geometry_words.checked_add(feature.geometry.len()).ok_or_else(|| invalid("tile geometry overflow"))?;
        if self.layer.features.len() >= MAX_FEATURES || self.geometry_words > MAX_GEOMETRY_WORDS {
            return Err(invalid("tile exceeded native generation budget"));
        }
        self.layer.features.push(feature);
        Ok(())
    }
    fn add(&mut self, geometry_type: u32, geometry: Vec<u32>, props: Vec<(&str,Property)>) -> io::Result<()> {
        if geometry.is_empty() { return Ok(()); }
        let mut tags = Vec::with_capacity(props.len()*2);
        for (key,value) in props { tags.extend([self.key(key)?,self.value(value.value())?]); }
        self.feature(Feature { id: None, tags, geometry_type: Some(geometry_type), geometry })
    }
    fn merge(&mut self, source: Layer) -> io::Result<()> {
        if source.name != "data" || source.extent.unwrap_or(EXTENT)!=EXTENT || source.version!=2 {
            return Err(invalid("unexpected SQL tile layer schema"));
        }
        let keys: Vec<_> = source.keys.iter().map(|k|self.key(k)).collect::<io::Result<_>>()?;
        let values: Vec<_> = source.values.into_iter().map(|v|self.value(v)).collect::<io::Result<_>>()?;
        for mut f in source.features {
            if f.tags.len()%2!=0 { return Err(invalid("odd MVT tag list")); }
            for pair in f.tags.chunks_exact_mut(2) {
                pair[0]=*keys.get(pair[0] as usize).ok_or_else(||invalid("MVT key out of bounds"))?;
                pair[1]=*values.get(pair[1] as usize).ok_or_else(||invalid("MVT value out of bounds"))?;
            }
            self.feature(f)?;
        }
        Ok(())
    }
    fn finish(self) -> Vec<u8> {
        if self.layer.features.is_empty() { return Vec::new(); }
        Tile { layers:vec![self.layer] }.encode_to_vec()
    }
}

/// Validate XYZ before doing a shift, projection or SQL tile query.
pub fn valid_xyz(z: u8, x: u32, y: u32) -> bool {
    z <= 22 && x < (1u32<<z) && y < (1u32<<z)
}
#[derive(Clone,Copy)]
struct Projection { n:f64,x:f64,y:f64 }
impl Projection {
    fn new(z:u8,x:u32,y:u32)->io::Result<Self> {
        if !valid_xyz(z,x,y){ return Err(invalid("invalid tile coordinates")); }
        Ok(Self { n:2_f64.powi(i32::from(z)),x:f64::from(x),y:f64::from(y) })
    }
    fn bounds(self,buffer:f64)->io::Result<Bounds>{
        let margin=buffer/f64::from(EXTENT);
        let lon=|v:f64| (v/self.n*360.-180.).clamp(-180.,180.);
        let lat=|v:f64| ((1.-2.*v/self.n)*std::f64::consts::PI).sinh().atan().to_degrees();
        Bounds::new(lon(self.x-margin),lat(self.y+1.+margin),lon(self.x+1.+margin),lat(self.y-margin))
    }
    fn project(self, lon:f64, lat:f64)->Option<[f64;2]>{
        if !lon.is_finite() || !lat.is_finite() || lat.abs()>90. { return None; }
        let y=(1.-lat.clamp(-MAX_LAT,MAX_LAT).to_radians().tan().asinh()/std::f64::consts::PI)*self.n/2.;
        Some([((lon+180.)/360.*self.n-self.x)*f64::from(EXTENT),(y-self.y)*f64::from(EXTENT)])
    }
}
fn zigzag(n:i32)->u32 { ((n<<1)^(n>>31)) as u32 }
fn delta(out:&mut Vec<u32>,cursor:&mut [i32;2],point:[i32;2]){
    out.extend([zigzag(point[0]-cursor[0]),zigzag(point[1]-cursor[1])]);
    *cursor=point;
}
fn point_geom(p:[f64;2])->Vec<u32>{
    if !(0.0..=f64::from(EXTENT)).contains(&p[0]) || !(0.0..=f64::from(EXTENT)).contains(&p[1]) { return vec![]; }
    vec![9,zigzag(p[0].round() as i32),zigzag(p[1].round() as i32)]
}
// Liang--Barsky clips every line segment, including a line crossing a tile
// whose endpoints are both outside. Degenerate quantized segments disappear.
fn clip(a:[f64;2],b:[f64;2])->Option<([i32;2],[i32;2])>{
    let dx=b[0]-a[0]; let dy=b[1]-a[1];
    let mut t0=0.0_f64; let mut t1=1.0_f64;
    for (p,q) in [(-dx,a[0]-MIN),(dx,MAX-a[0]),(-dy,a[1]-MIN),(dy,MAX-a[1])] {
        if p==0. { if q<0. { return None; } }
        else if p<0. { t0=t0.max(q/p); } else { t1=t1.min(q/p); }
        if t0>t1 { return None; }
    }
    let point=|t:f64|[(a[0]+dx*t).round().clamp(MIN,MAX) as i32,(a[1]+dy*t).round().clamp(MIN,MAX) as i32];
    let (a,b)=(point(t0),point(t1));
    (a!=b).then_some((a,b))
}
fn flush_part(out:&mut Vec<u32>,cursor:&mut [i32;2],part:&mut Vec<[i32;2]>)->io::Result<()>{
    // Quantization often produces thousands of collinear vertices at low
    // zoom. Remove only forward collinear points (preserve reversals/loops).
    let mut write=0;
    for read in 0..part.len() {
        let p=part[read];
        while write>=2 {
            let a=part[write-2]; let b=part[write-1];
            let (ux,uy)=(i64::from(b[0]-a[0]),i64::from(b[1]-a[1]));
            let (vx,vy)=(i64::from(p[0]-b[0]),i64::from(p[1]-b[1]));
            if ux*vy!=uy*vx || ux*vx+uy*vy<0 { break; }
            write-=1;
        }
        part[write]=p; write+=1;
    }
    part.truncate(write);
    if part.len()>=2 {
        let steps=u32::try_from(part.len()-1).map_err(io::Error::other)?;
        if steps>MAX_GEOMETRY_WORDS as u32 { return Err(invalid("line part too long")); }
        out.push(9);delta(out,cursor,part[0]);out.push((steps<<3)|2);
        for &p in &part[1..] { delta(out,cursor,p); }
    }
    part.clear();
    if out.len()>MAX_GEOMETRY_WORDS { return Err(invalid("oversized native shape")); }
    Ok(())
}
fn line_geom(proj:Projection,points:&[postgis_diesel::types::Point])->io::Result<Vec<u32>>{
    let mut out=Vec::new();let mut cursor=[0,0];let mut part=Vec::new();
    for pair in points.windows(2) {
        let (p,q)=(&pair[0],&pair[1]);
        if !p.x.is_finite() || !q.x.is_finite() || p.x.abs()>180. || q.x.abs()>180. {
            flush_part(&mut out,&mut cursor,&mut part)?;continue;
        }
        let mut lon=q.x;
        if lon-p.x>180. {lon-=360.;} else if p.x-lon>180. {lon+=360.;}
        // A dateline crossing is represented as two local pieces, never a
        // line across the entire world. Test shifted copies only near wrap.
        let shifts: &[f64]=if (lon-q.x).abs()>0. { &[-360.,0.,360.] } else { &[0.] };
        let mut emitted=false;
        for &shift in shifts {
            let Some(a)=proj.project(p.x+shift,p.y) else {continue;};
            let Some(b)=proj.project(lon+shift,q.y) else {continue;};
            let Some((a,b))=clip(a,b) else {continue;};
            if part.last()!=Some(&a) {flush_part(&mut out,&mut cursor,&mut part)?;part.push(a);}
            part.push(b);emitted=true;
        }
        if !emitted {flush_part(&mut out,&mut cursor,&mut part)?;}
    }
    flush_part(&mut out,&mut cursor,&mut part)?;
    Ok(out)
}
fn text(props:&mut Vec<(&'static str,Property)>,key:&'static str,value:Option<String>){
    if let Some(value)=value {props.push((key,Property::Text(value)));}
}
fn pg_array(values:&[Option<String>])->String {
    let elements:Vec<_>=values.iter().map(|v|match v {
        None=>"NULL".to_owned(),Some(s)=>{
            if !s.is_empty() && !s.eq_ignore_ascii_case("NULL") && s.chars().all(|c|c.is_alphanumeric()||matches!(c,'-'|'_'|':'|'~'|'.'|'/'|'+')) {s.clone()}
            else {format!("\"{}\"",s.replace('\\',"\\\\").replace('"',"\\\""))}
        }
    }).collect();
    format!("{{{}}}",elements.join(","))
}
fn array_modes(values:&[Option<i16>])->String {
    format!("{{{}}}",values.iter().map(|v|v.map(|i|i.to_string()).unwrap_or_else(||"NULL".into())).collect::<Vec<_>>().join(","))
}
fn stop_props(s:Stop)->Vec<(&'static str,Property)>{
    let mut p=vec![
        ("onestop_feed_id",Property::Text(s.onestop_feed_id)),("chateau",Property::Text(s.chateau)),
        ("attempt_id",Property::Text(s.attempt_id)),("gtfs_id",Property::Text(s.gtfs_id)),
        ("location_type",Property::Int(i64::from(s.location_type))),("wheelchair_boarding",Property::Int(i64::from(s.wheelchair_boarding))),
        ("routes",Property::Text(pg_array(&s.routes))),("route_types",Property::Text(array_modes(&s.route_types))),
        ("children_ids",Property::Text(pg_array(&s.children_ids))),("children_route_types",Property::Text(array_modes(&s.children_route_types))),
    ];
    for (key,value) in [("name",s.name),("displayname",s.displayname),("code",s.code),("gtfs_desc",s.gtfs_desc),
        ("parent_station",s.parent_station),("zone_id",s.zone_id),("url",s.url),("timezone",s.timezone),
        ("level_id",s.level_id),("platform_code",s.platform_code)] { text(&mut p,key,value); }
    if let Some(id)=s.osm_station_id {p.push(("osm_station_id",Property::Int(id))); }
    if let Some(id)=s.osm_platform_id {p.push(("osm_platform_id",Property::Int(id))); }
    p
}
fn shape_props(s:Shape,kind:TileKind)->io::Result<Vec<(&'static str,Property)>>{
    let routes=s.routes.unwrap_or_default();
    let route_members=if kind.json_routes(){serde_json::to_string(&routes).map_err(io::Error::other)?}else{pg_array(&routes)};
    let mut p=vec![("onestop_feed_id",Property::Text(s.onestop_feed_id)),
        ("chateau",Property::Text(s.chateau)),("shape_id",Property::Text(s.shape_id.clone())),
        ("route_type",Property::Int(i64::from(s.route_type))),("routes",Property::Text(route_members)),
        ("stop_to_stop_generated",Property::Bool(s.stop_to_stop_generated.unwrap_or(false)))];
    for (key,value) in [("color",s.color),("text_color",s.text_color),("route_label",s.route_label)] {text(&mut p,key,value);}
    if matches!(kind,TileKind::UnifiedRail(_)){
        p.extend([("geometry_type",Property::Text("original".into())),("scope",Property::Text("original".into())),
            ("source_shape_id",Property::Text(s.shape_id))]);
        if routes.len()==1 {text(&mut p,"route_id",routes.into_iter().next().flatten());}
    }
    Ok(p)
}
fn encode_generation(g:&DiskGeneration,kind:TileKind,proj:Projection,encoder:&mut Encoder)->io::Result<()>{
    if kind.stops(){
        g.visit_stops(proj.bounds(0.)?,|v|{
            let s=discovery::stop(g,v)?;
            if !kind.visible_stop(&s){return Ok(());}
            let Some(p)=s.point.as_ref().and_then(|p|proj.project(p.x,p.y)) else {return Ok(());};
            encoder.add(1,point_geom(p),stop_props(s))
        })?;
    } else {
        g.visit_shapes(proj.bounds(BUFFER)?,|s|{
            if !kind.visible_shape(&s){return Ok(());}
            let geom=line_geom(proj,&s.linestring.points)?;
            encoder.add(2,geom,shape_props(s,kind)?)
        })?;
    }
    Ok(())
}

/// Public for deterministic offline tile generation and integration tests.
pub fn generation_tile(g:&DiskGeneration,kind:TileKind,z:u8,x:u32,y:u32)->io::Result<Vec<u8>>{
    let mut encoder=Encoder::new();
    encode_generation(g,kind,Projection::new(z,x,y)?,&mut encoder)?;
    Ok(encoder.finish())
}

/// Extend a SQL tile with native features. Run geometry/mmap work on the
/// bounded blocking pool and avoid all native work when the allowlist is empty.
pub async fn merge_native(pool:&sqlx::PgPool,sql:Vec<u8>,kind:TileKind,z:u8,x:u32,y:u32)->Result<Vec<u8>,Box<dyn std::error::Error+Send+Sync>>{
    let proj=Projection::new(z,x,y)?;
    let feeds=super::configured_native_feeds();
    if feeds.is_empty(){return Ok(sql);}
    let registered=sqlx::query_scalar::<_,String>("SELECT DISTINCT onestop_feed_id FROM gtfs.source_registry WHERE onestop_feed_id=ANY($1)")
        .bind(&feeds).fetch_all(pool).await?.into_iter().collect::<HashSet<_>>();
    static SLOTS:OnceLock<Arc<Semaphore>>=OnceLock::new();
    let slots=SLOTS.get_or_init(||Arc::new(Semaphore::new(4))).clone();
    let permit=slots.try_acquire_owned().map_err(|_|io::Error::other("native tile workers busy"))?;
    Ok(tokio::task::spawn_blocking(move||->io::Result<Vec<u8>>{
        let _permit=permit;
        let generations=native_generations_excluding(None,&registered)?;
        if generations.is_empty(){return Ok(sql);}
        let mut native=Encoder::new();
        for g in &generations{encode_generation(g,kind,proj,&mut native)?;}
        if native.layer.features.is_empty(){return Ok(sql);}
        let mut encoder=Encoder::new();
        let tile=Tile::decode(sql.as_slice()).map_err(io::Error::other)?;
        for layer in tile.layers{encoder.merge(layer)?;}
        encoder.merge(native.layer)?;
        Ok(encoder.finish())
    }).await??)
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn tile_coordinate_validation(){
        assert!(valid_xyz(0,0,0));assert!(!valid_xyz(0,1,0));assert!(!valid_xyz(32,0,0));
        let p=Projection::new(0,0,0).unwrap();assert_eq!(p.project(0.,0.).unwrap(),[2048.,2048.]);
    }
    #[test]
    fn clips_crossing_and_rejects_disjoint_lines(){
        assert_eq!(clip([-100.,200.],[4200.,200.]),Some(([-64,200],[4160,200])));
        assert_eq!(clip([-100.,-100.],[4200.,-100.]),None);
        assert_eq!(clip([1.,1.],[1.1,1.1]),None);
    }
    #[test]
    fn merge_keeps_layer_and_remaps_all_scalar_dictionaries(){
        let mut a=Encoder::new();a.add(1,vec![9,2,4],vec![("name",Property::Text("SQL".into()))]).unwrap();
        let mut b=Encoder::new();b.add(2,vec![9,0,0,10,2,2],vec![("route_type",Property::Int(3)),("name",Property::Text("Native".into()))]).unwrap();
        a.merge(b.layer).unwrap();
        let decoded=Tile::decode(a.finish().as_slice()).unwrap();
        assert_eq!(decoded.layers.len(),1);let layer=&decoded.layers[0];
        assert_eq!(layer.features.len(),2);assert_eq!(layer.keys,vec!["name","route_type"]);
        let tags=&layer.features[1].tags;assert_eq!(layer.keys[tags[0] as usize],"route_type");
        assert_eq!(layer.values[tags[1] as usize].int_value,Some(3));
        assert_eq!(layer.values[tags[3] as usize].string_value.as_deref(),Some("Native"));
    }
    #[test]
    fn parses_raw_sql_value_variants_and_feature_identity(){
        let mut a=Encoder::new();
        a.merge(Layer{name:"data".into(),version:2,extent:Some(EXTENT),keys:vec!["n".into()],
            values:vec![Value{uint_value:Some(42),..Default::default()}],
            features:vec![Feature{id:Some(7),tags:vec![0,0],geometry_type:Some(1),geometry:vec![9,0,0]}]}).unwrap();
        let b=Tile::decode(a.finish().as_slice()).unwrap();
        assert_eq!(b.layers[0].features[0].id,Some(7));assert_eq!(b.layers[0].values[0].uint_value,Some(42));
    }
    #[test]
    fn pg_arrays_escape_special_route_ids(){
        assert_eq!(pg_array(&[Some("A".into()),Some("a,b".into()),None]),"{A,\"a,b\",NULL}");
    }
    #[test]
    fn dateline_crossing_does_not_draw_through_greenwich(){
        let points=[postgis_diesel::types::Point{x:179.,y:0.,srid:Some(4326)},postgis_diesel::types::Point{x:-179.,y:0.,srid:Some(4326)}];
        assert!(line_geom(Projection::new(3,4,4).unwrap(),&points).unwrap().is_empty());
        assert!(!line_geom(Projection::new(3,7,4).unwrap(),&points).unwrap().is_empty());
    }
}

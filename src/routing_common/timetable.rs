//! Nigiri-shaped static timetable data model; Catenary wire version 7.
//! Unlike Nigiri's minute-based wire representation, every duration is in seconds.
//! This is NOT binary compatible with Cista's serializer.
//! Compiler and RAPTOR algorithms are deliberately deferred.
//! Nigiri references: include/nigiri/{timetable.h,types.h,stop.h,footpath.h}.
//! SourceIdx follows Nigiri's 16-bit source identity. In Catenary a source is
//! a unique (chateau, onestop_feed_id, attempt_id) triple; never globalize
//! raw GTFS stop IDs, route IDs, trip IDs, or service IDs.

use bytemuck::{Pod, Zeroable};
use std::fmt;

pub const MAGIC: u32 = 0x4341_544E;
pub const VERSION: u32 = 7;
pub const MAX_DAYS: usize = 512;
pub const TIMETABLE_OFFSET_DAYS: i32 = 5;
pub const DEFAULT_TRANSFER_SECONDS: u32 = 120;

macro_rules! strong_idx {
    ($($name:ident : $base:ty;)*) => {$(
        #[repr(transparent)]
        #[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Pod, Zeroable)]
        pub struct $name(pub $base);
        impl $name {
            pub const INVALID: Self = Self(<$base>::MAX);
            pub fn idx(self) -> usize { self.0 as usize }
        }
    )*};
}
strong_idx! {
    LocationIdx: u32; RouteIdx: u32; TransportIdx: u32; TripIdx: u32;
    BitfieldIdx: u32; RouteIdIdx: u32; TripIdIdx: u32; MergedTripsIdx: u32;
    TimingProfileIdx: u32;
    SourceIdx: u16; DayIdx: u16;
}
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Pod, Zeroable)]
pub struct TrafficDays {
    pub words: [u64; 8],
}
impl TrafficDays {
    pub fn test(&self, d: usize) -> bool {
        d < MAX_DAYS && self.words[d / 64] & (1 << (d % 64)) != 0
    }
    pub fn set(&mut self, d: usize, active: bool) -> Result<(), FormatError> {
        if d >= MAX_DAYS {
            return Err(FormatError::Index);
        }
        let bit = 1_u64 << (d % 64);
        if active {
            self.words[d / 64] |= bit;
        } else {
            self.words[d / 64] &= !bit;
        }
        Ok(())
    }
    pub fn or_assign(&mut self, rhs: &Self) {
        for (a, b) in self.words.iter_mut().zip(rhs.words) {
            *a |= b;
        }
    }
    pub fn shift_left(&self, days: usize) -> Self {
        let mut out = Self::default();
        if days >= MAX_DAYS {
            return out;
        }
        let word = days / 64;
        let rem = days % 64;
        for i in 0..8 {
            if i + word < 8 {
                out.words[i + word] |= self.words[i] << rem;
            }
            if rem > 0 && i + word + 1 < 8 {
                out.words[i + word + 1] |= self.words[i] >> (64 - rem);
            }
        }
        out
    }
}
/// Nigiri: 28-bit location and in/out, wheelchair-in/out flags.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Pod, Zeroable)]
pub struct PackedStop(pub u32);
impl PackedStop {
    pub const LOCATION_MASK: u32 = (1 << 28) - 1;
    pub fn new(
        loc: LocationIdx,
        inbound: bool,
        outbound: bool,
        wheelchair_in: bool,
        wheelchair_out: bool,
    ) -> Result<Self, FormatError> {
        if loc.0 > Self::LOCATION_MASK {
            return Err(FormatError::Index);
        }
        Ok(Self(
            loc.0
                | (u32::from(inbound) << 28)
                | (u32::from(outbound) << 29)
                | (u32::from(wheelchair_in) << 30)
                | (u32::from(wheelchair_out) << 31),
        ))
    }
    pub fn location(self) -> LocationIdx {
        LocationIdx(self.0 & Self::LOCATION_MASK)
    }
    pub fn inbound(self) -> bool {
        self.0 & (1 << 28) != 0
    }
    pub fn outbound(self) -> bool {
        self.0 & (1 << 29) != 0
    }
    pub fn wheelchair_in(self) -> bool {
        self.0 & (1 << 30) != 0
    }
    pub fn wheelchair_out(self) -> bool {
        self.0 & (1 << 31) != 0
    }
}
/// Catenary v3: 32-bit location index + 32-bit walking duration in seconds.
/// Using a u64 instead of Nigiri's 23+9 packed u32 prevents truncating transfers
/// longer than 511 seconds or losing sub-minute precision.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Pod, Zeroable)]
pub struct PackedFootpath(pub u64);
impl PackedFootpath {
    pub fn new(target: LocationIdx, seconds: u32) -> Result<Self, FormatError> {
        if target == LocationIdx::INVALID || seconds == 0 {
            return Err(FormatError::Index);
        }
        Ok(Self(u64::from(target.0) | (u64::from(seconds) << 32)))
    }
    pub fn target(self) -> LocationIdx {
        LocationIdx(self.0 as u32)
    }
    pub fn seconds(self) -> u32 {
        (self.0 >> 32) as u32
    }
}
/// Catenary v3: 5-bit day offset plus second-of-day in the upper bits.
/// Supports up to 31 days and 23:59:59, preserving exact GTFS seconds.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Pod, Zeroable)]
pub struct Delta(pub u32);
impl Delta {
    pub const SECONDS_PER_DAY: u32 = 86_400;
    pub const MAX_SECONDS: u32 = 32 * Self::SECONDS_PER_DAY - 1;

    pub fn new(days: u16, seconds_after_midnight: u32) -> Result<Self, FormatError> {
        if days >= 32 || seconds_after_midnight >= Self::SECONDS_PER_DAY {
            return Err(FormatError::Index);
        }
        Ok(Self((seconds_after_midnight << 5) | u32::from(days)))
    }
    pub fn from_seconds(seconds: u32) -> Result<Self, FormatError> {
        if seconds > Self::MAX_SECONDS {
            return Err(FormatError::Index);
        }
        Self::new(
            (seconds / Self::SECONDS_PER_DAY) as u16,
            seconds % Self::SECONDS_PER_DAY,
        )
    }
    pub fn days(self) -> u16 {
        (self.0 & 31) as u16
    }
    pub fn seconds_after_midnight(self) -> u32 {
        self.0 >> 5
    }
    pub fn seconds(self) -> u32 {
        u32::from(self.days()) * Self::SECONDS_PER_DAY + self.seconds_after_midnight()
    }
}
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteFlag {
    BikesAllowed,
    CarsAllowed,
    WheelchairAccessible,
    ReservationNotRequired,
}
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Clasz {
    Air,
    HighSpeed,
    LongDistance,
    Coach,
    Night,
    RideSharing,
    Regional,
    Suburban,
    Subway,
    Tram,
    Bus,
    Ship,
    Odm,
    Funicular,
    AerialLift,
    Other,
}
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocationType {
    GeneratedTrack,
    Track,
    Station,
}
/// A source-scoped GTFS stop-pair transfer constraint (v4).
/// Identifiers use compiled LocationIdx, never unqualified GTFS stop IDs.
/// A blocked rule applies to vehicle changes, not to physical pedestrian access.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Pod, Zeroable)]
pub struct StationTransferRule {
    pub from: LocationIdx,
    pub to: LocationIdx,
    pub min_seconds: u32,
    /// 1: prohibited (GTFS transfer_type=3), 0: permitted.
    pub flags: u32,
}
impl StationTransferRule {
    pub fn prohibited(self) -> bool {
        self.flags & 1 != 0
    }
}
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Pod, Zeroable)]
pub struct Range {
    pub from: u32,
    pub to: u32,
}
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Pod, Zeroable)]
pub struct TripTransportRange {
    pub transport: TransportIdx,
    pub stop_from: u16,
    pub stop_to: u16,
}
/// Original operating days of a trip-to-transport association whose
/// transport has been merged. Sorted by range index; absent means the
/// association owns the entire transport calendar.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Pod, Zeroable)]
pub struct TripCalendarOverride {
    pub range: u32,
    pub days: BitfieldIdx,
}
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Pod, Zeroable)]
pub struct Coordinate {
    pub lat: f32,
    pub lon: f32,
}
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Pod, Zeroable)]
pub struct StringRef {
    pub offset: u32,
    pub len: u32,
}
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Pod, Zeroable)]
pub struct SourceRecord {
    pub chateau: StringRef,
    pub onestop_feed_id: StringRef,
    pub attempt_id: StringRef,
}
/// Source-scoped original GTFS trip ID -> internal TripIdx; many IDs may
/// reference one internal trip. Includes the import attempt via SourceIdx.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Pod, Zeroable)]
pub struct TripIdRecord {
    pub trip: TripIdx,
    pub id: StringRef,
    pub source: SourceIdx,
    pub reserved: u16,
}
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Pod, Zeroable)]
pub struct RouteIdRecord {
    pub id: StringRef,
    pub source: SourceIdx,
    pub reserved: u16,
}
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Pod, Zeroable)]
pub struct Section {
    pub offset: u64,
    pub count: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormatError {
    Magic,
    Version,
    Truncated,
    Alignment,
    Overflow,
    Index,
    Layout,
    Utf8,
    SourceOverflow,
}
impl fmt::Display for FormatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for FormatError {}

/// Identity of the graph whose native indexes appear in the OSR match columns.
/// Raw candidates contain no profile, direction or speed-dependent costs.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Pod, Zeroable)]
pub struct OsrMatchGraph {
    pub fingerprint: [u8; 32],
    pub node_count: u64,
    pub way_count: u64,
    pub raw_radius_meters: f32,
    pub reserved: u32,
}

/// One record per timetable location. INVALID platform means unspecified level.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Pod, Zeroable)]
pub struct OsrLocationMatch {
    pub level: f32,
    pub platform_index: u32,
}

/// Portable POD copy of osr::raw_way_candidate, in a CSR by LocationIdx.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Pod, Zeroable)]
pub struct OsrWayCandidate {
    pub distance_to_way: f32,
    pub way_index: u32,
    pub left_node: u32,
    pub left_distance: f32,
    pub right_node: u32,
    pub right_distance: f32,
}

/// A compiler-owned immutable column payload whose bytes live on disk.
///
/// The section is copied into the ordinary timetable container during atomic
/// publication. All columns retain their existing POD layout and are checked
/// for exact byte length before copying and semantically validated at publication.
#[derive(Clone, Copy, Debug)]
pub struct ExternalTimetableSection<'a> {
    pub name: &'static str,
    pub path: &'a std::path::Path,
    pub count: u64,
}

/// Private, immutable column files owned by one Gentian compilation.
/// The directory is unique and is removed on normal exit or error unwinding.
pub struct SpilledTimetable {
    dir: std::path::PathBuf,
    columns: Vec<(&'static str, std::path::PathBuf, u64)>,
}

impl SpilledTimetable {
    fn create(root: &std::path::Path) -> anyhow::Result<Self> {
        std::fs::create_dir_all(root)?;
        let dir = root.join(format!("gentian-timetable-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir)?;
        Ok(Self {
            dir,
            columns: Vec::new(),
        })
    }

    fn spill<T: Pod>(&mut self, name: &'static str, values: &mut Vec<T>) -> anyhow::Result<()> {
        use std::io::Write;
        let path = self.dir.join(name);
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let count = u64::try_from(values.len())?;
        file.write_all(bytemuck::cast_slice(values.as_slice()))?;
        drop(file);
        self.columns.push((name, path, count));
        drop(std::mem::take(values));
        Ok(())
    }

    pub fn sections(&self) -> Vec<ExternalTimetableSection<'_>> {
        self.columns
            .iter()
            .map(|(name, path, count)| ExternalTimetableSection {
                name: *name,
                path: path.as_path(),
                count: *count,
            })
            .collect()
    }

    pub fn string_pool_path(&self) -> &std::path::Path {
        self.columns
            .iter()
            .find(|(name, _, _)| *name == "string_pool")
            .expect("spilled timetable always includes string_pool")
            .1
            .as_path()
    }
}

impl Drop for SpilledTimetable {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.dir) {
            if error.kind() != std::io::ErrorKind::NotFound {
                eprintln!(
                    "Gentian: unable to clean timetable scratch {}: {error}",
                    self.dir.display()
                );
            }
        }
    }
}

macro_rules! columns {
    ($($name:ident: $ty:ty,)*) => {
        #[repr(C)]
        #[derive(Clone, Copy, Debug, Default, Pod, Zeroable)]
        pub struct TimetableHeader {
            pub magic: u32, pub version: u32,
            pub first_utc_day: i32, pub day_count: u32,
            $(pub $name: Section,)*
        }
        // This token can only be issued after validating a complete timetable.
        #[derive(Clone, Copy)]
        pub(crate) struct ValidatedTimetableHeader(TimetableHeader);

        #[derive(Default, Debug)]
        pub struct TimetableOwned {
            pub first_utc_day: i32, pub day_count: u32,
            $(pub $name: Vec<$ty>,)*
        }
        impl TimetableOwned {
            /// Evict assembled schedule columns before opening OSR. Only the
            /// stop coordinates/IDs/names and columns produced by the transfer
            /// stage remain in RAM. The string pool is mapped just for matching.
            /// This is a compiler-only partial timetable, not valid for routing
            /// until the external columns have been streamed back into it.
            pub fn spill_for_osr(&mut self, root: &std::path::Path) -> anyhow::Result<SpilledTimetable> {
                let mut spill = SpilledTimetable::create(root)?;
                $(if !matches!(stringify!($name),
                    "coordinates" | "location_id" | "location_name" |
                    "osr_match_graphs" | "osr_location_matches" |
                    "osr_candidate_offsets" | "osr_candidates" |
                    "footpaths_out_offsets" | "footpaths_out" |
                    "footpaths_in_offsets" | "footpaths_in"
                ) {
                    spill.spill(stringify!($name), &mut self.$name)?;
                })*
                Ok(spill)
            }

            pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
                if self.day_count as usize > MAX_DAYS { return Err(FormatError::Layout); }
                let mut h = TimetableHeader {
                    magic: MAGIC, version: VERSION, first_utc_day: self.first_utc_day,
                    day_count: self.day_count, ..Default::default()
                };
                let mut b = vec![0u8; std::mem::size_of::<TimetableHeader>()];
                $(h.$name = push(&mut b, &self.$name)?;)*
                b[..std::mem::size_of::<TimetableHeader>()].copy_from_slice(bytemuck::bytes_of(&h));
                ZeroCopyTimetable::new(&b)?;
                Ok(b)
            }

            /// Write the current column format without allocating a second copy of
            /// the timetable. The caller must supply an empty, truncated output.
            pub fn write_to<W: std::io::Write + std::io::Seek>(
                &self,
                output: &mut W,
            ) -> anyhow::Result<u64> {
                self.write_to_with_external_sections(output, &[])
            }

            /// Serialize the exact same wire format, copying selected large
            /// POD columns from immutable disk scratch files.
            /// No input column is mmap-copied or rehydrated into a Vec.
            pub fn write_to_with_external_sections<W: std::io::Write + std::io::Seek>(
                &self,
                output: &mut W,
                external: &[ExternalTimetableSection<'_>],
            ) -> anyhow::Result<u64> {
                if self.day_count as usize > MAX_DAYS {
                    return Err(FormatError::Layout.into());
                }
                for (idx, section) in external.iter().enumerate() {
                    anyhow::ensure!(
                        [$(stringify!($name)),*].contains(&section.name),
                        "external timetable section {} is not supported",
                        section.name
                    );
                    anyhow::ensure!(
                        !external[..idx].iter().any(|earlier| earlier.name == section.name),
                        "duplicate external timetable section {}",
                        section.name
                    );
                }
                output.seek(std::io::SeekFrom::Start(0))?;
                output.write_all(bytemuck::bytes_of(&TimetableHeader::default()))?;
                let mut h = TimetableHeader {
                    magic: MAGIC, version: VERSION, first_utc_day: self.first_utc_day,
                    day_count: self.day_count, ..Default::default()
                };
                $(h.$name = write_section_or_external(
                    output, &self.$name, stringify!($name), external,
                )?;)*
                let len = output.stream_position()?;
                output.seek(std::io::SeekFrom::Start(0))?;
                output.write_all(bytemuck::bytes_of(&h))?;
                output.seek(std::io::SeekFrom::Start(len))?;
                Ok(len)
            }
        }
        #[derive(Clone, Copy)]
        pub struct ZeroCopyTimetable<'a> { b: &'a [u8], h: TimetableHeader, station_change_scale: f64 }
        impl<'a> ZeroCopyTimetable<'a> {
            pub fn new(b: &'a [u8]) -> Result<Self, FormatError> {
                if b.len() < std::mem::size_of::<TimetableHeader>() {
                    return Err(FormatError::Truncated);
                }
                let h: TimetableHeader = bytemuck::pod_read_unaligned(
                    &b[..std::mem::size_of::<TimetableHeader>()]);
                if h.magic != MAGIC { return Err(FormatError::Magic); }
                if h.version != VERSION { return Err(FormatError::Version); }
                if h.day_count as usize > MAX_DAYS { return Err(FormatError::Layout); }
                $(view::<$ty>(b, h.$name)?;)*
                let tt = Self { b, h, station_change_scale: 1.0 };
                tt.validate()?;
                Ok(tt)
            }
            /// Fast startup reader for trusted, atomically published Gentian timetables.
            /// Checks every column's bounds/alignment and essential array shapes, but
            /// deliberately avoids the full per-element semantic validation scan.
            /// Do not use for untrusted files; Gentian's publish path uses new().
            pub fn new_fast(b: &'a [u8]) -> Result<Self, FormatError> {
                if b.len() < std::mem::size_of::<TimetableHeader>() {
                    return Err(FormatError::Truncated);
                }
                let h: TimetableHeader = bytemuck::pod_read_unaligned(
                    &b[..std::mem::size_of::<TimetableHeader>()]);
                if h.magic != MAGIC { return Err(FormatError::Magic); }
                if h.version != VERSION { return Err(FormatError::Version); }
                if h.day_count as usize > MAX_DAYS { return Err(FormatError::Layout); }
                $(view::<$ty>(b, h.$name)?;)*
                let tt = Self { b, h, station_change_scale: 1.0 };
                tt.validate_fast_shape()?;
                Ok(tt)
            }
            pub fn header(&self) -> TimetableHeader { self.h }

            pub(crate) fn validated_header(&self) -> ValidatedTimetableHeader {
                ValidatedTimetableHeader(self.h)
            }

            /// Construct a view over the same immutable bytes validated at open.
            /// Only the mmap owner may reuse this header; never use it for
            /// arbitrary or replaced file contents.
            pub(crate) fn from_validated_header(
                bytes: &'a [u8],
                header: ValidatedTimetableHeader,
            ) -> Self {
                Self { b: bytes, h: header.0, station_change_scale: 1.0 }
            }

            $(pub fn $name(&self) -> &'a [$ty] {
                view::<$ty>(self.b, self.h.$name).expect("validated column")
            })*
        }
    }
}
fn push<T: Pod>(b: &mut Vec<u8>, a: &[T]) -> Result<Section, FormatError> {
    while b.len() % 8 != 0 {
        b.push(0);
    }
    let offset = u64::try_from(b.len()).map_err(|_| FormatError::Overflow)?;
    let count = u64::try_from(a.len()).map_err(|_| FormatError::Overflow)?;
    b.extend_from_slice(bytemuck::cast_slice(a));
    Ok(Section { offset, count })
}
/// Identical alignment and section order to `push`, but writes directly
/// to a seekable destination instead of allocating an output-sized Vec.
fn write_section<W: std::io::Write + std::io::Seek, T: Pod>(
    output: &mut W,
    values: &[T],
) -> anyhow::Result<Section> {
    let at = output.stream_position()?;
    let padding = ((8 - at % 8) % 8) as usize;
    output.write_all(&[0u8; 8][..padding])?;
    let offset = at
        .checked_add(padding as u64)
        .ok_or(FormatError::Overflow)?;
    let count = u64::try_from(values.len()).map_err(|_| FormatError::Overflow)?;
    output.write_all(bytemuck::cast_slice(values))?;
    Ok(Section { offset, count })
}

/// Write one column from RAM or copy its exact on-disk representation. The
/// published header's offsets/counts and 8-byte alignment are unchanged.
fn write_section_or_external<W: std::io::Write + std::io::Seek, T: Pod>(
    output: &mut W,
    values: &[T],
    name: &str,
    external: &[ExternalTimetableSection<'_>],
) -> anyhow::Result<Section> {
    use anyhow::{Context, ensure};
    let Some(section) = external.iter().find(|section| section.name == name) else {
        return write_section(output, values);
    };
    ensure!(
        values.is_empty(),
        "external section {name} must have an empty in-memory column"
    );
    let bytes = section
        .count
        .checked_mul(u64::try_from(std::mem::size_of::<T>())?)
        .ok_or(FormatError::Overflow)?;
    let source = std::fs::File::open(section.path).with_context(|| {
        format!(
            "opening external timetable column {}",
            section.path.display()
        )
    })?;
    ensure!(
        source.metadata()?.len() == bytes,
        "external timetable column {name} has unexpected byte size"
    );
    let at = output.stream_position()?;
    let padding = ((8 - at % 8) % 8) as usize;
    output.write_all(&[0u8; 8][..padding])?;
    let offset = at
        .checked_add(padding as u64)
        .ok_or(FormatError::Overflow)?;
    let copied = std::io::copy(
        &mut std::io::BufReader::with_capacity(1024 * 1024, source),
        output,
    )?;
    ensure!(
        copied == bytes,
        "external timetable column {name} changed during publication"
    );
    Ok(Section {
        offset,
        count: section.count,
    })
}

fn view<'a, T: Pod>(b: &'a [u8], sec: Section) -> Result<&'a [T], FormatError> {
    let at = usize::try_from(sec.offset).map_err(|_| FormatError::Overflow)?;
    let n = usize::try_from(sec.count)
        .map_err(|_| FormatError::Overflow)?
        .checked_mul(std::mem::size_of::<T>())
        .ok_or(FormatError::Overflow)?;
    let end = at.checked_add(n).ok_or(FormatError::Overflow)?;
    if at < std::mem::size_of::<TimetableHeader>() {
        return Err(FormatError::Layout);
    }
    if end > b.len() {
        return Err(FormatError::Truncated);
    }
    bytemuck::try_cast_slice(&b[at..end]).map_err(|_| FormatError::Alignment)
}

columns! {
    sources: SourceRecord,
    source_end_days: i32,
    coordinates: Coordinate,
    // Empty for schema-only timetables; otherwise one graph and one CSR row
    // per location, including stops with no raw candidates.
    osr_match_graphs: OsrMatchGraph,
    osr_location_matches: OsrLocationMatch,
    osr_candidate_offsets: u32,
    osr_candidates: OsrWayCandidate,
    location_id: StringRef,
    location_source: SourceIdx,
    location_name: StringRef,
    location_parent: LocationIdx,
    location_type: u8,
    location_transfer_seconds: u32,
    station_transfer_rules: StationTransferRule,
    location_routes_offsets: u32,
    location_routes: RouteIdx,
    footpaths_out_offsets: u32,
    footpaths_out: PackedFootpath,
    footpaths_in_offsets: u32,
    footpaths_in: PackedFootpath,
    route_stop_offsets: u32,
    route_stops: PackedStop,
    route_transport_ranges: Range,
    // Profile events are [departure(0), arrival(1), departure(1), ...,
    // arrival(last)]. The first arrival and final departure are unused.
    timing_profile_offsets: u32,
    timing_profile_events: Delta,
    transport_timing_profile: TimingProfileIdx,
    route_clasz: u8,
    route_section_clasz_offsets: u32,
    route_section_clasz: u8,
    route_traffic_days: BitfieldIdx,
    route_flag_bikes: u64,
    route_flag_cars: u64,
    route_flag_wheelchair: u64,
    route_flag_reservation: u64,
    section_flag_offsets: u32,
    section_flag_bikes: u64,
    section_flag_cars: u64,
    section_flag_wheelchair: u64,
    section_flag_reservation: u64,
    transport_traffic_days: BitfieldIdx,
    transport_route: RouteIdx,
    transport_first_dep_offset: Delta,
    transport_initial_day_offset: u8,
    trip_transport_offsets: u32,
    trip_transport_ranges: TripTransportRange,
    trip_calendar_overrides: TripCalendarOverride,
    transport_to_trip_section_offsets: u32,
    transport_to_trip_section: MergedTripsIdx,
    merged_trip_offsets: u32,
    merged_trips: TripIdx,
    trip_public_route_ids: RouteIdIdx,
    trip_direction_bits: u64,
    trip_ids: TripIdRecord,
    route_ids: RouteIdRecord,
    bitfields: TrafficDays,
    timezone_names: StringRef,
    string_pool: u8,
}

impl TimetableOwned {
    pub fn empty(first_utc_day: i32, day_count: u32) -> Self {
        let mut tt = Self {
            first_utc_day,
            day_count,
            ..Self::default()
        };
        tt.bitfields.push(TrafficDays::default()); // Nigiri empty bitfield #0
        tt.location_routes_offsets.push(0);
        tt.footpaths_out_offsets.push(0);
        tt.footpaths_in_offsets.push(0);
        tt.route_stop_offsets.push(0);
        tt.timing_profile_offsets.push(0);
        tt.route_section_clasz_offsets.push(0);
        tt.section_flag_offsets.push(0);
        tt.trip_transport_offsets.push(0);
        tt.transport_to_trip_section_offsets.push(0);
        tt.merged_trip_offsets.push(0);
        tt
    }
    pub fn add_string(&mut self, value: &str) -> Result<StringRef, FormatError> {
        let offset = u32::try_from(self.string_pool.len()).map_err(|_| FormatError::Overflow)?;
        let len = u32::try_from(value.len()).map_err(|_| FormatError::Overflow)?;
        self.string_pool.extend_from_slice(value.as_bytes());
        Ok(StringRef { offset, len })
    }
    pub fn string(&self, value: StringRef) -> Option<&str> {
        get_string(&self.string_pool, value)
    }
    /// SourceIdx is intentionally a feed/import index, not an agency index.
    /// A château containing two feeds registers two distinct sources.
    /// Source ordering is determined by the future compiler's registration order.
    pub fn add_source(
        &mut self,
        chateau: &str,
        feed: &str,
        attempt: &str,
    ) -> Result<SourceIdx, FormatError> {
        for (i, s) in self.sources.iter().enumerate() {
            if self.string(s.chateau) == Some(chateau)
                && self.string(s.onestop_feed_id) == Some(feed)
                && self.string(s.attempt_id) == Some(attempt)
            {
                return Ok(SourceIdx(i as u16));
            }
        }
        let idx = u16::try_from(self.sources.len()).map_err(|_| FormatError::SourceOverflow)?;
        if idx == u16::MAX {
            return Err(FormatError::SourceOverflow);
        }
        let chateau = self.add_string(chateau)?;
        let onestop_feed_id = self.add_string(feed)?;
        let attempt_id = self.add_string(attempt)?;
        self.sources.push(SourceRecord {
            chateau,
            onestop_feed_id,
            attempt_id,
        });
        self.source_end_days.push(0);
        Ok(SourceIdx(idx))
    }
    pub fn add_trip_id(
        &mut self,
        source: SourceIdx,
        trip: TripIdx,
        raw_id: &str,
    ) -> Result<TripIdIdx, FormatError> {
        if source.idx() >= self.sources.len() {
            return Err(FormatError::Index);
        }
        let idx = u32::try_from(self.trip_ids.len()).map_err(|_| FormatError::Overflow)?;
        let id = self.add_string(raw_id)?;
        self.trip_ids.push(TripIdRecord {
            trip,
            id,
            source,
            reserved: 0,
        });
        Ok(TripIdIdx(idx))
    }
    pub fn add_route_id(
        &mut self,
        source: SourceIdx,
        raw_id: &str,
    ) -> Result<RouteIdIdx, FormatError> {
        if source.idx() >= self.sources.len() {
            return Err(FormatError::Index);
        }
        let idx = u32::try_from(self.route_ids.len()).map_err(|_| FormatError::Overflow)?;
        let id = self.add_string(raw_id)?;
        self.route_ids.push(RouteIdRecord {
            id,
            source,
            reserved: 0,
        });
        Ok(RouteIdIdx(idx))
    }
}
fn get_string(pool: &[u8], r: StringRef) -> Option<&str> {
    let a = r.offset as usize;
    let b = a.checked_add(r.len as usize)?;
    std::str::from_utf8(pool.get(a..b)?).ok()
}
fn csr(o: &[u32], n: usize, rows: usize) -> Result<(), FormatError> {
    if o.len() != rows.checked_add(1).ok_or(FormatError::Overflow)?
        || o.first() != Some(&0)
        || o.last().copied().map(|x| x as usize) != Some(n)
        || o.windows(2).any(|w| w[0] > w[1])
    {
        return Err(FormatError::Layout);
    }
    Ok(())
}
impl ZeroCopyTimetable<'_> {
    /// Query-local station change policy. Below 1 m/s, allow proportionally
    /// more time to change vehicles; never shorten the published minimum.
    /// This view shares the immutable mmap and does not modify OSR walks.
    pub fn with_pedestrian_speed(mut self, speed: f32) -> Self {
        self.station_change_scale = if speed.is_finite() && speed > 0.0 && speed < 1.0 {
            1.0 / f64::from(speed)
        } else {
            1.0
        };
        self
    }

    #[inline]
    pub(crate) fn scale_station_change_seconds(&self, seconds: u32) -> u32 {
        if self.station_change_scale == 1.0 {
            seconds
        } else {
            (f64::from(seconds) * self.station_change_scale).ceil() as u32
        }
    }

    #[inline]
    pub(crate) fn station_change_seconds(&self, stop: usize) -> u32 {
        self.scale_station_change_seconds(self.location_transfer_seconds()[stop])
    }

    /// Sparse, sorted stop-pair interchange constraints. Unlisted stop pairs
    /// inherit the timetable's per-location minimum transfer times.
    pub fn station_transfer_rule(
        &self,
        from: LocationIdx,
        to: LocationIdx,
    ) -> Option<StationTransferRule> {
        let rules = self.station_transfer_rules();
        rules
            .binary_search_by_key(&(from.0, to.0), |r| (r.from.0, r.to.0))
            .ok()
            .map(|idx| rules[idx])
    }
}
impl ZeroCopyTimetable<'_> {
    fn validate_osr_matches(&self) -> Result<(), FormatError> {
        if self.osr_match_graphs().is_empty() {
            return if self.osr_location_matches().is_empty()
                && self.osr_candidate_offsets().is_empty()
                && self.osr_candidates().is_empty()
            {
                Ok(())
            } else {
                Err(FormatError::Layout)
            };
        }
        if self.osr_match_graphs().len() != 1
            || self.osr_location_matches().len() != self.coordinates().len()
        {
            return Err(FormatError::Layout);
        }
        let graph = &self.osr_match_graphs()[0];
        if !graph.raw_radius_meters.is_finite()
            || graph.raw_radius_meters <= 0.0
            || graph.reserved != 0
            || graph.fingerprint == [0; 32]
        {
            return Err(FormatError::Layout);
        }
        csr(
            self.osr_candidate_offsets(),
            self.osr_candidates().len(),
            self.coordinates().len(),
        )?;
        for location in self.osr_location_matches() {
            if !location.level.is_finite() {
                return Err(FormatError::Layout);
            }
        }
        for candidate in self.osr_candidates() {
            if u64::from(candidate.way_index) >= graph.way_count
                || [candidate.left_node, candidate.right_node]
                    .iter()
                    .any(|&node| node != u32::MAX && u64::from(node) >= graph.node_count)
            {
                return Err(FormatError::Index);
            }
            if [
                candidate.distance_to_way,
                candidate.left_distance,
                candidate.right_distance,
            ]
            .iter()
            .any(|d| !d.is_finite() || *d < 0.0)
            {
                return Err(FormatError::Layout);
            }
        }
        Ok(())
    }

    pub fn osr_candidates_for(&self, location: LocationIdx) -> &[OsrWayCandidate] {
        let offsets = self.osr_candidate_offsets();
        if location.idx() + 1 >= offsets.len() {
            return &[];
        }
        &self.osr_candidates()
            [offsets[location.idx()] as usize..offsets[location.idx() + 1] as usize]
    }
}

impl ZeroCopyTimetable<'_> {
    /// O(1) structural checks for previously validated immutable timetables.
    /// This does NOT establish deep semantic validity of an arbitrary input.
    fn validate_fast_shape(&self) -> Result<(), FormatError> {
        let n = self.coordinates().len();
        let r = self.route_transport_ranges().len();
        let t = self.transport_route().len();
        let src = self.sources().len();
        let trips = self
            .trip_transport_offsets()
            .len()
            .checked_sub(1)
            .ok_or(FormatError::Layout)?;
        if src >= u16::MAX as usize
            || self.source_end_days().len() != src
            || self.bitfields().first() != Some(&TrafficDays::default())
        {
            return Err(FormatError::Layout);
        }
        for len in [
            self.location_id().len(),
            self.location_source().len(),
            self.location_name().len(),
            self.location_parent().len(),
            self.location_type().len(),
            self.location_transfer_seconds().len(),
        ] {
            if len != n {
                return Err(FormatError::Layout);
            }
        }
        for len in [self.route_clasz().len(), self.route_traffic_days().len()] {
            if len != r {
                return Err(FormatError::Layout);
            }
        }
        for len in [
            self.transport_traffic_days().len(),
            self.transport_timing_profile().len(),
            self.transport_first_dep_offset().len(),
            self.transport_initial_day_offset().len(),
        ] {
            if len != t {
                return Err(FormatError::Layout);
            }
        }
        if self.trip_public_route_ids().len() != trips {
            return Err(FormatError::Layout);
        }
        if !self.osr_match_graphs().is_empty() {
            if self.osr_match_graphs().len() != 1 || self.osr_location_matches().len() != n {
                return Err(FormatError::Layout);
            }
            check_csr_ends(self.osr_candidate_offsets(), self.osr_candidates().len(), n)?;
        } else if !self.osr_location_matches().is_empty()
            || !self.osr_candidate_offsets().is_empty()
            || !self.osr_candidates().is_empty()
        {
            return Err(FormatError::Layout);
        }
        check_csr_ends(
            self.location_routes_offsets(),
            self.location_routes().len(),
            n,
        )?;
        check_csr_ends(self.footpaths_out_offsets(), self.footpaths_out().len(), n)?;
        check_csr_ends(self.footpaths_in_offsets(), self.footpaths_in().len(), n)?;
        check_csr_ends(self.route_stop_offsets(), self.route_stops().len(), r)?;
        check_csr_ends(
            self.route_section_clasz_offsets(),
            self.route_section_clasz().len(),
            r,
        )?;
        check_csr_ends(
            self.section_flag_offsets(),
            self.route_section_clasz().len(),
            r,
        )?;
        check_csr_ends(
            self.trip_transport_offsets(),
            self.trip_transport_ranges().len(),
            trips,
        )?;
        check_csr_ends(
            self.transport_to_trip_section_offsets(),
            self.transport_to_trip_section().len(),
            t,
        )?;
        check_csr_ends(
            self.merged_trip_offsets(),
            self.merged_trips().len(),
            self.merged_trip_offsets()
                .len()
                .checked_sub(1)
                .ok_or(FormatError::Layout)?,
        )?;
        Ok(())
    }
}
fn check_csr_ends(offsets: &[u32], count: usize, rows: usize) -> Result<(), FormatError> {
    if offsets.len() != rows.checked_add(1).ok_or(FormatError::Overflow)?
        || offsets.first() != Some(&0)
        || offsets.last().copied().map(|x| x as usize) != Some(count)
    {
        return Err(FormatError::Layout);
    }
    Ok(())
}

impl ZeroCopyTimetable<'_> {
    fn validate(&self) -> Result<(), FormatError> {
        let n = self.coordinates().len();
        let r = self.route_transport_ranges().len();
        let t = self.transport_route().len();
        let trips = self
            .trip_transport_offsets()
            .len()
            .checked_sub(1)
            .ok_or(FormatError::Layout)?;
        let src = self.sources().len();
        if src >= u16::MAX as usize
            || self.source_end_days().len() != src
            || self.bitfields().first() != Some(&TrafficDays::default())
        {
            return Err(FormatError::Layout);
        }
        for len in [
            self.location_id().len(),
            self.location_source().len(),
            self.location_name().len(),
            self.location_parent().len(),
            self.location_type().len(),
            self.location_transfer_seconds().len(),
        ] {
            if len != n {
                return Err(FormatError::Layout);
            }
        }
        self.validate_osr_matches()?;
        let mut previous = None;
        for rule in self.station_transfer_rules() {
            if rule.from.idx() >= n || rule.to.idx() >= n || rule.flags > 1 {
                return Err(FormatError::Index);
            }
            let key = (rule.from.0, rule.to.0);
            if previous.is_some_and(|p| p >= key) {
                return Err(FormatError::Layout);
            }
            previous = Some(key);
        }
        csr(
            self.location_routes_offsets(),
            self.location_routes().len(),
            n,
        )?;
        csr(self.footpaths_out_offsets(), self.footpaths_out().len(), n)?;
        csr(self.footpaths_in_offsets(), self.footpaths_in().len(), n)?;
        csr(self.route_stop_offsets(), self.route_stops().len(), r)?;
        csr(
            self.route_section_clasz_offsets(),
            self.route_section_clasz().len(),
            r,
        )?;
        csr(
            self.section_flag_offsets(),
            self.route_section_clasz().len(),
            r,
        )?;
        for len in [self.route_clasz().len(), self.route_traffic_days().len()] {
            if len != r {
                return Err(FormatError::Layout);
            }
        }
        for len in [
            self.transport_traffic_days().len(),
            self.transport_timing_profile().len(),
            self.transport_first_dep_offset().len(),
            self.transport_initial_day_offset().len(),
        ] {
            if len != t {
                return Err(FormatError::Layout);
            }
        }
        csr(
            self.trip_transport_offsets(),
            self.trip_transport_ranges().len(),
            trips,
        )?;
        csr(
            self.transport_to_trip_section_offsets(),
            self.transport_to_trip_section().len(),
            t,
        )?;
        if self.merged_trip_offsets().first() != Some(&0)
            || self
                .merged_trip_offsets()
                .last()
                .copied()
                .map(|x| x as usize)
                != Some(self.merged_trips().len())
            || self.merged_trip_offsets().windows(2).any(|w| w[0] > w[1])
        {
            return Err(FormatError::Layout);
        }
        if self.trip_public_route_ids().len() != trips {
            return Err(FormatError::Layout);
        }
        let pool = self.string_pool();
        for entry in self.sources() {
            for strref in [entry.chateau, entry.onestop_feed_id, entry.attempt_id] {
                if get_string(pool, strref).is_none() {
                    return Err(FormatError::Utf8);
                }
            }
        }
        for strref in self
            .location_id()
            .iter()
            .chain(self.location_name())
            .chain(self.timezone_names())
        {
            if get_string(pool, *strref).is_none() {
                return Err(FormatError::Utf8);
            }
        }
        for s in self.location_source() {
            if s.idx() >= src {
                return Err(FormatError::Index);
            }
        }
        for x in self.trip_ids() {
            if x.source.idx() >= src
                || x.trip.idx() >= trips
                || x.reserved != 0
                || get_string(pool, x.id).is_none()
            {
                return Err(FormatError::Index);
            }
        }
        for x in self.route_ids() {
            if x.source.idx() >= src || x.reserved != 0 || get_string(pool, x.id).is_none() {
                return Err(FormatError::Index);
            }
        }
        for id in self.trip_public_route_ids() {
            if id.idx() >= self.route_ids().len() {
                return Err(FormatError::Index);
            }
        }
        for id in self
            .transport_traffic_days()
            .iter()
            .chain(self.route_traffic_days())
        {
            if id.idx() >= self.bitfields().len() {
                return Err(FormatError::Index);
            }
        }
        for id in self.transport_route().iter().chain(self.location_routes()) {
            if id.idx() >= r {
                return Err(FormatError::Index);
            }
        }
        for p in self.location_parent() {
            if *p != LocationIdx::INVALID && p.idx() >= n {
                return Err(FormatError::Index);
            }
        }
        for p in self.footpaths_out().iter().chain(self.footpaths_in()) {
            if p.target().idx() >= n || p.seconds() == 0 {
                return Err(FormatError::Index);
            }
        }
        // RAPTOR early pruning requires each stop's footpaths in ascending
        // walk time. Timetables compiled before this ordering must be rebuilt.
        for (offsets, paths) in [
            (self.footpaths_out_offsets(), self.footpaths_out()),
            (self.footpaths_in_offsets(), self.footpaths_in()),
        ] {
            for w in offsets.windows(2) {
                let run = &paths[w[0] as usize..w[1] as usize];
                if run.windows(2).any(|p| p[0].seconds() > p[1].seconds()) {
                    return Err(FormatError::Layout);
                }
            }
        }
        let profiles = self
            .timing_profile_offsets()
            .len()
            .checked_sub(1)
            .ok_or(FormatError::Layout)?;
        csr(
            self.timing_profile_offsets(),
            self.timing_profile_events().len(),
            profiles,
        )?;
        for time in self
            .timing_profile_events()
            .iter()
            .chain(self.transport_first_dep_offset())
        {
            if time.seconds_after_midnight() >= Delta::SECONDS_PER_DAY {
                return Err(FormatError::Index);
            }
        }
        for p in self.route_stops() {
            if p.location().idx() >= n {
                return Err(FormatError::Index);
            }
        }
        for pair in self.trip_transport_ranges() {
            if pair.transport.idx() >= t || pair.stop_from > pair.stop_to {
                return Err(FormatError::Index);
            }
        }
        let overrides = self.trip_calendar_overrides();
        if overrides.windows(2).any(|w| w[0].range >= w[1].range) {
            return Err(FormatError::Index);
        }
        for entry in overrides {
            let Some(range) = self.trip_transport_ranges().get(entry.range as usize) else {
                return Err(FormatError::Index);
            };
            let Some(days) = self.bitfields().get(entry.days.idx()) else {
                return Err(FormatError::Index);
            };
            let combined = &self.bitfields()[self.transport_traffic_days()[range.transport.idx()].idx()];
            if days.words.iter().zip(combined.words).any(|(&a, b)| a & !b != 0) {
                return Err(FormatError::Index);
            }
        }
        for trip in self.merged_trips() {
            if trip.idx() >= trips {
                return Err(FormatError::Index);
            }
        }
        for group in self.transport_to_trip_section() {
            if group.idx() >= self.merged_trip_offsets().len() - 1 {
                return Err(FormatError::Index);
            }
        }
        for (i, rr) in self.route_transport_ranges().iter().enumerate() {
            if rr.from > rr.to || rr.to as usize > t {
                return Err(FormatError::Index);
            }
            let stops = (self.route_stop_offsets()[i + 1] - self.route_stop_offsets()[i]) as usize;
            let events = stops
                .checked_sub(1)
                .and_then(|n| n.checked_mul(2))
                .ok_or(FormatError::Overflow)?;
            for j in rr.from..rr.to {
                let transport = j as usize;
                if self.transport_route()[transport] != RouteIdx(i as u32) {
                    return Err(FormatError::Layout);
                }
                let profile = self.transport_timing_profile()[transport].idx();
                if profile >= profiles {
                    return Err(FormatError::Index);
                }
                let offsets = self.timing_profile_offsets();
                if (offsets[profile + 1] - offsets[profile]) as usize != events {
                    return Err(FormatError::Layout);
                }
            }
        }
        Ok(())
    }
    pub fn source(&self, s: SourceIdx) -> Option<(&str, &str, &str)> {
        let r = self.sources().get(s.idx())?;
        Some((
            self.get_string(r.chateau)?,
            self.get_string(r.onestop_feed_id)?,
            self.get_string(r.attempt_id)?,
        ))
    }
    pub fn get_string(&self, r: StringRef) -> Option<&str> {
        get_string(self.string_pool(), r)
    }
    pub fn trip_by_source_id(&self, src: SourceIdx, id: &str) -> Option<TripIdx> {
        self.trip_ids()
            .iter()
            .find(|r| r.source == src && self.get_string(r.id) == Some(id))
            .map(|r| r.trip)
    }
    pub fn route_by_source_id(&self, src: SourceIdx, id: &str) -> Option<RouteIdIdx> {
        self.route_ids()
            .iter()
            .position(|r| r.source == src && self.get_string(r.id) == Some(id))
            .and_then(|x| u32::try_from(x).ok())
            .map(RouteIdIdx)
    }
    pub fn trip_range_days(&self, range: usize) -> Option<&TrafficDays> {
        let transport = self.trip_transport_ranges().get(range)?.transport;
        let overrides = self.trip_calendar_overrides();
        let days = match overrides.binary_search_by_key(&range, |o| o.range as usize) {
            Ok(i) => overrides[i].days,
            Err(_) => *self.transport_traffic_days().get(transport.idx())?,
        };
        self.bitfields().get(days.idx())
    }
    pub fn is_transport_active(&self, t: TransportIdx, day: DayIdx) -> bool {
        self.transport_traffic_days()
            .get(t.idx())
            .and_then(|x| self.bitfields().get(x.idx()))
            .is_some_and(|x| x.test(day.idx()))
    }
    pub fn is_route_active(&self, r: RouteIdx, day: DayIdx) -> bool {
        self.route_traffic_days()
            .get(r.idx())
            .and_then(|x| self.bitfields().get(x.idx()))
            .is_some_and(|x| x.test(day.idx()))
    }
    pub fn routes_at(&self, loc: LocationIdx) -> &[RouteIdx] {
        let i = loc.idx();
        let o = self.location_routes_offsets();
        if i + 1 >= o.len() {
            return &[];
        }
        &self.location_routes()[o[i] as usize..o[i + 1] as usize]
    }
    pub fn stops_on(&self, r: RouteIdx) -> &[PackedStop] {
        let i = r.idx();
        let o = self.route_stop_offsets();
        if i + 1 >= o.len() {
            return &[];
        }
        &self.route_stops()[o[i] as usize..o[i + 1] as usize]
    }
    pub fn footpaths_from(&self, loc: LocationIdx) -> &[PackedFootpath] {
        let i = loc.idx();
        let o = self.footpaths_out_offsets();
        if i + 1 >= o.len() {
            return &[];
        }
        &self.footpaths_out()[o[i] as usize..o[i + 1] as usize]
    }
    /// Inbound footpaths ending at loc, storing the predecessor as target.
    /// Used for true reverse-time routing without constructing a new graph.
    pub fn footpaths_to(&self, loc: LocationIdx) -> &[PackedFootpath] {
        let i = loc.idx();
        let o = self.footpaths_in_offsets();
        if i + 1 >= o.len() {
            return &[];
        }
        &self.footpaths_in()[o[i] as usize..o[i + 1] as usize]
    }
    /// Shared, stop-order event offsets for one transport. Resolution is O(1)
    /// and the slice can be reused throughout an entire RAPTOR route scan.
    pub fn events_for_transport(&self, transport: TransportIdx) -> Option<&[Delta]> {
        let profile = self.transport_timing_profile().get(transport.idx())?.idx();
        let from = *self.timing_profile_offsets().get(profile)? as usize;
        let to = *self.timing_profile_offsets().get(profile + 1)? as usize;
        self.timing_profile_events().get(from..to)
    }

    pub fn event_time(
        &self,
        route: RouteIdx,
        transport: TransportIdx,
        stop: usize,
        arrival: bool,
    ) -> Option<Delta> {
        let rr = *self.route_transport_ranges().get(route.idx())?;
        let n = self.stops_on(route).len();
        if transport.0 < rr.from
            || transport.0 >= rr.to
            || (arrival && (stop == 0 || stop >= n))
            || (!arrival && stop.checked_add(1)? >= n)
        {
            return None;
        }
        let slot = if arrival { stop * 2 - 1 } else { stop * 2 };
        self.events_for_transport(transport)?.get(slot).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_shared_profile_preserves_second_exact_event_lookups() {
        let mut tt = TimetableOwned::empty(20_000, 1);
        tt.add_source("c", "f", "a").unwrap();
        for _ in 0..3 {
            tt.coordinates.push(Coordinate::default());
            tt.location_id.push(StringRef::default());
            tt.location_name.push(StringRef::default());
            tt.location_source.push(SourceIdx(0));
            tt.location_parent.push(LocationIdx::INVALID);
            tt.location_type.push(0);
            tt.location_transfer_seconds.push(120);
            tt.location_routes_offsets.push(0);
            tt.footpaths_out_offsets.push(0);
            tt.footpaths_in_offsets.push(0);
            tt.route_stops.push(
                PackedStop::new(
                    LocationIdx(tt.route_stops.len() as u32),
                    true,
                    true,
                    true,
                    true,
                )
                .unwrap(),
            );
        }
        tt.route_stop_offsets.push(3);
        tt.route_transport_ranges.push(Range { from: 0, to: 2 });
        tt.route_clasz.push(Clasz::Bus as u8);
        tt.route_traffic_days.push(BitfieldIdx(0));
        tt.route_section_clasz_offsets.push(0);
        tt.section_flag_offsets.push(0);
        tt.timing_profile_events.extend([
            Delta::from_seconds(0).unwrap(),
            Delta::from_seconds(631).unwrap(),
            Delta::from_seconds(725).unwrap(),
            Delta::from_seconds(1409).unwrap(),
        ]);
        tt.timing_profile_offsets.push(4);
        tt.transport_route.extend([RouteIdx(0), RouteIdx(0)]);
        tt.transport_timing_profile
            .extend([TimingProfileIdx(0), TimingProfileIdx(0)]);
        tt.transport_traffic_days
            .extend([BitfieldIdx(0), BitfieldIdx(0)]);
        tt.transport_first_dep_offset.extend([
            Delta::from_seconds(28_800).unwrap(),
            Delta::from_seconds(29_700).unwrap(),
        ]);
        tt.transport_initial_day_offset.extend([0, 0]);
        tt.transport_to_trip_section_offsets.extend([0, 0]);
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        assert_eq!(
            view.events_for_transport(TransportIdx(0)),
            view.events_for_transport(TransportIdx(1))
        );
        assert_eq!(
            view.event_time(RouteIdx(0), TransportIdx(1), 1, true)
                .unwrap()
                .seconds(),
            631
        );
        assert_eq!(
            view.event_time(RouteIdx(0), TransportIdx(0), 2, true)
                .unwrap()
                .seconds(),
            1409
        );
        assert!(
            view.event_time(RouteIdx(0), TransportIdx(1), 2, false)
                .is_none()
        );
        let mut invalid = bytes.clone();
        invalid[4..8].copy_from_slice(&4u32.to_ne_bytes());
        assert!(matches!(
            ZeroCopyTimetable::new(&invalid),
            Err(FormatError::Version)
        ));
    }
    #[test]
    fn second_precision_storage_layout() {
        assert_eq!(std::mem::size_of::<SourceIdx>(), 2);
        assert_eq!(std::mem::size_of::<TrafficDays>(), 64);
        assert_eq!(std::mem::size_of::<PackedStop>(), 4);
        assert_eq!(std::mem::size_of::<PackedFootpath>(), 8);
        assert_eq!(std::mem::size_of::<Delta>(), 4);
        let p = PackedStop::new(LocationIdx(42), true, false, true, false).unwrap();
        assert_eq!(p.0, 42 | (1 << 28) | (1 << 30));
        assert_eq!(
            PackedFootpath::new(LocationIdx(7), 9).unwrap().0,
            7 | (9_u64 << 32)
        );
        assert_eq!(Delta::from_seconds(86_400 + 55).unwrap().seconds(), 86_455);
        assert_eq!(Delta::from_seconds(86_400 + 55).unwrap().days(), 1);
        let mut b = TrafficDays::default();
        for n in [0, 63, 64, 511] {
            b.set(n, true).unwrap();
        }
        for n in [1, 64, 65] {
            assert!(b.shift_left(1).test(n));
        }
        assert!(!b.shift_left(1).test(511));
    }
    #[test]
    fn distinct_chateaux_feeds_and_attempts_never_collide() {
        let mut tt = TimetableOwned::empty(20000, 400);
        let a = tt.add_source("C1", "F1", "A1").unwrap();
        let b = tt.add_source("C2", "F1", "A1").unwrap();
        let c = tt.add_source("C1", "F1", "A2").unwrap();
        assert_eq!(tt.add_source("C1", "F1", "A1").unwrap(), a);
        assert_ne!(a, b);
        assert_ne!(a, c);
        tt.add_trip_id(a, TripIdx(0), "T1").unwrap();
        tt.add_trip_id(b, TripIdx(1), "T1").unwrap();
        tt.add_trip_id(c, TripIdx(2), "T1").unwrap();
        let a_route = tt.add_route_id(a, "R1").unwrap();
        let b_route = tt.add_route_id(b, "R1").unwrap();
        tt.trip_public_route_ids = vec![a_route, b_route, a_route];
        tt.trip_transport_offsets = vec![0, 0, 0, 0];
        let binary = tt.encode().unwrap();
        let decoded = ZeroCopyTimetable::new(&binary).unwrap();
        assert_eq!(decoded.source(a), Some(("C1", "F1", "A1")));
        assert_eq!(decoded.trip_by_source_id(a, "T1"), Some(TripIdx(0)));
        assert_eq!(decoded.trip_by_source_id(b, "T1"), Some(TripIdx(1)));
        assert_eq!(decoded.trip_by_source_id(c, "T1"), Some(TripIdx(2)));
        assert_ne!(
            decoded.route_by_source_id(a, "R1"),
            decoded.route_by_source_id(b, "R1")
        );
    }

    #[test]
    fn packed_values_reject_out_of_range_indices_and_durations() {
        assert_eq!(
            TrafficDays::default().set(MAX_DAYS, true),
            Err(FormatError::Index)
        );
        assert_eq!(
            PackedStop::new(LocationIdx(1 << 28), true, true, false, false),
            Err(FormatError::Index)
        );
        assert_eq!(
            PackedFootpath::new(LocationIdx(u32::MAX), 1),
            Err(FormatError::Index)
        );
        assert_eq!(
            PackedFootpath::new(LocationIdx(1), 0),
            Err(FormatError::Index)
        );
        assert_eq!(
            PackedFootpath::new(LocationIdx(1), 512).unwrap().seconds(),
            512
        );
        assert_eq!(
            PackedFootpath::new(LocationIdx(1), 9_001)
                .unwrap()
                .seconds(),
            9_001
        );
        assert_eq!(Delta::new(32, 0), Err(FormatError::Index));
        assert_eq!(Delta::from_seconds(32 * 86_400), Err(FormatError::Index));
        assert_eq!(Delta::new(0, 86_400), Err(FormatError::Index));
    }
    #[test]
    fn streamed_binary_matches_encoded_v4_bytes() {
        use std::io::Cursor;
        for day_count in [1, 35, 512] {
            let mut tt = TimetableOwned::empty(20_000, day_count);
            let a = tt.add_source("C1", "F1", "A1").unwrap();
            let b = tt.add_source("C2", "F2", "A2").unwrap();
            tt.add_route_id(a, "R1").unwrap();
            tt.add_route_id(b, "R2").unwrap();
            let expected = tt.encode().unwrap();
            let mut output = Cursor::new(Vec::new());
            let written = tt.write_to(&mut output).unwrap();
            assert_eq!(written as usize, expected.len());
            let bytes = output.into_inner();
            assert_eq!(bytes, expected);
            ZeroCopyTimetable::new(&bytes).unwrap();
        }
    }

    #[test]
    fn streaming_rejects_invalid_day_count_before_writing() {
        use std::io::Cursor;
        let mut tt = TimetableOwned::empty(0, 513);
        let mut output = Cursor::new(Vec::new());
        assert!(tt.write_to(&mut output).is_err());
        assert!(output.into_inner().is_empty());
        tt.day_count = 512;
        assert!(tt.write_to(&mut Cursor::new(Vec::new())).is_ok());
    }

    #[test]
    fn spill_schedule_columns_preserves_wire_bytes_and_releases_capacity() {
        let root = std::env::temp_dir();
        let mut tt = osr_fixture();
        let expected = tt.encode().unwrap();
        let spill = tt.spill_for_osr(&root).unwrap();
        let dir = spill.dir.clone();
        assert_eq!(tt.string_pool.capacity(), 0);
        assert_eq!(tt.location_routes.capacity(), 0);
        assert_eq!(tt.sources.capacity(), 0);
        assert_eq!(tt.bitfields.capacity(), 0);
        assert!(!tt.coordinates.is_empty());
        assert!(!tt.osr_candidates.is_empty());
        let mut out = std::io::Cursor::new(Vec::new());
        tt.write_to_with_external_sections(&mut out, &spill.sections())
            .unwrap();
        assert_eq!(out.into_inner(), expected);
        drop(spill);
        assert!(!dir.exists());
    }

    fn osr_fixture() -> TimetableOwned {
        let mut tt = TimetableOwned::empty(20_000, 1);
        tt.add_source("c", "f", "a").unwrap();
        for _ in 0..2 {
            tt.coordinates.push(Coordinate::default());
            tt.location_id.push(StringRef::default());
            tt.location_name.push(StringRef::default());
            tt.location_source.push(SourceIdx(0));
            tt.location_parent.push(LocationIdx::INVALID);
            tt.location_type.push(0);
            tt.location_transfer_seconds.push(120);
            tt.location_routes_offsets.push(0);
            tt.footpaths_out_offsets.push(0);
            tt.footpaths_in_offsets.push(0);
        }
        tt.osr_match_graphs.push(OsrMatchGraph {
            fingerprint: [7; 32],
            node_count: 3,
            way_count: 2,
            raw_radius_meters: 250.0,
            reserved: 0,
        });
        tt.osr_location_matches = vec![
            OsrLocationMatch {
                level: -1.0,
                platform_index: 0,
            },
            OsrLocationMatch {
                level: 0.0,
                platform_index: u32::MAX,
            },
        ];
        tt.osr_candidate_offsets = vec![0, 1, 1];
        tt.osr_candidates.push(OsrWayCandidate {
            distance_to_way: 3.5,
            way_index: 1,
            left_node: 2,
            left_distance: 4.25,
            right_node: u32::MAX,
            right_distance: 0.0,
        });
        tt
    }

    #[test]
    fn persisted_osr_matches_preserve_graph_levels_empty_stops_and_streaming_layout() {
        let tt = osr_fixture();
        let bytes = tt.encode().unwrap();
        let mut stream = std::io::Cursor::new(Vec::new());
        tt.write_to(&mut stream).unwrap();
        assert_eq!(bytes, stream.into_inner());
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        assert_eq!(view.osr_match_graphs()[0].fingerprint, [7; 32]);
        assert_eq!(view.osr_location_matches()[0].level, -1.0);
        let candidates = view.osr_candidates_for(LocationIdx(0));
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].way_index, 1);
        assert_eq!(candidates[0].left_distance, 4.25);
        assert!(view.osr_candidates_for(LocationIdx(1)).is_empty());
        assert!(view.osr_candidates_for(LocationIdx(u32::MAX)).is_empty());
    }

    #[test]
    fn persisted_osr_matches_reject_broken_offsets_indexes_and_nonfinite_values() {
        let mut tt = osr_fixture();
        tt.osr_candidate_offsets[1] = 2;
        assert!(tt.encode().is_err());
        tt.osr_candidate_offsets[1] = 1;
        tt.osr_candidates[0].way_index = 2;
        assert!(matches!(tt.encode(), Err(FormatError::Index)));
        tt.osr_candidates[0].way_index = 1;
        tt.osr_candidates[0].left_node = 3;
        assert!(matches!(tt.encode(), Err(FormatError::Index)));
        tt.osr_candidates[0].left_node = 2;
        tt.osr_candidates[0].distance_to_way = f32::NAN;
        assert!(tt.encode().is_err());
        tt.osr_candidates[0].distance_to_way = 3.5;
        tt.osr_location_matches[0].level = f32::INFINITY;
        assert!(tt.encode().is_err());
        tt.osr_location_matches[0].level = -1.0;
        tt.osr_match_graphs.clear();
        assert!(tt.encode().is_err());
    }

    #[test]
    fn rejects_old_version_and_truncation() {
        let b = TimetableOwned::empty(20000, 400).encode().unwrap();
        assert_eq!(
            ZeroCopyTimetable::new(&b).unwrap().header().version,
            VERSION
        );
        let mut older = b.clone();
        older[4..8].copy_from_slice(&1u32.to_ne_bytes());
        assert!(matches!(
            ZeroCopyTimetable::new(&older),
            Err(FormatError::Version)
        ));
        let mut v2 = b.clone();
        v2[4..8].copy_from_slice(&2u32.to_ne_bytes());
        assert!(matches!(
            ZeroCopyTimetable::new(&v2),
            Err(FormatError::Version)
        ));
        let mut v3 = b.clone();
        v3[4..8].copy_from_slice(&3u32.to_ne_bytes());
        assert!(matches!(
            ZeroCopyTimetable::new(&v3),
            Err(FormatError::Version)
        ));
        let mut cut = b;
        cut.pop();
        assert!(ZeroCopyTimetable::new(&cut).is_err());
    }
}

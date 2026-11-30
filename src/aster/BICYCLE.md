# Walking, cycling and dismounting in one Aster dataset

The shared `.aster` file contains foot and bike graph views with shared street
geometry and spatial lookup. Both views retain their directed profile costs
and all connections between IFC partitions. `bike-with-dismount` searches both
views in one query: riding uses bicycle edges, and pushing uses walking edges
whose source-derived bicycle policy permits taking a bicycle through.

## CLI

The Germany workflow creates a combined `germany.aster`. To combine two
compatible imported profiles manually:

```sh
aster pack --foot germany-foot.aster --bike germany-bike.aster \
  --output germany.aster
aster info --graph germany.aster
```

Route with an owned bicycle, including dismounting and remounting:

```sh
aster route --graph germany.aster --profile bike-with-dismount \
  --from 52.5200,13.4050 --to 52.5100,13.4500 \
  --algorithm astar --switch-seconds 5 --predecessors
```

Repeat `--to LAT,LON` with `--algorithm dijkstra` for one-to-many routing.
Coordinates are latitude,longitude. `--match-radius` defaults to 100 metres;
`--match-radius-doublings 0` makes that radius strict. The default allows up to
four radius doublings when no permitted endpoint attachment is found.

`--profile foot` and `--profile bike` remain the strict native-comparison
profiles. Native OSR's ordinary bicycle profile has no riding/pushing state
transition, so correctness of `bike-with-dismount` is tested separately from
strict OSR cost parity. The combined file also supports the existing strict
profile benchmark without opening separate country files.

## Rust API

Open the bundle once and give each concurrent request its own workspace:

```rust,no_run
use aster::{Algorithm, Coordinate, GraphBundle, MatchOptions, SearchOptions};
use aster::bicycle::{BicycleOptions, BicycleRouter, BicycleWorkspace};

fn route() -> anyhow::Result<()> {
    let bundle = GraphBundle::open("germany.aster")?;
    let foot = bundle.graph("foot")?;
    let bike = bundle.graph("bike")?;
    let router = BicycleRouter::new(&foot, &bike)?;
    let mut workspace = BicycleWorkspace::new();
    let result = router.route_coordinates(
        &mut workspace,
        Coordinate { lat: 52.5200, lon: 13.4050 },
        Coordinate { lat: 52.5100, lon: 13.4500 },
        MatchOptions::default(),
        BicycleOptions {
            search: SearchOptions {
                algorithm: Algorithm::AStar,
                keep_predecessors: true,
                ..SearchOptions::default()
            },
            switch_seconds: 5,
        },
    )?;
    if let Some(route) = result {
        println!("cost={} duration={} seconds", route.cost, route.duration);
        println!("origin leg: {:?}", route.origin_connector);
        for step in route.steps { println!("{step:?}"); }
        println!("destination leg: {:?}", route.destination_connector);
    }
    Ok(())
}
```

The two graph views share the bundle's memory mapping. The workspace allocates
labels lazily for touched foot and bike partitions, with one shared search
queue. Its default retained-label budget is 64 MiB divided between profiles;
`BicycleWorkspace::with_cache_limit` changes that budget. An active large query
can exceed the retained cache limit, as with ordinary Aster routing.

`search_point_to_point` and `search_one_to_many` accept `BicycleSeed` and
`BicycleTarget` for callers that already have verified attachments. Each seed
specifies a `BicycleMode` and an ordinary Aster `Seed`. `Direction::Backward`
uses original directed edge costs; callers supply destination-side roots and
origin-side goals. Returned steps and endpoint legs are always in travel
order. A* supports one requested destination; one-to-many uses Dijkstra.

## Costs and route instructions

Costs and durations accumulate with checked `u64` arithmetic. There is no
default route-cost cap. Unrepresentable overflow cannot wrap into a cheap
route. An explicit `max_cost` includes both endpoint legs and every mode
switch. `max_duration` filters the minimum `(cost, duration)` result; this is
not a resource-constrained, multiple-label search for a different faster route.

Each dismount and remount costs five generalized units and five seconds by
default. `switch_seconds` sets both values; zero is supported. Pushing uses
the imported foot profile's speed, costs and durations, while riding uses the
imported bicycle profile. Changes to profile speeds require a new import.

With predecessors enabled, `steps` contains:

- `travel`: a `bike` or `push` mode and an arc ID in that profile's graph view.
- `dismount`: the native OSR node where riding changes to pushing.
- `remount`: the native OSR node where pushing changes to riding.

`origin_connector` and `destination_connector` explicitly retain mode, cost,
duration, distance in millimetres, and the matched native way ID. A journey's
first or last street can lie entirely within one partial connector and
therefore have no full arc in `steps`. Render those endpoint legs as well as
the full-arc steps. Zero-distance connectors do not require movement
instructions. Fixed-seed callers have no way association, so the connector's
`way` is `None`. All reported node/way IDs are native snapshot IDs, not OSM IDs.

## Access policy and conservative cases

During extraction, `aster-osr-export --write-cycling-policy` reads the original
PBF. The native bundle retains the policy sidecar and its hash. Profile
metadata must identify cycling-policy version 1, the same source-PBF SHA-256,
the same native revision, and canonical bicycle states. A missing or mixed
snapshot is rejected by `BicycleRouter::new`.

An explicit `bicycle=dismount` permits a pushing section and forbids riding.
An explicit `bicycle:pushing=no` forbids pushing. The router requires genuine
foot access; native foot edges that merely permit a bike-only street with a
penalty do not establish pushing permission. Node permissions apply as well
as way permissions, so a blocked gate cannot be bypassed by switching modes.
Ambiguous bicycle prohibitions and narrow barriers without an explicit
passability tag are conservatively excluded.

If native OSR contracted a degree-two node carrying a dismount or pushing
restriction, the retained raw policy conservatively applies that restriction
to its containing way. This may lengthen the walking section; the instruction
is not silently lost. Native nodes with more than one distinct foot-level
class do not gain implicit riding/pushing transfers. Unspecified level and
explicit floor zero form one class, but only one canonical raw foot state is
used for transfers, preventing a bicycle switch from joining otherwise
distinct raw-level expansions.

Coordinate matching groups walking/riding alternatives by physical native
way and tries nearby ways in distance order. It freezes each destination at
its first reachable way and origin stage, preserving closest-reachable
attachment preference rather than choosing a cheaper distant street. Policy
filtering happens before radius retries and candidate limits. The mixed
profile has no fixed short-distance shortcut that could cross a barrier.

This is static owned-bicycle routing. Time-dependent access, rental pickup and
dropoff rules, bicycle dimensions, carrying a bicycle over obstacles, and
general multilevel indoor mode transfers are outside this profile's current
scope. The native fixture covers repeated riding/pushing transitions,
one-way cycling, prohibited pushing, node barriers, and contracted dismount
instructions; Rust tests cover backward search, one-to-many, A*, endpoint
policy, level ambiguity, matching priority and 64-bit totals.

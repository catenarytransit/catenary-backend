// OSR profile semantics are provided by the pinned MIT-licensed MOTIS library.
// See licenses/OSR-MIT.txt and README.md for provenance and supported scope.
#include "records.h"

#include <algorithm>
#include <cmath>
#include <iomanip>
#include <iostream>
#include <optional>
#include <string_view>

#include "osr/routing/profiles/bike.h"
#include "osr/routing/profiles/foot.h"
#include "osr/ways.h"

namespace {
using walking = osr::foot<false>;
using cycling = osr::bike<osr::bike_costing::kFast, 0U>;
constexpr auto invalid = std::numeric_limits<std::uint32_t>::max();

struct options {
  std::filesystem::path osr_dir, output;
  std::string profile;
  std::optional<float> speed;
};

options parse(int argc, char** argv) {
  auto o = options{};
  for (int i = 1; i < argc; ++i) {
    auto const key = std::string_view(argv[i]);
    if (key == "--help") {
      std::cout << "aster-osr-export --osr-dir DIR --output DIR "
                   "--profile foot|bike [--speed METRES_PER_SECOND]\n";
      std::exit(0);
    }
    if (i + 1 == argc) { throw std::runtime_error("missing value for " + std::string(key)); }
    auto const value = std::string(argv[++i]);
    if (key == "--osr-dir") { o.osr_dir = value; }
    else if (key == "--output") { o.output = value; }
    else if (key == "--profile") { o.profile = value; }
    else if (key == "--speed") {
      std::size_t end = 0;
      o.speed = std::stof(value, &end);
      if (end != value.size()) { throw std::runtime_error("invalid speed"); }
    } else { throw std::runtime_error("unknown option: " + std::string(key)); }
  }
  if (o.osr_dir.empty() || o.output.empty() ||
      (o.profile != "foot" && o.profile != "bike")) {
    throw std::runtime_error("required: --osr-dir DIR --output DIR --profile foot|bike");
  }
  if (o.speed && (!std::isfinite(*o.speed) ||
                 *o.speed < (o.profile == "foot" ? 0.3F : 0.7F) ||
                 *o.speed > (o.profile == "foot" ? 10.F : 20.F))) {
    throw std::runtime_error("speed outside osr-ffi's supported profile range");
  }
  return o;
}

template <typename P> std::uint32_t state_code(typename P::node const n) {
  if constexpr (std::is_same_v<P, walking>) { return to_idx(n.lvl_); }
  else { return n.dir_ == osr::direction::kForward ? 0U : 1U; }
}

// A compact per-OSR-node chain avoids a graph-sized hash table during export.
// Raw foot level codes remain distinct; see the documented OSR alias caveat.
template <typename P> class states {
 public:
  states(osr::ways const& w, aster::record_writer<aster::node_record>& writer)
      : ways_(w), writer_(writer), first_(w.n_nodes(), invalid) {}
  std::uint32_t get(typename P::node const n) {
    auto const osm = to_idx(n.n_);
    if (osm >= first_.size()) { throw std::runtime_error("profile emitted invalid node"); }
    auto const code = state_code<P>(n);
    for (auto i = first_[osm]; i != invalid; i = next_[i]) {
      if (state_code<P>(nodes_[i]) == code) { return i; }
    }
    auto const id = aster::checked_u32(nodes_.size(), "state count");
    auto const pos = ways_.get_node_pos(n.n_).as_latlng();
    writer_.write({pos.lat_, pos.lng_, osm, code, 0, 0});
    nodes_.push_back(n);
    next_.push_back(first_[osm]);
    first_[osm] = id;
    return id;
  }
  typename P::node at(std::size_t i) const { return nodes_.at(i); }
  std::size_t size() const { return nodes_.size(); }
 private:
  osr::ways const& ways_;
  aster::record_writer<aster::node_record>& writer_;
  std::vector<std::uint32_t> first_, next_;
  std::vector<typename P::node> nodes_;
};

template <typename P> void run(options const& opt) {
  // The third argument is supplied by osr-ffi's metadata-mmap patch.
  auto const w = osr::ways(opt.osr_dir, cista::mmap::protection::READ, true);
  auto const& r = *w.r_;
  auto params = typename P::parameters{};
  if (opt.speed) { params.speed_meters_per_second_ = *opt.speed; }
  auto const speed = params.speed_meters_per_second_;
  aster::prepare_output(opt.output);
  auto nodes = aster::record_writer<aster::node_record>(opt.output / "nodes.bin");
  auto arcs = aster::record_writer<aster::arc_record>(opt.output / "arcs.bin");
  auto segments = aster::record_writer<aster::segment_record>(opt.output / "segments.bin");
  auto points = aster::record_writer<aster::point_record>(opt.output / "points.bin");
  auto endpoints = aster::record_writer<aster::endpoint_record>(opt.output / "endpoints.bin");
  auto state = states<P>(w, nodes);
  auto segment_base = std::vector<std::uint32_t>(w.n_ways(), invalid);

  auto const allowed = [&](osr::way_idx_t const way, osr::direction const dir) {
    return P::way_cost(params, r, w.timezones_, way, r.way_properties_[way],
                       dir, 0U, std::nullopt, osr::duration_t{0},
                       osr::direction::kForward).cost_ != osr::kInfeasible;
  };

  for (std::uint32_t wi = 0; wi != w.n_ways(); ++wi) {
    auto const way = osr::way_idx_t{wi};
    auto const route_nodes = r.way_nodes_[way];
    if (route_nodes.empty()) { continue; }
    auto const forward = allowed(way, osr::direction::kForward);
    auto const backward = allowed(way, osr::direction::kBackward);
    if (!forward && !backward) { continue; }
    auto const property = r.way_properties_[way];
    // Coordinates have an unspecified level, exactly like OSR's kNoLevel
    // requests. In particular, kNoLevel does not mean floor zero: native
    // resolve_start_node accepts elevated footways and initializes the state
    // from the matched way's level. Keep their matching geometry/endpoints as
    // well as their routing states.
    auto const geometry = w.way_polylines_[way];
    auto const osm_nodes = w.way_osm_nodes_[way];
    if (geometry.size() != osm_nodes.size()) {
      throw std::runtime_error("OSR geometry/node shape mismatch");
    }
    if (geometry.size() < 2) { continue; }
    auto geometry_idx = std::vector<std::size_t>{};
    geometry_idx.reserve(route_nodes.size());
    for (std::size_t i = 0; i != osm_nodes.size() && geometry_idx.size() != route_nodes.size(); ++i) {
      if (osm_nodes[i] == w.node_to_osm_[route_nodes[geometry_idx.size()]]) {
        geometry_idx.push_back(i);
      }
    }
    if (geometry_idx.size() != route_nodes.size()) {
      throw std::runtime_error("routing nodes not found in OSR way geometry");
    }
    // The native graph removes degree-one way endpoints from its routing
    // nodes. Preserve those polyline tails for coordinate matching: they have
    // one real routing connector and one explicitly absent side. Interior arc
    // IDs remain consecutive after the optional leading tail.
    struct piece {
      std::size_t begin, end;
      std::uint32_t from, to;
    };
    auto pieces = std::vector<piece>{};
    pieces.reserve(route_nodes.size() + 1);
    if (geometry_idx.front() != 0) {
      pieces.push_back({0, geometry_idx.front(), invalid, to_idx(route_nodes.front())});
    }
    if (route_nodes.size() >= 2) {
      segment_base[wi] = aster::checked_u32(segments.count() + pieces.size(), "segment count");
      for (std::size_t i = 0; i + 1 < route_nodes.size(); ++i) {
        pieces.push_back({geometry_idx[i], geometry_idx[i + 1], to_idx(route_nodes[i]), to_idx(route_nodes[i + 1])});
      }
    }
    if (geometry_idx.back() + 1 < geometry.size()) {
      pieces.push_back({geometry_idx.back(), geometry.size() - 1, to_idx(route_nodes.back()), invalid});
    }
    double cost_speed = speed;
    std::uint32_t fixed_cost = 0;
    if constexpr (std::is_same_v<P, walking>) {
      // Exact coefficients from pinned foot::way_cost; speed is first rounded
      // to OSR's float parameter before these double-valued adjustments.
      cost_speed = speed + (property.is_big_street_ ? -0.2 : 0.0) +
                   (property.motor_vehicle_no_ ? 0.1 : 0.0);
      fixed_cost = (!property.is_foot_accessible() ? 90U : 0U) +
                   (property.is_sidewalk_separate() ? 45U : 0U);
    }
    for (auto const& piece : pieces) {
      auto const segment_id = aster::checked_u32(segments.count(), "segment count");
      auto const first_point = aster::checked_u32(points.count(), "point count");
      for (auto pi = piece.begin; pi <= piece.end; ++pi) {
        auto const pos = geometry[pi].as_latlng();
        points.write({pos.lat_, pos.lng_});
      }
      aster::checked_u32(points.count(), "point count");
      segments.write({first_point,
                      aster::checked_u32(piece.end - piece.begin + 1, "segment point count"),
                      wi, piece.from, piece.to,
                      (forward ? 1U : 0U) | (backward ? 2U : 0U) | 4U,
                      cost_speed, static_cast<double>(speed), fixed_cost,
                      to_idx(r.way_component_[way])});

      for (std::uint32_t side = 0; side != 2; ++side) {
        auto const native_node = side == 0 ? piece.from : piece.to;
        if (native_node == invalid) { continue; }
        auto const n = osr::node_idx_t{native_node};
        if (P::node_cost(params, r.node_properties_[n]).cost_ == osr::kInfeasible) { continue; }
        // Seed every native level and emit endpoint roles according to the
        // native profile, including ways above/below floor zero.
        P::resolve_all(r, n, osr::kNoLevel, [&](auto const nd) { state.get(nd); });
        auto const source_direction = side == 0 ? osr::direction::kBackward : osr::direction::kForward;
        auto const destination_direction = osr::opposite(source_direction);
        if (allowed(way, source_direction)) {
          P::resolve_start_node(r, way, n, osr::kNoLevel, osr::direction::kForward,
                               [&](auto const nd) {
            endpoints.write({segment_id, state.get(nd), 1U, side});
          });
        }
        if (allowed(way, destination_direction)) {
          P::resolve_all(r, n, osr::kNoLevel, [&](auto const nd) {
            if (P::is_dest_reachable(params, r, w.timezones_, nd, way,
                                     destination_direction, osr::direction::kForward,
                                     std::nullopt, osr::duration_t{0})) {
              endpoints.write({segment_id, state.get(nd), 2U, side});
            }
          });
        }
      }
    }
    if (wi % 1000000U == 0) { std::cerr << "exported way " << wi << '/' << w.n_ways() << '\n'; }
  }

  // State insertion during expansion closes elevator/level transitions which
  // are not necessarily present among the original endpoint seeds.
  for (std::size_t source = 0; source != state.size(); ++source) {
    auto const nd = state.at(source);  // copied: insertion may grow the vector
    P::template adjacent<osr::direction::kForward, false>(
        params, r, w.timezones_, nd, osr::duration_t{0}, std::nullopt,
        nullptr, nullptr, nullptr,
        [&](auto const target, osr::cost_t const cost, osr::duration_t const duration,
            osr::distance_t const distance, osr::way_idx_t const way,
            std::uint16_t const from, std::uint16_t const to, auto const&, bool) {
          if (cost == osr::kInfeasible) { return; }
          auto const base = segment_base.at(to_idx(way));
          if (base == invalid || std::abs(static_cast<int>(from) - static_cast<int>(to)) != 1) {
            throw std::runtime_error("unsupported native adjacency segment");
          }
          auto const segment_id = aster::checked_u32(static_cast<std::uint64_t>(base) + std::min(from, to), "segment id");
          if (segment_id >= segments.count()) { throw std::runtime_error("invalid adjacency geometry reference"); }
          arcs.write({aster::checked_u32(source, "source"), state.get(target), cost,
                      static_cast<std::uint32_t>(duration.count()),
                      aster::checked_u32(static_cast<std::uint64_t>(distance) * 1000U, "arc millimetres"),
                      segment_id, from > to ? 1U : 0U, 0});
        });
    if (source % 1000000U == 0) { std::cerr << "expanded state " << source << '/' << state.size() << '\n'; }
  }
  nodes.close(); arcs.close(); segments.close(); points.close(); endpoints.close();
  auto metadata = std::ofstream(opt.output / "metadata.json");
  metadata.exceptions(std::ios::failbit | std::ios::badbit);
  metadata << std::setprecision(17)
      << "{\n  \"format_version\": 1,\n  \"profile\": \"" << opt.profile
      << "\",\n  \"speed_mps\": " << static_cast<double>(speed)
      << ",\n  \"osr_revision\": \"" << ASTER_OSR_REVISION
      << "\",\n  \"node_count\": " << nodes.count()
      << ",\n  \"arc_count\": " << arcs.count()
      << ",\n  \"segment_count\": " << segments.count()
      << ",\n  \"point_count\": " << points.count()
      << ",\n  \"endpoint_count\": " << endpoints.count()
      << ",\n  \"native_way_components\": true"
      << ",\n  \"costing\": \"" << (opt.profile == "foot" ? "osr-foot" : "osr-bike-fast")
      << "\",\n  \"elevation\": false,\n  \"foot_level_states\": \"raw codes; unspecified and zero remain distinct\","
         "\n  \"matching_scope\": \"unspecified-level coordinates (native kNoLevel)\"\n}\n";
  metadata.close();
  std::cerr << "exported " << nodes.count() << " states, " << arcs.count()
            << " directed arcs, " << segments.count() << " segments\n";
}
}  // namespace

int main(int argc, char** argv) {
  try {
    auto const opt = parse(argc, argv);
    if (opt.profile == "foot") { run<walking>(opt); }
    else { run<cycling>(opt); }
    return 0;
  } catch (std::exception const& e) {
    std::cerr << "aster-osr-export: " << e.what() << '\n';
    return 1;
  }
}

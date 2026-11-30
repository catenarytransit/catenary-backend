// This adapter calls KIT's actual accelerated InertialFlowCutter. It records
// recursive component and separator leaves instead of deriving fake cuts from
// geometry or slicing a CH elimination order. See licenses/IFC-BSD-3.txt.
#include "records.h"

#include <algorithm>
#include <chrono>
#include <climits>
#include <cmath>
#include <iostream>
#include <numeric>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "geo_pos.h"
#include "id_multi_func.h"
#include "multi_arc.h"
#include "sort_arc.h"
#include "back_arc.h"
#include "flow_cutter_accelerated.h"
#include "separator.h"
#include "sequential-ifc.h"
#include <tbb/global_control.h>

namespace {
using u32 = std::uint32_t;
constexpr auto unset = std::numeric_limits<u32>::max();
struct options {
  std::filesystem::path input, output;
  std::vector<std::pair<std::string, std::filesystem::path>> profiles;
  u32 leaf_size = 4096, threads = 1;
};

u32 positive(std::string const& text) {
  std::size_t end = 0;
  auto const n = std::stoull(text, &end);
  if (end != text.size() || n == 0 || n >= static_cast<std::uint64_t>(INT_MAX)) {
    throw std::runtime_error("expected positive integer smaller than INT_MAX");
  }
  return static_cast<u32>(n);
}

options parse(int argc, char** argv) {
  auto o = options{};
  for (int i = 1; i < argc; ++i) {
    auto const key = std::string_view(argv[i]);
    if (key == "--help") {
      std::cout << "aster-ifc-order --input EXPORT_DIR --output ORDER_DIR "
                   "[--leaf-size 4096] [--threads 1]\n"
                   "aster-ifc-order --profile-input foot=EXPORT_DIR "
                   "--profile-input bike=EXPORT_DIR --output ORDER_ROOT\n";
      std::exit(0);
    }
    if (i + 1 == argc) { throw std::runtime_error("missing option value"); }
    auto const value = std::string(argv[++i]);
    if (key == "--input") { o.input = value; }
    else if (key == "--profile-input") {
      auto const equals = value.find('=');
      if (equals == std::string::npos || equals == 0 || equals + 1 == value.size()) {
        throw std::runtime_error("--profile-input requires name=EXPORT_DIR");
      }
      auto name = value.substr(0, equals);
      if (name == "physical" || name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_-", 0) != std::string::npos) {
        throw std::runtime_error("invalid profile name");
      }
      for (auto const& [existing, unused] : o.profiles) {
        (void)unused;
        if (existing == name) { throw std::runtime_error("duplicate profile name"); }
      }
      o.profiles.emplace_back(std::move(name), value.substr(equals + 1));
    }
    else if (key == "--output") { o.output = value; }
    else if (key == "--leaf-size") { o.leaf_size = positive(value); }
    else if (key == "--threads") { o.threads = positive(value); }
    else { throw std::runtime_error("unknown option: " + std::string(key)); }
  }
  if ((o.input.empty() && o.profiles.empty()) || o.output.empty() ||
      (!o.input.empty() && !o.profiles.empty())) {
    throw std::runtime_error("required: either --input EXPORT_DIR or --profile-input name=EXPORT_DIR, plus --output ORDER_DIR");
  }
  return o;
}

struct graph {
  std::vector<u32> original;
  // Symmetric, no loops or duplicate arcs, sorted by (source, target).
  std::vector<std::pair<u32, u32>> arcs;
};

struct groups {
  std::vector<u32> group;
  u32 count = 0;
};

// Compute components after removing the separator. The separator is one last
// group; when it is too large it is itself recursively partitioned.
groups components(graph const& g, std::vector<bool> const* separator = nullptr) {
  auto result = groups{std::vector<u32>(g.original.size(), unset), 0};
  auto first = std::vector<u32>(g.original.size() + 1, 0);
  for (auto const [u, v] : g.arcs) { (void)v; ++first[u + 1]; }
  std::partial_sum(first.begin(), first.end(), first.begin());
  auto queue = std::vector<u32>{};
  for (u32 n = 0; n != g.original.size(); ++n) {
    if (result.group[n] != unset || (separator && (*separator)[n])) { continue; }
    queue.clear();
    queue.push_back(n);
    result.group[n] = result.count;
    for (std::size_t i = 0; i != queue.size(); ++i) {
      auto const u = queue[i];
      for (auto a = first[u]; a != first[u + 1]; ++a) {
        auto const v = g.arcs[a].second;
        if (result.group[v] == unset && (!separator || !(*separator)[v])) {
          result.group[v] = result.count;
          queue.push_back(v);
        }
      }
    }
    ++result.count;
  }
  if (separator) {
    bool nonempty = false;
    for (u32 n = 0; n != g.original.size(); ++n) {
      if ((*separator)[n]) { result.group[n] = result.count; nonempty = true; }
    }
    result.count += nonempty ? 1 : 0;
  }
  return result;
}

std::vector<graph> split(graph const& g, groups const& part) {
  auto result = std::vector<graph>(part.count);
  auto local = std::vector<u32>(g.original.size());
  auto sizes = std::vector<std::size_t>(part.count, 0);
  for (auto const group : part.group) { ++sizes[group]; }
  for (u32 i = 0; i != part.count; ++i) { result[i].original.reserve(sizes[i]); }
  for (u32 n = 0; n != g.original.size(); ++n) {
    auto& child = result[part.group[n]];
    local[n] = static_cast<u32>(child.original.size());
    child.original.push_back(g.original[n]);
  }
  std::fill(sizes.begin(), sizes.end(), 0);
  for (auto const [u, v] : g.arcs) {
    if (part.group[u] == part.group[v]) { ++sizes[part.group[u]]; }
  }
  for (u32 i = 0; i != part.count; ++i) { result[i].arcs.reserve(sizes[i]); }
  for (auto const [u, v] : g.arcs) {
    if (part.group[u] == part.group[v]) {
      result[part.group[u]].arcs.emplace_back(local[u], local[v]);
    }
  }
  return result;
}

class partitioner {
 public:
  partitioner(ArrayIDFunc<GeoPos> const& coords, options const& opt)
      : coords_(coords), opt_(opt) {
    config_.random_seed = 5489;
    config_.geo_pos_ordering_cutter_count = 8;
    config_.thread_count = static_cast<int>(opt.threads);
    config_.report_cuts = flow_cutter::Config::ReportCuts::no;
    order_.reserve(coords.preimage_count());
  }

  void partition(graph g, unsigned depth = 0) {
    if (g.original.empty()) { return; }
    if (depth > 256) {
      throw std::runtime_error("pathologically unbalanced IFC recursion exceeded 256 levels");
    }
    max_depth_ = std::max(max_depth_, depth);
    if (g.original.size() <= opt_.leaf_size) {
      order_.insert(order_.end(), g.original.begin(), g.original.end());
      boundaries_.push_back(aster::checked_u32(order_.size(), "permutation length"));
      return;
    }
    auto part = components(g);
    if (part.count == 1) {
      // All labels are zero for this connected graph. Do not keep a second
      // graph-sized label array alive during the most expensive IFC call.
      part = groups{};
      if (g.original.size() + g.arcs.size() > static_cast<std::size_t>((INT_MAX - 1) / 2)) {
        // IFC's vertex-splitting construction uses signed-int indexes too.
        throw std::runtime_error("graph exceeds InertialFlowCutter's expanded int-index capacity");
      }
      auto const n = static_cast<int>(g.original.size());
      auto const m = static_cast<int>(g.arcs.size());
      // IFC accepts function views: avoid duplicating the whole topology as
      // separate tail/head/weight arrays and another original-ID array.
      auto const tail = id_id_func(m, n, [&](int a) { return static_cast<int>(g.arcs[a].first); });
      auto const head = id_id_func(m, n, [&](int a) { return static_cast<int>(g.arcs[a].second); });
      auto const weights = ConstIntIDFunc<1>(m);
      auto const original = id_id_func(n, coords_.preimage_count(),
          [&](int i) { return static_cast<int>(g.original[i]); });
      if (cut_count_ % 100 == 0) {
        std::cerr << "starting IFC cut " << cut_count_ + 1 << ": " << n
                  << " states, " << m << " projection arcs\n";
      }
      auto const cutter = flow_cutter::ComputeSeparator<
          aster::sequential_ifc_factory, ArrayIDFunc<GeoPos>>(coords_, config_);
      auto const cut = cutter(tail, head, original, weights);
      ++cut_count_;
      if (cut.empty() || cut.size() == g.original.size()) {
        throw std::runtime_error("IFC returned a separator without recursive progress");
      }
      auto separator = std::vector<bool>(g.original.size(), false);
      for (auto const n : cut) {
        if (n < 0 || static_cast<std::size_t>(n) >= separator.size() || separator[n]) {
          throw std::runtime_error("IFC returned an invalid separator");
        }
        separator[n] = true;
      }
      part = components(g, &separator);
      if (part.count < 2) { throw std::runtime_error("IFC split made no progress"); }
      if (cut_count_ % 100 == 1) {
        std::cerr << "IFC cut " << cut_count_ << ": " << n << " states, "
                  << cut.size() << " separator states\n";
      }
    }
    auto children = split(g, part);
    // Release the parent graph before descending; memory scales with the
    // active level rather than retaining every ancestor's complete arc set.
    g = graph{};
    part = groups{};
    for (auto& child : children) { partition(std::move(child), depth + 1); }
  }

  void write(std::filesystem::path const& output) const {
    auto order = aster::record_writer<u32>(output / "order.u32");
    auto partitions = aster::record_writer<u32>(output / "partitions.u32");
    for (auto const n : order_) { order.write(n); }
    for (auto const n : boundaries_) { partitions.write(n); }
    order.close(); partitions.close();
    auto metadata = std::ofstream(output / "metadata.json");
    metadata.exceptions(std::ios::failbit | std::ios::badbit);
    metadata << "{\n  \"format_version\": 1,\n  \"ifc_revision\": \"" << ASTER_IFC_REVISION
        << "\",\n  \"algorithm\": \"accelerated-inertial-flow-cutter-recursive-separators\","
           "\n  \"order_direction\": \"new_to_old\",\n  \"partition_kind\": \"recursive component and separator leaves\","
        << "\n  \"node_count\": " << order_.size()
        << ",\n  \"partition_count\": " << boundaries_.size() - 1
        << ",\n  \"leaf_size\": " << opt_.leaf_size
        << ",\n  \"seed\": 5489,\n  \"geo_pos_ordering_cutter_count\": 8,"
           "\n  \"cutter_execution\": \"sequential\",\n  \"max_active_flow_cutters\": 1,"
           "\n  \"separator_selection\": \"node_min_expansion\",\n  \"min_side_fraction\": 0.2,"
           "\n  \"threads\": " << opt_.threads
        << ",\n  \"ifc_cut_count\": " << cut_count_
        << ",\n  \"max_depth\": " << max_depth_ << "\n}\n";
    metadata.close();
    std::cerr << "partitioned " << order_.size() << " states into "
              << boundaries_.size() - 1 << " leaves with " << cut_count_ << " IFC cuts\n";
  }
  std::size_t size() const { return order_.size(); }
  std::vector<u32> const& order() const { return order_; }
  std::vector<u32> const& boundaries() const { return boundaries_; }
  void write_profile(std::filesystem::path const& output, std::string const& profile,
                     std::vector<u32> const& state_to_physical) const {
    aster::prepare_output(output);
    auto first = std::vector<u32>(order_.size() + 1, 0);
    for (auto const physical : state_to_physical) { ++first[physical + 1]; }
    std::partial_sum(first.begin(), first.end(), first.begin());
    auto cursor = first;
    auto states = std::vector<u32>(state_to_physical.size());
    for (u32 state = 0; state != state_to_physical.size(); ++state) {
      states[cursor[state_to_physical[state]]++] = state;
    }
    cursor = {}; cursor.shrink_to_fit();
    auto order = aster::record_writer<u32>(output / "order.u32");
    auto partitions = aster::record_writer<u32>(output / "partitions.u32");
    u32 written = 0, partition_count = 0, max_states = 0;
    partitions.write(0);
    for (std::size_t p = 1; p != boundaries_.size(); ++p) {
      auto const before = written;
      for (auto position = boundaries_[p - 1]; position != boundaries_[p]; ++position) {
        auto const physical = order_[position];
        for (auto at = first[physical]; at != first[physical + 1]; ++at) {
          order.write(states[at]); ++written;
        }
      }
      if (written != before) {
        partitions.write(written); ++partition_count;
        max_states = std::max(max_states, written - before);
      }
    }
    order.close(); partitions.close();
    if (written != state_to_physical.size()) { throw std::runtime_error("physical projection lost profile states"); }
    auto metadata = std::ofstream(output / "metadata.json");
    metadata.exceptions(std::ios::failbit | std::ios::badbit);
    metadata << "{\n  \"format_version\": 1,\n  \"ifc_revision\": \"" << ASTER_IFC_REVISION
        << "\",\n  \"algorithm\": \"accelerated-inertial-flow-cutter-recursive-separators\","
           "\n  \"order_direction\": \"new_to_old\",\n  \"partition_kind\": \"recursive component and separator leaves\","
           "\n  \"projection\": \"shared-physical-native-node-union\","
        << "\n  \"profile\": \"" << profile << "\",\n  \"node_count\": " << written
        << ",\n  \"physical_node_count\": " << order_.size()
        << ",\n  \"physical_partition_count\": " << boundaries_.size() - 1
        << ",\n  \"partition_count\": " << partition_count
        << ",\n  \"max_profile_partition_states\": " << max_states
        << ",\n  \"leaf_size\": " << opt_.leaf_size
        << ",\n  \"leaf_size_measure\": \"physical nodes\","
           "\n  \"seed\": 5489,\n  \"geo_pos_ordering_cutter_count\": 8,"
           "\n  \"cutter_execution\": \"sequential\",\n  \"max_active_flow_cutters\": 1,"
           "\n  \"separator_selection\": \"node_min_expansion\",\n  \"min_side_fraction\": 0.2,"
           "\n  \"threads\": " << opt_.threads
        << ",\n  \"ifc_cut_count\": " << cut_count_
        << ",\n  \"max_depth\": " << max_depth_ << "\n}\n";
    metadata.close();
    std::cerr << "projected shared IFC order to " << profile << ": " << written
              << " states, " << partition_count << " partitions\n";
  }
 private:
  ArrayIDFunc<GeoPos> const& coords_;
  options const& opt_;
  flow_cutter::Config config_;
  std::vector<u32> order_, boundaries_{0};
  std::uint64_t cut_count_ = 0;
  unsigned max_depth_ = 0;
};

void run_single(options const& opt) {
  auto const node_bytes = std::filesystem::file_size(opt.input / "nodes.bin");
  if (node_bytes % sizeof(aster::node_record) != 0 ||
      node_bytes / sizeof(aster::node_record) >= static_cast<std::uint64_t>(INT_MAX)) {
    throw std::runtime_error("invalid node file size for IFC");
  }
  auto const n = static_cast<int>(node_bytes / sizeof(aster::node_record));
  auto coords = ArrayIDFunc<GeoPos>(n);
  int at = 0;
  aster::read_records<aster::node_record>(opt.input / "nodes.bin", [&](auto const& node) {
    if (!std::isfinite(node.lat) || !std::isfinite(node.lon) ||
        std::abs(node.lat) > 90 || std::abs(node.lon) > 180) {
      throw std::runtime_error("invalid node coordinates");
    }
    coords[at++] = {node.lat, node.lon};
  });
  auto edges = std::vector<std::uint64_t>{};
  aster::read_records<aster::arc_record>(opt.input / "arcs.bin", [&](auto const& arc) {
    if (arc.source >= static_cast<u32>(n) || arc.target >= static_cast<u32>(n)) {
      throw std::runtime_error("invalid input arc endpoint");
    }
    if (arc.source != arc.target) {
      auto const [lo, hi] = std::minmax(arc.source, arc.target);
      edges.push_back((static_cast<std::uint64_t>(lo) << 32U) | hi);
    }
  });
  std::sort(edges.begin(), edges.end());
  edges.erase(std::unique(edges.begin(), edges.end()), edges.end());
  if (edges.size() >= static_cast<std::size_t>(INT_MAX / 2)) {
    throw std::runtime_error("symmetrized graph exceeds IFC's int-index capacity");
  }
  auto g = graph{};
  g.original.resize(n);
  std::iota(g.original.begin(), g.original.end(), 0U);
  g.arcs.reserve(edges.size() * 2);
  for (auto const edge : edges) {
    auto const a = static_cast<u32>(edge >> 32U);
    auto const b = static_cast<u32>(edge);
    g.arcs.emplace_back(a, b); g.arcs.emplace_back(b, a);
  }
  edges = {};
  edges.shrink_to_fit();
  std::sort(g.arcs.begin(), g.arcs.end());
  aster::prepare_output(opt.output);
  auto const threads = tbb::global_control(tbb::global_control::max_allowed_parallelism, opt.threads);
  auto p = partitioner(coords, opt);
  p.partition(std::move(g));
  if (p.size() != static_cast<std::size_t>(n)) { throw std::runtime_error("partitioner lost states"); }
  p.write(opt.output);
}

// Partition physical OSM routing nodes once. Profile states (levels and
// directions) are projected back into their original graphs afterward: no
// directed routing arc, permission, cost or state is changed by this projection.
void run_profiles(options const& opt) {
  struct coordinate { double lat, lon; };
  auto native_to_physical = std::unordered_map<u32, u32>{};
  auto coordinates = std::vector<coordinate>{};
  auto profile_nodes = std::vector<std::vector<u32>>(opt.profiles.size());
  std::uint64_t state_count = 0;
  for (std::size_t index = 0; index != opt.profiles.size(); ++index) {
    auto const& [name, input] = opt.profiles[index];
    auto const bytes = std::filesystem::file_size(input / "nodes.bin");
    if (bytes % sizeof(aster::node_record) != 0 ||
        bytes / sizeof(aster::node_record) >= static_cast<std::uint64_t>(INT_MAX)) {
      throw std::runtime_error("invalid node file size for IFC profile " + name);
    }
    auto const count = static_cast<std::size_t>(bytes / sizeof(aster::node_record));
    profile_nodes[index].reserve(count);
    if (index == 0) { native_to_physical.reserve(count); coordinates.reserve(count); }
    aster::read_records<aster::node_record>(input / "nodes.bin", [&](auto const& node) {
      if (!std::isfinite(node.lat) || !std::isfinite(node.lon) ||
          std::abs(node.lat) > 90 || std::abs(node.lon) > 180 || node.osr_node == unset) {
        throw std::runtime_error("invalid physical node coordinates or native identity");
      }
      auto const [it, inserted] = native_to_physical.emplace(
          node.osr_node, aster::checked_u32(coordinates.size(), "physical node count"));
      if (inserted) {
        coordinates.push_back({node.lat, node.lon});
      } else {
        auto const& existing = coordinates[it->second];
        if (existing.lat != node.lat || existing.lon != node.lon) {
          throw std::runtime_error("profiles disagree on coordinates of a shared native node");
        }
      }
      profile_nodes[index].push_back(it->second);
    });
    state_count += count;
  }
  native_to_physical = {}; native_to_physical.rehash(0);
  if (coordinates.size() >= static_cast<std::size_t>(INT_MAX)) {
    throw std::runtime_error("physical union exceeds IFC's int-index capacity");
  }
  auto const count = static_cast<int>(coordinates.size());
  auto coords = ArrayIDFunc<GeoPos>(count);
  for (int n = 0; n != count; ++n) { coords[n] = {coordinates[n].lat, coordinates[n].lon}; }
  coordinates = {}; coordinates.shrink_to_fit();
  auto edges = std::vector<std::uint64_t>{};
  std::uint64_t original_arcs = 0;
  for (std::size_t index = 0; index != opt.profiles.size(); ++index) {
    auto const& mapping = profile_nodes[index];
    aster::read_records<aster::arc_record>(opt.profiles[index].second / "arcs.bin", [&](auto const& arc) {
      if (arc.source >= mapping.size() || arc.target >= mapping.size()) {
        throw std::runtime_error("invalid input arc endpoint");
      }
      ++original_arcs;
      auto const source = mapping[arc.source], target = mapping[arc.target];
      if (source != target) {
        auto const [lo, hi] = std::minmax(source, target);
        edges.push_back((static_cast<std::uint64_t>(lo) << 32U) | hi);
      }
    });
    // Each profile repeats the same physical topology. Deduplicate before
    // appending the next profile to bound peak edge storage at country scale.
    std::sort(edges.begin(), edges.end());
    edges.erase(std::unique(edges.begin(), edges.end()), edges.end());
  }
  if (edges.size() >= static_cast<std::size_t>(INT_MAX / 2)) {
    throw std::runtime_error("symmetrized physical union exceeds IFC's int-index capacity");
  }
  auto g = graph{};
  g.original.resize(count);
  std::iota(g.original.begin(), g.original.end(), 0U);
  g.arcs.reserve(edges.size() * 2);
  for (auto const edge : edges) {
    auto const a = static_cast<u32>(edge >> 32U), b = static_cast<u32>(edge);
    g.arcs.emplace_back(a, b); g.arcs.emplace_back(b, a);
  }
  edges = {}; edges.shrink_to_fit();
  std::sort(g.arcs.begin(), g.arcs.end());
  std::cerr << "shared IFC physical projection: " << state_count << " profile states -> "
            << count << " physical nodes; " << original_arcs << " profile arcs -> "
            << g.arcs.size() << " symmetric projection arcs\n";
  aster::prepare_output(opt.output);
  auto const threads = tbb::global_control(tbb::global_control::max_allowed_parallelism, opt.threads);
  auto p = partitioner(coords, opt);
  p.partition(std::move(g));
  if (p.size() != static_cast<std::size_t>(count)) { throw std::runtime_error("partitioner lost physical nodes"); }
  aster::prepare_output(opt.output / "physical");
  p.write(opt.output / "physical");
  for (std::size_t index = 0; index != opt.profiles.size(); ++index) {
    p.write_profile(opt.output / opt.profiles[index].first,
                    opt.profiles[index].first, profile_nodes[index]);
  }
}
}  // namespace

int main(int argc, char** argv) {
  try {
    auto const opt = parse(argc, argv);
    if (opt.profiles.empty()) { run_single(opt); } else { run_profiles(opt); }
    return 0;
  }
  catch (std::exception const& e) {
    std::cerr << "aster-ifc-order: " << e.what() << '\n'; return 1;
  }
}

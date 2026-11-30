#pragma once

#include "records.h"

#include <iostream>
#include <optional>
#include <ranges>
#include <string_view>
#include <unordered_map>

#include "osm/decoder.h"
#include "osm/inflate.h"
#include "osm/raw_reader.h"
#include "osm/read_tags.h"
#include "utl/parser/arg_parser.h"
#include "osr/extract/tags.h"
#include "osr/ways.h"

namespace aster {

inline constexpr auto kCyclingPolicyFile = "aster-cycling-policy.bin";

// One byte per physical native node/way. Hashes bind the index arrays to the
// native ID maps; the orchestration manifest additionally binds the complete
// native bundle, including this file, to the source PBF's SHA-256 digest.
struct cycling_policy_header {
  std::array<char, 8> magic{'A', 'S', 'T', 'R', 'C', 'Y', '0', '1'};
  std::uint64_t nodes{}, ways{}, node_ids{}, way_ids{};
};
static_assert(sizeof(cycling_policy_header) == 40U);

template <typename Range> std::uint64_t policy_identity(Range const& values) {
  auto hash = std::uint64_t{14695981039346656037ULL};
  for (auto const value : values) {
    auto id = static_cast<std::uint64_t>(to_idx(value));
    for (auto i = 0U; i != 8U; ++i, id >>= 8U) {
      hash = (hash ^ (id & 0xFFU)) * 1099511628211ULL;
    }
  }
  return hash;
}

inline std::uint32_t policy_intersection(std::uint32_t a,
                                          std::uint32_t b) {
  return ((a & b) & (kPushAllowed | kRideAllowed | kFootAccessible)) |
         ((a | b) & kDismountRequired);
}

struct cycling_policy {
  bool present{false};
  std::vector<std::uint8_t> nodes, ways;

  std::uint32_t node(std::uint32_t const id) const {
    return present ? static_cast<std::uint32_t>(nodes.at(id)) << 8U : 0U;
  }
  std::uint32_t way(std::uint32_t const id) const {
    return present ? static_cast<std::uint32_t>(ways.at(id)) << 8U : 0U;
  }
};

inline cycling_policy_header policy_header(osr::ways const& w) {
  return {.nodes = w.n_nodes(), .ways = w.n_ways(),
          .node_ids = policy_identity(w.node_to_osm_),
          .way_ids = policy_identity(w.way_osm_idx_)};
}

inline cycling_policy read_cycling_policy(std::filesystem::path const& path,
                                            osr::ways const& w) {
  auto in = std::ifstream(path, std::ios::binary);
  in.exceptions(std::ios::badbit | std::ios::failbit);
  auto header = cycling_policy_header{};
  in.read(reinterpret_cast<char*>(&header), sizeof(header));
  auto const expected = policy_header(w);
  if (header.magic != expected.magic || header.nodes != expected.nodes ||
      header.ways != expected.ways || header.node_ids != expected.node_ids ||
      header.way_ids != expected.way_ids ||
      std::filesystem::file_size(path) != sizeof(header) + header.nodes + header.ways) {
    throw std::runtime_error("cycling policy does not match this native OSR dataset");
  }
  auto policy = cycling_policy{true,
      std::vector<std::uint8_t>(header.nodes),
      std::vector<std::uint8_t>(header.ways)};
  in.read(reinterpret_cast<char*>(policy.nodes.data()), policy.nodes.size());
  in.read(reinterpret_cast<char*>(policy.ways.data()), policy.ways.size());
  for (auto const* flags : {&policy.nodes, &policy.ways}) {
    for (auto const f : *flags) {
      if ((static_cast<std::uint32_t>(f) << 8U) & ~kCyclingPolicyMask) {
        throw std::runtime_error("unknown cycling policy bits");
      }
      if ((f & (kDismountRequired >> 8U)) && (f & (kRideAllowed >> 8U))) {
        throw std::runtime_error("dismount policy also permits riding");
      }
      if ((f & (kPushAllowed >> 8U)) && !(f & (kFootAccessible >> 8U))) {
        throw std::runtime_error("pushing policy lacks walking access");
      }
    }
  }
  return policy;
}

inline std::uint32_t base_cycling_policy(bool const foot, bool const bike) {
  return (foot ? kFootAccessible | kPushAllowed : 0U) |
         (bike ? kRideAllowed : 0U);
}

template <typename Tags>
std::uint32_t apply_cycling_tags(std::uint32_t flags, Tags const& tags,
                                  bool const node) {
  auto const [bicycle, pushing, barrier, access] =
      osm::read_tags(tags, "bicycle", "bicycle:pushing", "barrier", "access");
  auto const explicit_push = bicycle == "dismount" || pushing == "yes" ||
                             pushing == "designated" || pushing == "permissive";
  auto const bicycle_denied = bicycle == "no" || bicycle == "private" ||
                              bicycle == "use_sidepath" ||
                              bicycle == "optional_sidepath";
  auto const dismount = bicycle == "dismount" || access == "dismount";
  if (dismount) { flags = (flags & ~kRideAllowed) | kDismountRequired; }
  if (bicycle_denied) {
    flags &= ~kRideAllowed;
    if (!explicit_push) { flags &= ~kPushAllowed; }
  }
  if (pushing == "no" || pushing == "private" || pushing == "use_sidepath") {
    flags &= ~kPushAllowed;
  }
  // Unspecified narrow barriers do not establish that a bicycle can pass.
  // Ordinary open gates/bollards retain the native access decision. Explicit
  // bicycle/pushing permissions can describe a passable narrow barrier.
  auto const known_passable = barrier.empty() || barrier == "no" ||
      barrier == "bollard" || barrier == "kerb" || barrier == "entrance" ||
      barrier == "gate" || barrier == "lift_gate" || barrier == "swing_gate" ||
      barrier == "chain" || barrier == "cattle_grid" ||
      barrier == "toll_booth" || barrier == "border_control";
  if (node && !known_passable) {
    auto const explicit_ride = bicycle == "yes" || bicycle == "designated" ||
                               bicycle == "permissive";
    if (!explicit_ride) { flags &= ~kRideAllowed; }
    if (!explicit_ride && !explicit_push) { flags &= ~kPushAllowed; }
  }
  return flags;
}

inline void write_cycling_policy(std::filesystem::path const& source,
                                    std::filesystem::path const& output,
                                    osr::ways& w) {
  if (std::filesystem::exists(output)) {
    throw std::runtime_error("cycling policy output already exists: " + output.string());
  }
  auto const header = policy_header(w);
  auto policy = cycling_policy{true,
      std::vector<std::uint8_t>(header.nodes),
      std::vector<std::uint8_t>(header.ways)};
  for (std::uint32_t i = 0; i != w.n_nodes(); ++i) {
    auto const p = w.r_->node_properties_[osr::node_idx_t{i}];
    policy.nodes[i] = static_cast<std::uint8_t>(base_cycling_policy(
        p.is_walk_accessible(), p.is_bike_accessible()) >> 8U);
  }
  // The pinned extractor obtains every native way from a source way. Verify
  // coverage rather than silently publishing empty policies for a wrong PBF.
  auto seen_ways = std::vector<bool>(header.ways, false);
  auto omitted_nodes = std::unordered_map<std::uint64_t, std::uint32_t>{};
  auto reader = osm::raw_reader{source.generic_string()};
  auto decompressor = osm::inflate{};
  auto decompressed = std::string{};
  auto strings = std::vector<std::string_view>{};
  auto matched_ways = std::uint64_t{0};
  auto blocks = std::uint64_t{0};
  while (auto const block = reader.read()) {
    decompressed.resize(block->raw_size_);
    decompressor.decompress(block->compressed_, decompressed);
    osm::decode_primitive<true, true, false>(decompressed, strings,
        [&](std::int64_t const id, auto const&, auto&& tags) {
          if (std::ranges::begin(tags) == std::ranges::end(tags)) { return; }
          auto const native = w.find_node_idx(osr::to_osm_node_idx(id));
          if (native) {
            auto const i = to_idx(*native);
            auto const flags = apply_cycling_tags(policy.node(i), tags, true);
            policy.nodes[i] = static_cast<std::uint8_t>(flags >> 8U);
          } else {
            auto const t = osr::tags{osr::osm_obj_type::kNode, tags};
            auto const base = base_cycling_policy(
                osr::is_accessible<osr::foot_profile>(t, osr::osm_obj_type::kNode),
                osr::is_accessible<osr::bike_profile>(t, osr::osm_obj_type::kNode));
            auto const flags = apply_cycling_tags(base, tags, true);
            // A degree-two node can be absent from the native routing graph.
            // Keep restrictions introduced by tags which native OSR discarded.
            if (flags != (kFootAccessible | kPushAllowed | kRideAllowed)) {
              omitted_nodes.emplace(to_idx(osr::to_osm_node_idx(id)), flags);
            }
          }
        },
        [&](std::int64_t const id, auto&&, auto&& tags) {
          auto const native = w.find_way(osr::to_osm_way_idx(id));
          if (!native) { return; }
          auto const p = w.r_->way_properties_[*native];
          auto const flags = apply_cycling_tags(base_cycling_policy(
              p.is_foot_accessible(), p.is_bike_accessible()), tags, false);
          policy.ways[to_idx(*native)] = static_cast<std::uint8_t>(flags >> 8U);
          if (!seen_ways[to_idx(*native)]) {
            seen_ways[to_idx(*native)] = true;
            ++matched_ways;
          }
        },
        [](auto&&, auto&&, auto&&) {});
    if (++blocks % 10000U == 0) {
      std::cerr << "cycling policy decoded " << blocks << " PBF blocks\n";
    }
  }
  if (matched_ways != header.ways) {
    throw std::runtime_error("source PBF does not contain every native OSR way: " +
        std::to_string(matched_ways) + "/" + std::to_string(header.ways));
  }
  // This pass is independent of source object ordering. A restricted discarded
  // node makes the containing way conservative; it cannot be crossed silently.
  auto restricted_ways = std::uint64_t{0};
  if (!omitted_nodes.empty()) {
    for (std::uint32_t i = 0; i != w.n_ways(); ++i) {
      auto flags = policy.way(i);
      for (auto const node : w.way_osm_nodes_[osr::way_idx_t{i}]) {
        if (auto const it = omitted_nodes.find(to_idx(node)); it != omitted_nodes.end()) {
          flags = policy_intersection(flags, it->second);
        }
      }
      if (flags != policy.way(i)) { ++restricted_ways; }
      policy.ways[i] = static_cast<std::uint8_t>(flags >> 8U);
    }
  }
  auto temporary = output;
  temporary += ".tmp";
  auto out = std::ofstream(temporary, std::ios::binary | std::ios::trunc);
  out.exceptions(std::ios::badbit | std::ios::failbit);
  out.write(reinterpret_cast<char const*>(&header), sizeof(header));
  out.write(reinterpret_cast<char const*>(policy.nodes.data()), policy.nodes.size());
  out.write(reinterpret_cast<char const*>(policy.ways.data()), policy.ways.size());
  out.close();
  std::filesystem::rename(temporary, output);
  std::cerr << "cycling policy: " << header.nodes << " nodes, " << header.ways
            << " ways, " << matched_ways << " source ways, " << omitted_nodes.size()
            << " restricted discarded nodes, " << restricted_ways
            << " conservatively restricted ways; bytes="
            << std::filesystem::file_size(output) << '\n';
}

}  // namespace aster

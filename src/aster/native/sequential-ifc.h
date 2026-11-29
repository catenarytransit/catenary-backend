#pragma once

#include <functional>
#include <utility>

#include "flow_cutter_accelerated.h"

namespace aster {

// Upstream MultiCutter retains every flow/search state even with one thread.
// Keep its eight inertial projections and accelerated cutter implementation,
// but visit one cutter at a time. ComputeSeparator still owns the shared best
// expansion score, balance test and (score, cut size, cutter ID) tie-break.
template <typename Graph> class sequential_ifc_cutter {
 public:
  using terminals = flow_cutter_accelerated::MultiCutter::TerminalInformation;
  using native_cutter = flow_cutter_accelerated::SimpleCutter<Graph>;

  sequential_ifc_cutter(Graph const& graph, flow_cutter::Config const& config)
      : graph_(graph), config_(config) {}

  template <typename GeoPos>
  void init(terminals input, int random_seed, GeoPos const& geo_pos) {
    terminals_ = std::move(input);
    random_seed_ = random_seed;
    // Capture the lightweight coordinate function, not graph-sized arrays.
    // ComputeSeparator keeps its referenced coordinates alive during enumeration.
    initialize_ = [geo_pos](native_cutter& cutter, terminals input, int seed) {
      cutter.init(std::move(input), seed, geo_pos);
    };
  }

  template <typename ShallContinue, typename ReportCut>
  void enum_cuts(ShallContinue const& shall_continue,
                  ReportCut const& report_cut, bool report_cuts_in_order) {
    for (std::size_t i = 0; i != terminals_.size(); ++i) {
      auto const id = terminals_[i].cutter_id;
      auto single = terminals{};
      single.push_back(std::move(terminals_[i]));
      auto cutter = native_cutter(graph_, config_);
      // MultiCutter seeds member i with random_seed + 1 + i. This invocation
      // has only member zero, so offset the supplied seed by its original i.
      initialize_(cutter, std::move(single), random_seed_ + static_cast<int>(i));
      cutter.enum_cuts(shall_continue,
          [&](auto const& current, int) { report_cut(current, id); },
          report_cuts_in_order);
    }
    terminals_ = {};
  }

 private:
  Graph const& graph_;
  flow_cutter::Config const& config_;
  terminals terminals_;
  int random_seed_ = 0;
  std::function<void(native_cutter&, terminals, int)> initialize_;
};

class sequential_ifc_factory {
 public:
  explicit sequential_ifc_factory(flow_cutter::Config const& config)
      : config_(config), native_(config) {}

  template <typename Graph> auto operator()(Graph const& graph) {
    return sequential_ifc_cutter<Graph>(graph, config_);
  }

  template <typename GeoPos>
  auto select_source_target_pairs(int count, GeoPos& geo_pos,
                                  int cutter_count, int seed) {
    return native_.select_source_target_pairs(count, geo_pos, cutter_count, seed);
  }

 private:
  flow_cutter::Config const& config_;
  flow_cutter_accelerated::CutterFactory native_;
};

}  // namespace aster

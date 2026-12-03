#!/usr/bin/env python3
"""Offline Mt-KaHyPar partitioning of the HypRAPTOR route/footpath hypergraph.

The filename remains stable for the Rust preprocessor's helper interface.
Only preprocessing needs Python. The output is a list of assignment vectors;
the production experiment uses one flat level with eight cells.
"""
import argparse
import hashlib
from importlib.metadata import version
import json
import math
import os
from pathlib import Path

import mtkahypar

MTKAHYPAR_VERSION = "1.7.1"
# Native weights, their sums, and gains use signed 32-bit integers. Keep
# headroom for arithmetic instead of rounding weights or replacing zero by one.
LIMIT = 2**30 - 1
SEEDS = (42, 73, 101)
# Flow refinement's debug checks require positive node weights in 1.7.1.
# Footpaths must stay zero-weight, so use the reproducible non-flow preset.
PRESETS = {
    "deterministic": mtkahypar.PresetType.DETERMINISTIC,
}
_initializer = None
_initialized_threads = None


def partition_settings():
    """Effective, JSON-serializable configuration; does not start a thread pool."""
    installed = version("mtkahypar")
    if installed != MTKAHYPAR_VERSION:
        raise ValueError(f"install mtkahypar=={MTKAHYPAR_VERSION}; found {installed}")
    preset = os.environ.get("MHYPRAPTOR_PARTITION_PRESET", "deterministic")
    if preset not in PRESETS:
        raise ValueError("MHYPRAPTOR_PARTITION_PRESET must be deterministic; "
                         "flow presets are not validated for zero-weight footpaths")
    available = (len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity")
                 else os.cpu_count() or 1)
    requested = int(os.environ.get("MHYPRAPTOR_PARTITION_THREADS", "2"))
    if not 1 <= requested <= 64:
        raise ValueError("MHYPRAPTOR_PARTITION_THREADS must be between 1 and 64")
    epsilon = float(os.environ.get("MHYPRAPTOR_PARTITION_EPSILON", "0.20"))
    if not math.isfinite(epsilon) or not 0 <= epsilon < 1:
        raise ValueError("MHYPRAPTOR_PARTITION_EPSILON must be finite and in [0, 1)")
    min_fraction = float(os.environ.get("MHYPRAPTOR_MIN_CELL_FRACTION", "0.25"))
    if not math.isfinite(min_fraction) or not 0 < min_fraction <= 1:
        raise ValueError("MHYPRAPTOR_MIN_CELL_FRACTION must be in (0, 1]")
    factors = tuple(map(int, os.environ.get("MHYPRAPTOR_PARTITION_FACTORS", "8").split(",")))
    validate_factors(factors)
    return {"engine": "Mt-KaHyPar", "version": installed, "preset": preset,
            "objective": "CUT", "threads": min(requested, available),
            "requested_threads": requested, "epsilon": epsilon,
            "seeds": list(SEEDS), "factors": list(factors),
            "minimum_cell_fraction_of_average": min_fraction}


def validate_factors(factors):
    if (not 1 <= len(factors) <= 6 or any(type(k) is not int or k < 2 for k in factors)
            or math.prod(factors) > 64):
        raise ValueError("invalid hierarchy factors")


def validate_graph(graph):
    weights, edges = graph["node_weights"], graph["edges"]
    if (not weights or any(type(w) is not int or w < 0 for w in weights)
            or sum(weights) <= 0):
        raise ValueError("node weights must be nonnegative integers with positive total")
    if sum(weights) > LIMIT:
        raise ValueError(f"total node weight exceeds safe native integer limit {LIMIT}; "
                         "weights are not rescaled")
    if any(type(w) is not int or w <= 0 or not vertices
           or any(type(v) is not int for v in vertices)
           or sorted(set(vertices)) != vertices
           or vertices[0] < 0 or vertices[-1] >= len(weights)
           for vertices, w in edges):
        raise ValueError("invalid weighted hyperedge")
    if sum(w for _, w in edges) > LIMIT:
        raise ValueError(f"total hyperedge weight exceeds safe native integer limit {LIMIT}")
    if "route_count" in graph:
        n = graph["route_count"]
        if (type(n) is not int or not 1 <= n <= len(weights)
                or any(w <= 0 for w in weights[:n]) or any(weights[n:])):
            raise ValueError("route vertices must have positive weights and footpath vertices zero")
        if any(any(type(r) is not int or not 0 <= r < n for r in routes)
               for routes in graph["stop_routes"]):
            raise ValueError("invalid stop route incidence")
        stops = len(graph["stop_routes"])
        if any(len(group) < 2 or sorted(set(group)) != group
               or any(type(s) is not int or not 0 <= s < stops for s in group)
               for group in graph.get("station_groups", [])):
            raise ValueError("invalid parent station groups")
        for field in ("transfer_pairs", "partition_transfer_pairs", "footpath_vertices"):
            if any(len(pair) != 2 or any(type(s) is not int or not 0 <= s < stops for s in pair)
                   for pair in graph.get(field, [])):
                raise ValueError(f"invalid {field} endpoints")
        if ("footpath_vertices" in graph
                and len(graph["footpath_vertices"]) != len(weights) - n):
            raise ValueError("footpath vertex metadata does not match auxiliary vertices")
    if "stop_hyperedges" in graph and any(
            e is not None and (type(e) is not int or not 0 <= e < len(edges))
            for e in graph["stop_hyperedges"]):
        raise ValueError("invalid stop to hyperedge mapping")
    if ("stop_hyperedges" in graph and "stop_routes" in graph
            and len(graph["stop_hyperedges"]) != len(graph["stop_routes"])):
        raise ValueError("stop to hyperedge mapping must cover every stop")


def native_hypergraph(weights, edges, k, seed, settings):
    """Construct a weighted hypergraph, retaining zero weights and hyperedges."""
    global _initializer, _initialized_threads
    threads = settings["threads"]
    if _initializer is None:
        _initializer = mtkahypar.initialize(threads)
        _initialized_threads = threads
    elif threads != _initialized_threads:
        raise ValueError("Mt-KaHyPar threads cannot change within a running helper process")
    mtkahypar.set_seed(seed)
    context = _initializer.context_from_preset(PRESETS[settings["preset"]])
    context.set_partitioning_parameters(k, settings["epsilon"], mtkahypar.Objective.CUT)
    context.logging = False
    graph = _initializer.create_hypergraph(
        context, len(weights), len(edges), [vertices for vertices, _ in edges],
        weights, [weight for _, weight in edges])
    if graph.num_nodes() != len(weights) or graph.total_weight() != sum(weights):
        raise RuntimeError("Mt-KaHyPar did not preserve the supplied vertex weights")
    if context.objective != mtkahypar.Objective.CUT:
        raise RuntimeError("Mt-KaHyPar context did not retain the CUT objective")
    return context, graph


def weighted_cut(edges, cells):
    return sum(weight for vertices, weight in edges
               if len({cells[v] for v in vertices}) > 1)


def partition_metrics(graph, cells, k, epsilon, *, maximum_override=None):
    """Validate exact assignments and native balance using unmodified weights."""
    weights = graph["node_weights"]
    if len(cells) != len(weights) or any(type(c) is not int or not 0 <= c < k for c in cells):
        raise ValueError("invalid Mt-KaHyPar vertex assignments")
    mass = [0] * k
    for cell, weight in zip(cells, weights):
        mass[cell] += weight
    # Mt-KaHyPar 1.7.1 context.cpp: floor((1+epsilon)*ceil(total/k)).
    maximum = (int((1 + epsilon) * math.ceil(sum(weights) / k))
               if maximum_override is None else maximum_override)
    if min(mass) <= 0:
        raise ValueError("Mt-KaHyPar produced a cell without positive transit weight")
    if max(mass) > maximum:
        raise ValueError(f"Mt-KaHyPar violated the balance bound: {mass}, maximum={maximum}")
    n = graph.get("route_count", len(weights))
    if set(cells[:n]) != set(range(k)):
        raise ValueError("Mt-KaHyPar produced a cell without transit routes")
    connectivity = [len({cells[v] for v in vertices}) for vertices, _ in graph["edges"]]
    cut_edges = [n > 1 for n in connectivity]
    metrics = {"weighted_cut": sum(w for (_, w), cut in zip(graph["edges"], cut_edges) if cut),
               "weighted_km1": sum(w * (n - 1) for (_, w), n in zip(graph["edges"], connectivity)),
               "cut_hyperedges": sum(cut_edges), "cell_weights": mass,
               "maximum_cell_weight": maximum,
               "implied_minimum_cell_weight": max(1, sum(weights) - (k-1)*maximum),
               "transit_balance": max(mass) / min(mass)}
    if "stop_hyperedges" in graph:
        metrics["cut_stops"] = sum(e is not None and cut_edges[e]
                                   for e in graph["stop_hyperedges"])
    return metrics


def split(group, weights, edges, k, seed, settings):
    if sum(weights[v] > 0 for v in group) < k:
        raise ValueError("fewer positive transit vertices than requested cells")
    maximum = int((1 + settings["epsilon"]) * math.ceil(sum(weights[v] for v in group) / k))
    heaviest = max(group, key=lambda v: weights[v])
    if weights[heaviest] > maximum:
        raise ValueError(f"route vertex {heaviest} has weight {weights[heaviest]}, exceeding "
                         f"maximum cell weight {maximum} for k={k}, "
                         f"epsilon={settings['epsilon']}; no feasible partition")
    local = {v: i for i, v in enumerate(group)}
    local_edges = []
    for vertices, weight in edges:
        inside = [local[v] for v in vertices if v in local]
        if len(inside) > 1:
            local_edges.append((inside, weight))
    node_weights = [weights[v] for v in group]
    context, hypergraph = native_hypergraph(node_weights, local_edges, k, seed, settings)
    result = hypergraph.partition(context)
    cells = [result.block_id(i) for i in range(len(group))]
    metrics = partition_metrics({"node_weights": node_weights, "edges": local_edges},
                                cells, k, settings["epsilon"])
    if result.cut() != metrics["weighted_cut"]:
        raise RuntimeError("native CUT does not match the recomputed weighted hyperedge cut")
    if [result.block_weight(c) for c in range(k)] != metrics["cell_weights"]:
        raise RuntimeError("native block weights do not match the supplied transit weights")
    blocks = [[] for _ in range(k)]
    for v, cell in zip(group, cells):
        blocks[cell].append(v)
    return blocks


def partition(graph, factors=(8,), seed=42, epsilon=None, *, settings=None):
    settings = dict(partition_settings() if settings is None else settings)
    if epsilon is not None:
        if not math.isfinite(epsilon) or not 0 <= epsilon < 1:
            raise ValueError("epsilon must be finite and in [0, 1)")
        settings["epsilon"] = epsilon
    validate_graph(graph)
    validate_factors(factors)
    weights, edges = graph["node_weights"], graph["edges"]
    groups, levels = [list(range(len(weights)))], []
    for depth, factor in enumerate(factors):
        groups = [child for group in groups
                  for child in split(group, weights, edges, factor, seed + depth, settings)]
        cells = [-1] * len(weights)
        for cell, group in enumerate(groups):
            for v in group:
                cells[v] = cell
        print(f"Mt-KaHyPar level={depth} cells={len(groups)} "
              f"weighted_cut={weighted_cut(edges, cells)} "
              f"cell_weights={[sum(weights[v] for v in g) for g in groups]}", flush=True)
        levels.append(cells)
    return levels


def partition_quality(graph, cells, *, selected_only=False):
    # Conservative route-incidence diagnostics, not the optimization objective.
    # The full transfer network remains the default, including for ablations.
    n = graph["route_count"]
    weights = graph["node_weights"][:n]
    if set(cells[:n]) != set(cells):
        return None
    k = max(cells) + 1
    mass = [0] * k
    for r, w in enumerate(weights):
        mass[cells[r]] += w
    if min(mass) <= 0:
        return None
    masks = []
    for routes in graph["stop_routes"]:
        mask = 0
        for r in routes:
            mask |= 1 << cells[r]
        masks.append(mask)
    boundaries = [m if m.bit_count() > 1 else 0 for m in masks]
    pairs = (graph.get("partition_transfer_pairs", graph["transfer_pairs"])
             if selected_only else graph["transfer_pairs"])
    for a, b in pairs:
        if (masks[a] | masks[b]).bit_count() > 1:
            boundaries[a] |= masks[a]
            boundaries[b] |= masks[b]
    def expected_mass(endpoint_masks):
        nonempty = sum(bool(m) for m in endpoint_masks)
        incidence = [0] * k
        for mask in endpoint_masks:
            while mask:
                bit = mask & -mask
                incidence[bit.bit_length() - 1] += 1
                mask ^= bit
        return sum(w * (1 - (1 - count / max(1, nonempty)) ** 2)
                   for w, count in zip(mass, incidence)) / sum(mass)

    nonempty = sum(bool(m) for m in masks)
    active_mass = expected_mass(masks)
    # Real access/egress is multi-platform, often multi-stop. Approximate
    # that independently of benchmark queries using a station and one-hop
    # walk catchment. Do not recursively close the transfer graph.
    station_masks = masks.copy()
    for members in graph.get("station_groups", []):
        group_mask = 0
        for s in members:
            group_mask |= masks[s]
        for s in members:
            station_masks[s] |= group_mask
    catchments = station_masks.copy()
    for a, b in pairs:
        catchments[a] |= station_masks[b]
        catchments[b] |= station_masks[a]
    access_mass = expected_mass(catchments)
    cut_memberships = sum(m.bit_count() for m in boundaries)
    return {"score": active_mass + cut_memberships / max(1, nonempty),
            "expected_active_mass": active_mass,
            "expected_access_active_mass": access_mass,
            "saturated_access_stops": sum(m.bit_count() == k for m in catchments),
            "boundary_memberships": cut_memberships,
            "unique_boundary_stops": sum(bool(m) for m in boundaries),
            "transit_balance": max(mass) / min(mass)}


def canonical_assignment_sha(cells):
    mapping = {}
    return hashlib.sha256(bytes(mapping.setdefault(cell, len(mapping)) for cell in cells)).hexdigest()


def recursive_balance_bound(total, factors, epsilon):
    # Local split imbalance compounds across recursive levels.
    for k in factors:
        total = int((1 + epsilon) * math.ceil(total / k))
    return total


def choose_partition(graph, factors, *, settings=None, diagnostics=None):
    settings = dict(partition_settings() if settings is None else settings)
    settings["factors"] = list(factors)
    validate_graph(graph)
    validate_factors(factors)
    report = diagnostics if diagnostics is not None else {}
    report.update(settings, selection_objective="weighted_hyperedge_cut",
                  vertices=len(graph["node_weights"]), hyperedges=len(graph["edges"]),
                  total_vertex_weight=sum(graph["node_weights"]),
                  zero_weight_vertices=sum(w == 0 for w in graph["node_weights"]),
                  candidates=[])
    final_cells = math.prod(factors)
    bound = recursive_balance_bound(sum(graph["node_weights"]), factors, settings["epsilon"])
    report.update(partition_method="direct" if len(factors) == 1 else "recursive",
                  final_cells=final_cells, recursive_split_epsilon=settings["epsilon"],
                  final_cell_weight_bound=bound)
    best = None
    # High balance pressure splits urban interchange communities and explodes
    # the temporal source count. Evaluate the *full* walking graph, not only
    # KaHyPar's surrogate cut, and reject transit-mass degeneracy.
    min_fraction = settings["minimum_cell_fraction_of_average"]
    report["minimum_cell_fraction_of_average"] = min_fraction
    best_cut = None
    for seed in settings["seeds"]:
        candidate = {"seed": seed}
        report["candidates"].append(candidate)
        try:
            levels = partition(graph, factors, seed=seed, settings=settings)
            metrics = partition_metrics(graph, levels[-1], final_cells, settings["epsilon"],
                                        maximum_override=bound)
            metrics["assignment_sha256"] = canonical_assignment_sha(levels[-1])
            metrics["route_assignment_sha256"] = canonical_assignment_sha(
                levels[-1][:graph.get("route_count", len(graph["node_weights"]))])
            # Per-level weights are cheap to accumulate in one pass.
            metrics["intermediate_level_weights"] = []
            for level in levels[:-1]:
                weights = [0] * (max(level) + 1)
                for weight, cell in zip(graph["node_weights"], level):
                    weights[cell] += weight
                metrics["intermediate_level_weights"].append(weights)
            actual = partition_quality(graph, levels[-1]) if "route_count" in graph else None
            if min(metrics["cell_weights"]) < min_fraction * sum(graph["node_weights"]) / final_cells:
                raise ValueError("transit cell mass below configured minimum fraction of average")
            candidate.update(valid=True, **metrics, full_transfer_quality=actual)
        except ValueError as error:
            candidate.update(valid=False, error=str(error))
            print(f"Mt-KaHyPar candidate seed={seed} rejected: {error}", flush=True)
            continue
        print(f"Mt-KaHyPar candidate seed={seed} epsilon={settings['epsilon']} "
              f"weighted_cut={metrics['weighted_cut']} "
              f"full_transfer_quality={actual}", flush=True)
        # Optimize the endpoint catchment proxy first: a saturated mask
        # makes even a perfect fill-in useless. Break ties by full-graph
        # boundary burden and native weighted cut. Balance gates are unchanged.
        key = ((actual["expected_access_active_mass"], actual["boundary_memberships"],
                metrics["weighted_cut"], seed) if actual is not None
               else (metrics["weighted_cut"], 0, 0, seed))
        if best is None or key < best[0]:
            best = (key, levels, candidate)
        if best_cut is None or (metrics["weighted_cut"],seed)<best_cut:
            best_cut=(metrics["weighted_cut"],seed)
    if best is None:
        raise ValueError("no valid balanced transit partition candidate")
    report["selection_objective"] = "minimum_expected_access_active_mass_then_full_transfer_boundary_memberships_then_cut"
    report["selected_seed"] = best[2]["seed"]
    report["selected"] = best[2]
    print(f"Mt-KaHyPar selected seed={best[2]['seed']} "
          f"weighted_cut={best[2]['weighted_cut']} "
          f"full_transfer_quality={best[2]['full_transfer_quality']}", flush=True)
    # The runtime remains flat HypRAPTOR: publish only final leaf IDs.
    return [best[1][-1]]


def diagnostics_path(output):
    for suffix in (".vertex-partitions.json", ".partitions.json"):
        if output.name.endswith(suffix):
            return output.with_name(output.name.removesuffix(suffix)
                                    + ".partition-diagnostics.json")
    return output.with_suffix(".partition-diagnostics.json")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    settings = partition_settings()
    print("Mt-KaHyPar configuration=" + json.dumps(settings, sort_keys=True), flush=True)
    report = dict(settings)
    try:
        levels = choose_partition(json.loads(args.input.read_text()), tuple(settings["factors"]),
                                  settings=settings, diagnostics=report)
        args.output.write_text(json.dumps(levels))
    finally:
        diagnostics_path(args.output).write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()

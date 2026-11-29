#!/usr/bin/env python3
"""Offline KaHyPar weighted route hypergraph partitioner (paper Sc3).

No Python dependency is required by Edelweiss or Gentian at runtime.
Each level partitions the induced hypergraph inside its parent independently.
"""
import argparse
import json
import math
import os
from pathlib import Path

import kahypar

CONFIG = Path(__file__).with_name("cut_kKaHyPar_sea20.ini")
LIMIT = 2**30 - 1


def bounded_weights(values):
    # KaHyPar uses signed integer weights; preserve proportional weights
    # and ensure even the sum fits its integer range.
    scale = max(1, math.ceil(sum(values) / LIMIT))
    while True:
        scaled = [max(1, v // scale) for v in values]
        if sum(scaled) <= LIMIT:
            return scaled
        if len(values) > LIMIT:
            raise ValueError("too many positive weights for KaHyPar")
        scale *= 2


def split(group, weights, edges, k, seed):
    if len(group) <= 1:
        return [group]
    k = min(k, len(group))
    local = {v: i for i, v in enumerate(group)}
    offsets, pins, costs = [0], [], []
    for vertices, weight in edges:
        inside = [local[v] for v in vertices if v in local]
        if len(inside) > 1:
            pins.extend(inside)
            offsets.append(len(pins))
            costs.append(weight)
    if not costs:
        # No hyperedge can be cut: deterministic balancing is optimal.
        groups = [[] for _ in range(k)]
        loads = [0] * k
        for v in sorted(group, key=lambda v: (-weights[v], v)):
            part = min(range(k), key=lambda p: (loads[p], p))
            groups[part].append(v)
            loads[part] += weights[v]
        return [sorted(g) for g in groups if g]
    node_weights = bounded_weights([weights[v] for v in group])
    graph = kahypar.Hypergraph(len(group), len(costs), offsets, pins, k,
                              bounded_weights(costs), node_weights)
    ctx = kahypar.Context()
    ctx.loadINIconfiguration(str(CONFIG))
    ctx.setK(k)
    ctx.setEpsilon(0.2)
    ctx.setSeed(seed)
    kahypar.partition(graph, ctx)
    blocks = [[] for _ in range(k)]
    for local_id, global_id in enumerate(group):
        block = graph.blockID(local_id)
        if not 0 <= block < k:
            raise ValueError("KaHyPar returned invalid block")
        blocks[block].append(global_id)
    if any(not block for block in blocks):
        raise ValueError("KaHyPar returned an empty block")
    return blocks


def partition(graph, factors=(4, 2, 2), seed=42):
    weights, edges = graph["node_weights"], graph["edges"]
    if not weights or any(w <= 0 for w in weights):
        raise ValueError("invalid node weights")
    if any(w <= 0 or len(v) < 2 or sorted(set(v)) != v or
           v[0] < 0 or v[-1] >= len(weights) for v, w in edges):
        raise ValueError("invalid weighted hyperedge")
    if not 1 <= len(factors) <= 3 or any(k < 2 for k in factors) or math.prod(factors) > 64:
        raise ValueError("invalid hierarchy factors")
    groups, levels = [list(range(len(weights)))], []
    for depth, factor in enumerate(factors):
        groups = [child for group in groups
                  for child in split(group, weights, edges, factor, seed + depth)]
        cells = [-1] * len(weights)
        for cell, group in enumerate(groups):
            for v in group:
                if cells[v] != -1:
                    raise ValueError("duplicate node")
                cells[v] = cell
        if min(cells) < 0:
            raise ValueError("unassigned node")
        cut = sum(w for v, w in edges if len({cells[i] for i in v}) > 1)
        print(f"KaHyPar level={depth} cells={len(groups)} weighted_cut={cut} "
              f"cell_weights={[sum(weights[v] for v in g) for g in groups]}", flush=True)
        levels.append(cells)
    return levels


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    factors = tuple(map(int, os.environ.get("MHYPRAPTOR_PARTITION_FACTORS", "8").split(",")))
    levels = partition(json.loads(args.input.read_text()), factors)
    args.output.write_text(json.dumps(levels))


if __name__ == "__main__":
    main()

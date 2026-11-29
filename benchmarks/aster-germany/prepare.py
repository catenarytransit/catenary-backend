#!/usr/bin/env python3
"""Produce one osmium config for a batched complete-ways city extraction."""
import argparse
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, default=Path(__file__).with_name("cities.json"))
    parser.add_argument("--cities", default="all", help="all or comma-separated corpus city IDs")
    parser.add_argument("--work-dir", type=Path, required=True)
    args = parser.parse_args()
    config = json.loads(args.config.read_text())
    available = {city["id"] for city in config["cities"]}
    selected = available if args.cities == "all" else set(args.cities.split(","))
    unknown = selected - available
    if not selected or unknown:
        parser.error(f"unknown/empty city selection {sorted(unknown)}; choose {sorted(available)}")
    config["cities"] = [city for city in config["cities"] if city["id"] in selected]
    work = args.work_dir.resolve()
    data = work / "data"
    data.mkdir(parents=True, exist_ok=True)
    (work / "selected-cities.json").write_text(json.dumps(config, indent=2) + "\n")
    extracts = {
        "directory": str(data),
        "extracts": [{"output": f"{city['id']}.osm.pbf", "description": city["name"],
                      "bbox": city["bbox"]} for city in config["cities"]],
    }
    (work / "extracts.json").write_text(json.dumps(extracts, indent=2) + "\n")
    print(f"Prepared {len(config['cities'])} buffered city extracts in {data}")


if __name__ == "__main__":
    main()

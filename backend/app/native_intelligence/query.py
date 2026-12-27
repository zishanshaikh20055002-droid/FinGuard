"""Read-only query over emitted shadow observations; no authorization endpoint."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from uuid import UUID


def query(path: Path, event_id: UUID) -> dict:
    rows = json.loads(path.read_text(encoding="utf-8"))
    matches = [row for row in rows if row["event_id"] == str(event_id)]
    if len(matches) != 1:
        raise KeyError("observation not found or duplicated")
    return matches[0]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--observations", type=Path, required=True)
    parser.add_argument("--event-id", type=UUID, required=True)
    args = parser.parse_args()
    print(json.dumps(query(args.observations, args.event_id), indent=2))

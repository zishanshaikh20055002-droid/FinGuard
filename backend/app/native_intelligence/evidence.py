"""Read-only repository checks and SHA-256 closeout inventory."""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
SOURCE = Path(__file__).parent
HEAD = "360e3ae78fa82a1b68803434ab6ea67731bb58ef"
PROTECTED = (
    "backend/app/transactions/service.py",
    "backend/app/ledger/posting.py",
    "backend/app/risk/provider.py",
    "backend/app/ml/inference.py",
)
RECEIPTS = (
    "REPORT.md",
    "receipt.json",
    "observations.json",
    "benchmark.json",
    "test-native.txt",
    "test-backend-unit.txt",
    "test-handbook.txt",
    "state.json",
    "benchmark-state.json",
    "repository-status.txt",
)


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def run(output: Path) -> dict:
    output.mkdir(parents=True, exist_ok=True)
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip()
    if head != HEAD:
        raise ValueError("repository HEAD differs")
    protected_diff = subprocess.check_output(
        ["git", "diff", "--name-only", "--", *PROTECTED], cwd=REPO, text=True
    ).strip()
    if protected_diff:
        raise ValueError("protected transaction, ledger, risk or PaySim code differs")
    status = subprocess.check_output(["git", "status", "--short"], cwd=REPO, text=True)
    (output / "repository-status.txt").write_text(f"HEAD {head}\n{status}", encoding="utf-8")
    inventory = {
        "milestone": "010B-04K",
        "head": head,
        "protected_paths_unchanged": list(PROTECTED),
        "source_sha256": {
            p.name: digest(p)
            for p in sorted(SOURCE.iterdir())
            if p.suffix == ".py" or p.name == "README.md"
        },
        "test_sha256": {
            "backend/tests/unit/test_native_intelligence_04k.py": digest(
                REPO / "backend/tests/unit/test_native_intelligence_04k.py"
            )
        },
        "receipt_sha256": {name: digest(output / name) for name in RECEIPTS},
        "committed_native_events": ["transaction.posted"],
        "trained_model_loaded": False,
        "git_mutations": False,
    }
    (output / "integrity-manifest.json").write_text(
        json.dumps(inventory, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return inventory


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    print(json.dumps(run(parser.parse_args().output), indent=2))

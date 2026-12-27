"""Read-only checks that operator instructions follow the repository CLI graph."""

import os
import subprocess
import sys
from pathlib import Path

from alembic.script import ScriptDirectory

ROOT = Path(__file__).resolve().parents[3]


def test_single_migration_head_and_documentation():
    script = ScriptDirectory(str(ROOT / "backend/migrations"))
    heads = script.get_heads()
    assert heads == ["010b04pc03"]
    assert script.get_revision(heads[0]).down_revision == "010b04pc02"
    assert script.get_revision("010b04pc01").down_revision == "010b04er11"
    assert script.get_revision("010b04er11").down_revision == "010b04er01b"
    assert script.get_revision("010b04er01b").down_revision == "010b04s2"
    assert script.get_revision("010b04s2").down_revision == "010b04p"
    assert script.get_revision("010b04p").down_revision == "010b04n"
    assert script.get_revision("010b04n").down_revision == "010b04l"
    lineage = list(script.walk_revisions())
    assert len(lineage) == len({revision.revision for revision in lineage})
    assert all(
        newer.down_revision == older.revision
        for newer, older in zip(lineage, lineage[1:], strict=False)
    )
    assert lineage[-1].down_revision is None
    for name in ("README.md", "docs/postgresql-setup.md"):
        content = (ROOT / name).read_text(encoding="utf-8")
        assert "alembic heads" in content
        assert "alembic upgrade head" in content
        assert "alembic current" in content
        assert "expected migration head is `be2905957c4e`" not in content.casefold()
        assert "expect revision `be2905957c4e`" not in content.casefold()


def test_recovery_runbook_matches_cli_and_safety_contract():
    guide = (ROOT / "docs/local-native-recovery.md").read_text(encoding="utf-8")
    for required in (
        "--once",
        "FG_ENABLE_NATIVE_RECONCILIATION",
        "local_engineering",
        "1,000",
        "operator_required",
        "retryable",
        "completed_prior",
        "finguard_test",
        "jsonb_array_length",
        "quiesce",
        "retrospective",
    ):
        assert required.casefold() in guide.casefold()
    result = subprocess.run(
        [sys.executable, "-m", "app.native_intelligence.reconciliation_04s_r2", "--help"],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": "backend"},
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0
    assert "--once" in result.stdout

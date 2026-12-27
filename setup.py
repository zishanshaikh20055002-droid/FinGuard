"""Build the supported wheel without legacy, potentially mutating utilities.

This filter affects the wheel only. The historical files remain in the checkout
as evidence and are not approved for execution against any database.
"""

from pathlib import Path

from setuptools import setup
from setuptools.command.build_py import build_py

LEGACY_MODULES = frozenset(
    {
        "amplification_04s_close",
        "amplification_cycles_04s_close",
        "archive_proof_04o_r1",
        "benchmark",
        "benchmark_04n",
        "benchmark_04s_pilot",
        "capacity_04s_final",
        "concurrency_04s",
        "db_benchmark",
        "diagnose_04n",
        "evidence_04l",
        "large_history_04s",
        "limit_boundary_04s_close",
        "lock_probe_04s",
        "performance_04r",
        "post_sustained_recovery_04s_final",
        "sample_sustained_04s_final",
        "storage_snapshot_04s_final",
    }
)


class ReleaseBuildPy(build_py):
    def run(self):
        # Reused build directories must not leak modules from an older build.
        target = Path(self.build_lib) / "app" / "native_intelligence"
        if any((target / f"{name}.py").exists() for name in LEGACY_MODULES):
            raise RuntimeError(
                "stale legacy utility in build directory; use a fresh build directory"
            )
        super().run()
        if any((target / f"{name}.py").exists() for name in LEGACY_MODULES):
            raise RuntimeError("legacy utility unexpectedly included in build directory")

    def find_package_modules(self, package, package_dir):
        modules = super().find_package_modules(package, package_dir)
        if package == "app.native_intelligence":
            return [item for item in modules if item[1] not in LEGACY_MODULES]
        return modules


setup(cmdclass={"build_py": ReleaseBuildPy})

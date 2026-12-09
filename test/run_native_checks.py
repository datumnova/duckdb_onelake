"""Run native cache regressions and offline Python checks against one build."""

import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def run_checks(build_dir):
    root = Path(__file__).resolve().parent.parent
    build_dir = build_dir.resolve()
    suffix = ".exe" if os.name == "nt" else ""
    cache_test = build_dir / "extension" / "onelake" / ("onelake_cache_storage_test" + suffix)
    shell = build_dir / ("duckdb" + suffix)
    for binary in (cache_test, shell):
        if not binary.is_file():
            raise FileNotFoundError(f"Required native test binary missing: {binary}")

    # Windows system/user Temp ancestors can grant write access to other principals.
    with tempfile.TemporaryDirectory(
        prefix="onelake-native-", dir=Path.home() if os.name == "nt" else None
    ) as directory:
        fixture = Path(directory).resolve()
        if os.name == "nt":
            # Let the ACL runner recreate this empty directory with explicit trusted SIDs.
            fixture.rmdir()
            subprocess.run(
                [
                    "pwsh",
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(root / "test" / "cache" / "run.ps1"),
                    "-TempDirectory",
                    str(fixture),
                    "-Binary",
                    str(cache_test),
                ],
                check=True,
                cwd=root,
            )
        else:
            subprocess.run([str(cache_test), str(fixture)], check=True, cwd=root)

    env = os.environ.copy()
    env["ONELAKE_BENCH_SMOKE_SHELL"] = str(shell)
    subprocess.run(
        [sys.executable, "-m", "unittest", "discover", "-s", "test", "-p", "test_*.py"],
        check=True,
        cwd=root,
        env=env,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, required=True)
    run_checks(parser.parse_args().build_dir)

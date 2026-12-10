import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from run_native_checks import run_checks


class NativeChecksTest(unittest.TestCase):
    def test_missing_binary_fails_before_running_any_check(self):
        with tempfile.TemporaryDirectory() as directory, patch("run_native_checks.subprocess.run") as run:
            with self.assertRaises(FileNotFoundError):
                run_checks(Path(directory))
            run.assert_not_called()

    def test_native_failure_prevents_python_checks(self):
        with patch("run_native_checks.Path.is_file", return_value=True), patch(
            "run_native_checks.subprocess.run", side_effect=subprocess.CalledProcessError(1, ["native"])
        ) as run:
            with self.assertRaises(subprocess.CalledProcessError):
                run_checks(Path("build/release"))
            self.assertEqual(run.call_count, 1)

    def test_success_enables_shell_smoke_and_private_fixture(self):
        def verify(command, **kwargs):
            self.assertTrue(kwargs["check"])
            if len(calls) == 0:
                if os.name == "nt":
                    fixture = Path(command[command.index("-TempDirectory") + 1])
                    self.assertFalse(fixture.exists())
                    self.assertIn("-Binary", command)
                else:
                    fixture = Path(command[1])
                    self.assertEqual(fixture.stat().st_mode & 0o777, 0o700)
                self.assertTrue(fixture.is_absolute())
                fixtures.append(fixture)
            else:
                self.assertEqual(command[-1], "test_*.py")
                self.assertEqual(
                    Path(kwargs["env"]["ONELAKE_BENCH_SMOKE_SHELL"]),
                    (Path("build/release") / ("duckdb.exe" if os.name == "nt" else "duckdb")).resolve(),
                )
            calls.append(command)

        calls, fixtures = [], []
        with patch("run_native_checks.Path.is_file", return_value=True), patch(
            "run_native_checks.subprocess.run", side_effect=verify
        ):
            run_checks(Path("build/release"))
        self.assertEqual(len(calls), 2)
        self.assertFalse(fixtures[0].exists())


if __name__ == "__main__":
    unittest.main()

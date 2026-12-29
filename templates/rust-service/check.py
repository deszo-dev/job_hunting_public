"""Smoke-тест шаблона на HEAD в отдельном чистом checkout."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]


class TemplateTest(unittest.TestCase):
    def test_two_services_in_workspace(self):
        expected = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        with tempfile.TemporaryDirectory() as folder:
            subprocess.run(["git", "clone", "--quiet", "--local", ROOT, folder], check=True)
            root = Path(folder).resolve()
            actual = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
            self.assertEqual(actual, expected, "HEAD changed while cloning")
            self.check_workspace(root, actual)

    def check_workspace(self, root, commit):
        def run(*args, **kwargs):
            return subprocess.run(args, cwd=root, check=True, text=True, **kwargs)

        def packages():
            result = run("cargo", "metadata", "--no-deps", "--format-version=1",
                         stdout=subprocess.PIPE)
            return {pkg["name"] for pkg in json.loads(result.stdout)["packages"]}

        self.assertEqual(run("git", "status", "--porcelain", stdout=subprocess.PIPE).stdout, "")
        print(f"Template checkout: {commit} (local edits excluded)", flush=True)
        create = [sys.executable, root / "templates/rust-service/create.py"]
        with tempfile.TemporaryDirectory() as folder:
            other = Path(folder)
            (other / "services").mkdir()
            manifest = other / "Cargo.toml"
            contents = b"[workspace]\nmembers = []\n"
            manifest.write_bytes(contents)
            result = subprocess.run([*create, "foreign-probe"], cwd=other, stderr=subprocess.PIPE)
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertEqual(manifest.read_bytes(), contents)
            self.assertFalse(any((other / "services").iterdir()))

        before = packages()
        names = ["sample-worker", "probe2"]
        flags = []
        for name in names:
            run(*create, name)
            flags.extend(["-p", f"{name}-*"])
        self.assertEqual(packages(), before | {
            f"{name}-{layer}" for name in names
            for layer in ("domain", "application", "adapters", "app")
        })

        manifest = root / "Cargo.toml"
        contents = manifest.read_bytes()
        for invalid in ["../escape", "operations", "sample-worker", "sample_worker"]:
            result = subprocess.run([*create, invalid], cwd=root, stderr=subprocess.PIPE)
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertEqual(manifest.read_bytes(), contents)

        run("cargo", "fmt", "--all", "--", "--check")
        run("cargo", "build", *flags)
        run("cargo", "clippy", "--locked", "--all-targets", *flags, "--", "-D", "warnings")
        run("cargo", "test", "--locked", *flags)
        for name in names:
            prefix = name.upper().replace("-", "_")
            env = os.environ.copy()
            env[f"{prefix}_CONFIG"] = f"services/{name}/app/example.toml"
            result = run("cargo", "run", "--locked", "-p", f"{name}-app",
                         env=env, input="hello\n", stdout=subprocess.PIPE)
            event = json.loads(result.stdout)
            self.assertEqual(event["service"], name)
            self.assertEqual(event["event"], "example_completed")


if __name__ == "__main__":
    unittest.main()

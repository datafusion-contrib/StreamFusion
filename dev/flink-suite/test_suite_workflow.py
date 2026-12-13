"""Exercise the workflow's shell commands with failing suites and dependency results."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import unittest

from runtime_shards import plan_digest


WORKFLOW = Path(__file__).resolve().parents[2] / ".github/workflows/flink-suite.yml"


def command(name):
    path = WORKFLOW
    if name in ("Run unchanged upstream suite with StreamFusion", "Require declared runtime audit routes"):
        path = WORKFLOW.with_name("flink-suite-jobs.yml")
    lines = path.read_text().splitlines()
    start = lines.index("      - name: " + name)
    start = next(i for i in range(start, len(lines)) if lines[i] == "        run: |") + 1
    end = start
    while end < len(lines) and (not lines[end] or lines[end].startswith("          ")):
        end += 1
    return textwrap.dedent("\n".join(lines[start:end]))


class SuiteWorkflowTest(unittest.TestCase):
    def test_iceberg_prepares_the_mediated_native_reactor(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            python = root / "python3"
            python.write_text('#!/bin/bash\nprintf "%s\n" "$@" done\n')
            python.chmod(0o755)
            runner = WORKFLOW.parents[2] / "bin/iceberg-suite.sh"
            result = subprocess.run(
                ["bash", str(runner), "prepare"],
                env={**os.environ, "FLINK_VERSION": "2.2.1", "FLINK_SUITE_ROOT": str(root),
                     "PATH": str(root) + os.pathsep + os.environ["PATH"]},
                capture_output=True, text=True,
            )
            self.assertEqual(0, result.returncode, result.stderr)
            stock, native, graph, providers, end = result.stdout.split("done\n")
            self.assertFalse(end)
            reactor = ["--pom", str(WORKFLOW.parents[2] / "pom.xml"), "--profile", "iceberg,iceberg-upstream",
                       "--projects", "streamfusion-iceberg", "--also-make", "--define", "flink.version=2.2.1"]
            repository = ["--repository", str(root / "iceberg-m2")]
            self.assertIn("--resolve-project", stock.splitlines())
            self.assertEqual(repository + reactor, native.splitlines()[1:])
            self.assertTrue(graph.splitlines()[0].endswith("/bin/ci_maven_cache.py"))
            self.assertEqual(["complete-graph", *repository, "--", *reactor], graph.splitlines()[1:])
            self.assertIn("org.apache.maven.surefire:surefire-junit-platform:3.5.3", providers.splitlines())

    def test_iceberg_uses_the_released_repository_offline_for_both_phases(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            suite = root / "isolated suite"
            payload = suite / "2.2/streamfusion-source/native/target/debug"
            payload.mkdir(parents=True)
            for library in ("streamfusion", "streamfusion_iceberg"):
                (payload / f"lib{library}.so").touch()
            maven = root / "mvn"
            maven.write_text('#!/bin/bash\nprintf "%s\n" "$@" done\n[[ "$*" != *iceberg,iceberg-upstream* ]] || exit 73\n')
            maven.chmod(0o755)
            runner = WORKFLOW.parents[2] / "bin/iceberg-suite.sh"
            result = subprocess.run(
                ["bash", str(runner)],
                env={**os.environ, "FLINK_VERSION": "2.2.1", "FLINK_SUITE_ROOT": str(suite),
                     "FLINK_SUITE_REUSE_COMMON_BUILD": "true",
                     "PATH": str(root) + os.pathsep + os.environ["PATH"]},
                capture_output=True, text=True,
            )
            self.assertEqual(73, result.returncode, result.stderr)
            stock, native, end = result.stdout.split("done\n")
            self.assertFalse(end)
            for invocation in (stock, native):
                args = invocation.splitlines()
                self.assertIn("-o", args)
                self.assertIn(f"-Dmaven.repo.local={suite / 'iceberg-m2'}", args)
                self.assertEqual("test", args[-1])
            self.assertIn("dev/flink-suite/iceberg/pom.xml", stock)
            self.assertIn("-Piceberg,iceberg-upstream", native)

    def test_group_runs_every_suite_and_preserves_any_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "bin").mkdir()
            runner = root / "bin/flink-suite.sh"
            runner.write_text('#!/bin/bash\necho "$1" >> invoked\necho "report-$1"\n[[ "$1" != "$FAIL_SUITE" ]]\n')
            runner.chmod(0o755)
            suites = "formats parquet orc kafka delta iceberg"
            for failure in ("", *suites.split()):
                with self.subTest(failure=failure):
                    (root / "invoked").unlink(missing_ok=True)
                    result = subprocess.run(["bash", "-e", "-c", command("Run unchanged upstream suite with StreamFusion")],
                                            cwd=root, env={**os.environ, "SUITES": suites, "FAIL_SUITE": failure},
                                            capture_output=True, text=True)
                    self.assertEqual(bool(failure), result.returncode != 0, result.stderr)
                    self.assertEqual(suites.split(), (root / "invoked").read_text().splitlines())
                    for suite in suites.split():
                        self.assertEqual(f"report-{suite}\n", (root / f"upstream-{suite}.log").read_text())

    def test_runtime_shard_failure_survives_log_capture(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "bin").mkdir()
            runner = root / "bin/flink-suite.sh"
            runner.write_text('#!/bin/bash\necho "audit-$1"\nexit "$AUDIT_STATUS"\n')
            runner.chmod(0o755)
            for status in (0, 17):
                result = subprocess.run(
                    ["bash", "-e", "-c", command("Run unchanged upstream suite with StreamFusion")],
                    cwd=root, env={**os.environ, "SUITES": "runtime", "AUDIT_STATUS": str(status)},
                    capture_output=True)
                self.assertEqual(int(bool(status)), result.returncode, result.stderr)
                self.assertEqual("audit-runtime\n", (root / "upstream-runtime.log").read_text())

    def test_combined_coverage_gate_requires_all_shards_on_each_line(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            tools = root / "dev/flink-suite"
            tools.mkdir(parents=True)
            (tools / "runtime_shards.py").symlink_to(
                WORKFLOW.parents[2] / "dev/flink-suite/runtime_shards.py")
            plan = {"shards": [[name] for name in "ABCD"],
                    "expected_cases": {name: 1 for name in "ABCD"}}
            reports = []
            requirement = {"test": "B#testQuery", "display_name": "testQuery()", "count": 1,
                           "route": "native"}
            for line in ("2.2", "1.18"):
                (tools / f"runtime-route-scope-{line}.json").write_text(json.dumps(
                    {"schema_version": 1, "flink_line": line, "cases": [requirement]}))
                for shard, name in enumerate("ABCD", 1):
                    target = root / f"runtime-coverage/{line}/runtime-coverage-{line}-{shard}"
                    target.mkdir(parents=True)
                    (target / "runtime-shards.json").write_text(json.dumps(plan))
                    report = target / "shard-coverage.json"
                    report.write_text(json.dumps({"plan": plan_digest(plan), "shard": shard,
                                                  "classes": [name], "cases": {name: 1},
                                                  "runtime_routes": [requirement] if name == "B" else []}))
                    reports.append(report)
            script = command("Require every runtime shard and parameterized invocation on both lines")
            self.assertEqual(0, subprocess.run(["bash", "-e", "-c", script], cwd=root,
                                              capture_output=True).returncode)
            for report in reports:
                with self.subTest(missing=report):
                    saved = report.read_text()
                    report.unlink()
                    self.assertNotEqual(0, subprocess.run(["bash", "-e", "-c", script], cwd=root,
                                                         capture_output=True).returncode)
                    report.write_text(saved)
            saved = json.loads(reports[1].read_text())
            reports[1].write_text(json.dumps({**saved, "runtime_routes": []}))
            self.assertNotEqual(0, subprocess.run(["bash", "-e", "-c", script], cwd=root,
                                                 capture_output=True).returncode)

    def test_final_gate_rejects_failed_cancelled_and_unexpected_skipped_jobs(self):
        dependencies = ("plan", "upstream-flink-22", "upstream-flink-118", "legacy-delta-audit")
        for inventory in (False, True):
            for dependency in dependencies:
                for state in ("success", "failure", "cancelled", "skipped"):
                    with self.subTest(inventory=inventory, dependency=dependency, state=state):
                        results = {name: {"result": state if name == dependency else "success"}
                                   for name in dependencies}
                        result = subprocess.run(["bash", "-e", "-c", command("Require every upstream suite to succeed")],
                                                env={**os.environ, "NEEDS_JSON": json.dumps(results),
                                                     "INVENTORY": str(inventory).lower(),
                                                     "DOCS_ONLY": "false"}, capture_output=True)
                        accepted = state == "success" or (inventory and dependency == "legacy-delta-audit" and state == "skipped")
                        self.assertEqual(accepted, result.returncode == 0, result.stderr)


if __name__ == "__main__":
    unittest.main()

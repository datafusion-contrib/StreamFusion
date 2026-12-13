"""Keep the standalone MaxCompute jobs equivalent to the combined suite."""

from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, call, patch

from dev.tools.suites import maxcompute


class MaxComputeSuiteTest(unittest.TestCase):
    def test_cached_digest_and_verified_archive_need_no_pull(self):
        with patch.object(maxcompute, "local_image_id", return_value="cached") as inspect, \
                patch.object(maxcompute.subprocess, "run") as pull:
            maxcompute.prepare_emulator_image(maxcompute.EMULATOR)
            inspect.assert_called_once_with(maxcompute.EMULATOR)
            pull.assert_not_called()
        with patch.object(maxcompute, "local_image_id") as inspect, \
                patch.object(maxcompute.subprocess, "run") as pull:
            maxcompute.prepare_emulator_image(next(iter(maxcompute.EMULATOR_ARCHIVE_IDS)))
            inspect.assert_not_called()
            pull.assert_not_called()

    def test_transport_retry_finishes_before_starting_sql(self):
        endpoint = Mock()
        endpoint.__enter__ = Mock(return_value=Mock(status=200))
        endpoint.__exit__ = Mock(return_value=False)
        sql = Mock(return_value=7)
        results = [subprocess.CompletedProcess([], 1, "", "context deadline exceeded"),
                   subprocess.CompletedProcess([], 0, "", ""),
                   subprocess.CompletedProcess([], 0, "", "")]
        with patch.object(maxcompute, "local_image_id", return_value=None), \
                patch.object(maxcompute.subprocess, "run", side_effect=results) as run, \
                patch.object(maxcompute.subprocess, "check_output",
                             side_effect=["container\n", "127.0.0.1:8080\n"]) as start, \
                patch.object(maxcompute.urllib.request, "urlopen", return_value=endpoint), \
                patch.object(maxcompute.time, "sleep") as sleep:
            self.assertEqual(7, maxcompute.with_emulator(sql))
            self.assertEqual([["docker", "pull", maxcompute.EMULATOR]] * 2,
                             [item.args[0] for item in run.call_args_list[:2]])
            self.assertEqual(["docker", "stop", "container"], run.call_args_list[2].args[0])
            arguments = start.call_args_list[0].args[0]
            self.assertEqual("never", arguments[arguments.index("--pull") + 1])
            sleep.assert_called_once_with(2)
        sql.assert_called_once_with("http://127.0.0.1:8080")

    def test_exhausted_transport_failure_cannot_start_or_pass_sql(self):
        failure = subprocess.CompletedProcess([], 1, "", "Client.Timeout exceeded")
        sql = Mock()
        with patch.object(maxcompute, "local_image_id", return_value=None), \
                patch.object(maxcompute.subprocess, "run", return_value=failure) as run, \
                patch.object(maxcompute.subprocess, "check_output") as start, \
                patch.object(maxcompute.time, "sleep") as sleep:
            with self.assertRaises(subprocess.CalledProcessError):
                maxcompute.with_emulator(sql)
            self.assertEqual(3, run.call_count)
            self.assertEqual([call(2), call(4)], sleep.call_args_list)
            start.assert_not_called()
        sql.assert_not_called()

    def test_permanent_image_error_is_not_retried(self):
        failure = subprocess.CompletedProcess([], 1, "", "manifest unknown")
        with patch.object(maxcompute, "local_image_id", return_value=None), \
                patch.object(maxcompute.subprocess, "run", return_value=failure) as run, \
                patch.object(maxcompute.time, "sleep") as sleep:
            with self.assertRaises(subprocess.CalledProcessError):
                maxcompute.prepare_emulator_image(maxcompute.EMULATOR)
            run.assert_called_once()
            sleep.assert_not_called()

    def test_pull_timeout_is_bounded_without_starting_sql(self):
        with patch.object(maxcompute, "local_image_id", return_value=None), \
                patch.object(maxcompute.subprocess, "run",
                             side_effect=subprocess.TimeoutExpired([], 120)) as run, \
                patch.object(maxcompute.time, "sleep"):
            with self.assertRaises(subprocess.CalledProcessError) as error:
                maxcompute.prepare_emulator_image(maxcompute.EMULATOR)
            self.assertEqual(124, error.exception.returncode)
            self.assertEqual(3, run.call_count)
            self.assertTrue(all(item.kwargs["timeout"] == 120 for item in run.call_args_list))

    def test_sql_failure_is_propagated_once_after_cached_image_setup(self):
        endpoint = Mock()
        endpoint.__enter__ = Mock(return_value=Mock(status=200))
        endpoint.__exit__ = Mock(return_value=False)
        sql = Mock(side_effect=subprocess.CalledProcessError(1, ["mvn", "test"]))
        with patch.object(maxcompute, "local_image_id", return_value="cached"), \
                patch.object(maxcompute.subprocess, "run") as run, \
                patch.object(maxcompute.subprocess, "check_output",
                             side_effect=["container\n", "127.0.0.1:8080\n"]), \
                patch.object(maxcompute.urllib.request, "urlopen", return_value=endpoint), \
                patch.object(maxcompute.time, "sleep") as sleep:
            with self.assertRaises(subprocess.CalledProcessError):
                maxcompute.with_emulator(sql)
            sql.assert_called_once()
            run.assert_called_once_with(["docker", "stop", "container"], cwd=maxcompute.ROOT,
                                        check=True)
            sleep.assert_not_called()

    def test_reads_vendor_reports_with_parameter_names_and_multiplicity(self):
        suite = "EmulatorSqlRoundTripITCase"
        with TemporaryDirectory() as directory:
            reports = Path(directory)
            (reports / f"TEST-org.apache.flink.odps.test.emulator.{suite}.xml").write_text(
                f'<testsuite name="org.apache.flink.odps.test.emulator.{suite}">'
                '<testcase name="roundTrip[arrow/1]"/>'
                '<testcase name="roundTrip[arrow/1]"/>'
                '<testcase name="roundTrip[record/2]"/>'
                '</testsuite>'
            )
            counts, failures = maxcompute.read_invocations(reports, [suite])
        self.assertEqual(
            {(suite, "roundTrip[arrow/1]"): 2, (suite, "roundTrip[record/2]"): 1}, counts
        )
        self.assertEqual([], failures)

    def test_vendor_report_audit_retains_failures_skips_and_missing_classes(self):
        suite = "EmulatorSourceITCase"
        with TemporaryDirectory() as directory:
            reports = Path(directory)
            (reports / f"TEST-org.apache.flink.odps.test.emulator.{suite}.xml").write_text(
                f'<testsuite name="org.apache.flink.odps.test.emulator.{suite}">'
                '<testcase name="failed"><failure/></testcase>'
                '<testcase name="errored"><error/></testcase>'
                '<testcase name="skipped"><skipped/></testcase>'
                '</testsuite>'
            )
            counts, failures = maxcompute.read_invocations(reports, [suite, "AbsentITCase"])
        self.assertEqual(3, sum(counts.values()))
        self.assertEqual(
            [f"{suite}.failed (failure)", f"{suite}.errored (error)",
             f"{suite}.skipped (skipped)", "AbsentITCase (missing)"],
            failures,
        )

    def test_adapter_reports_keep_the_self_owned_namespace(self):
        suite = "MaxComputeSqlIT"
        with TemporaryDirectory() as directory:
            reports = Path(directory)
            (reports / f"TEST-tech.streamfusion.maxcompute.{suite}.xml").write_text(
                f'<testsuite name="tech.streamfusion.maxcompute.{suite}">'
                '<testcase name="roundTrip"/></testsuite>'
            )
            counts, failures = maxcompute.read_invocations(reports, [suite], "tech.streamfusion")
        self.assertEqual({(suite, "roundTrip"): 1}, counts)
        self.assertEqual([], failures)

    def test_modes_keep_upstream_and_adapter_coverage(self):
        for mode, upstream_modes, adapter in (
            ("stock", ("stock",), False),
            ("native-upstream", ("native",), False),
            ("adapter", (), True),
            ("native", ("native",), True),
            ("both", ("stock", "native"), True),
        ):
            with self.subTest(mode=mode), TemporaryDirectory() as directory:
                classes = ["PinnedUpstreamITCase"]
                with (
                    patch("sys.argv", ["maxcompute-suite.py", "--reuse-native", "--mode", mode]),
                    patch.object(maxcompute, "TARGET", Path(directory)),
                    patch.object(maxcompute, "prepare_sources", return_value=classes) as prepare,
                    patch.object(maxcompute, "cached_emulator_image", return_value="digest-pin"),
                    patch.object(maxcompute, "run_suite") as run,
                ):
                    maxcompute.main()
                self.assertEqual(bool(upstream_modes), prepare.called)
                run.assert_called_once_with(
                    False, classes if upstream_modes else [], upstream_modes, "digest-pin",
                    include_adapter=adapter,
                )


if __name__ == "__main__":
    unittest.main()

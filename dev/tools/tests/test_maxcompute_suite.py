"""Keep the standalone MaxCompute jobs equivalent to the combined suite."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from dev.tools.suites import maxcompute


class MaxComputeSuiteTest(unittest.TestCase):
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

"""Keep the standalone MaxCompute jobs equivalent to the combined suite."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from dev.tools.suites import maxcompute


class MaxComputeSuiteTest(unittest.TestCase):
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

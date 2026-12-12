#!/usr/bin/env python3
"""Run the complete pinned MaxCompute SQL emulator suites on Flink 1.18.1."""

import argparse
import hashlib
import json
import re
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
TARGET = ROOT / "streamfusion-maxcompute" / "target"
UPSTREAM = "59ad14262f7461a1f2e6e9474c872d63d293ca91"
# The 214 JUnit leaves of UPSTREAM, including parameter names and multiplicity.
INVOCATION_FINGERPRINT = "13f79aa0481874692526743c44efcdd82a22df8908903ee6eb068f38ac913098"
EMULATOR = (
    "maxcompute/maxcompute-emulator@"
    "sha256:c4f708449e309cdb6900641b7d90097e6c9b2633a943dac382c27683fc3daf5f"
)
# The official v1.2.0 Linux amd64 release archive exports the same image. Docker engines
# can report the image configuration ID or the manifest ID in the archive's OCI index.
EMULATOR_ARCHIVE_SHA256 = "a05bc09ac6ac78693c85e5c39f813edf72e6fee08a74b00ee3d27b0b35389629"
EMULATOR_ARCHIVE_TAG = "maxcompute/maxcompute-emulator:1.2.0"
EMULATOR_ARCHIVE_IDS = {
    "sha256:9fc7fd9bdcfb534ec22cd0806db47e7ae83d58cf273f6599b4a9b12fc79fa701",
    "sha256:ecd1aa5c932641831511506eb10c199f1505d820ac0047ecdb6f2b1b501918d5",
}
EMULATOR_PULL_ATTEMPTS = 3
EMULATOR_PULL_TIMEOUT_SECONDS = 120
TRANSIENT_PULL_FAILURE = re.compile(
    r"timed? out|timeout|context deadline exceeded|connection (?:reset|refused|aborted)|"
    r"temporarily unavailable|no such host|name resolution|toomanyrequests|"
    r"(?:HTTP|status(?: code)?)[^\n]*\b(?:429|500|502|503|504)\b",
    re.IGNORECASE,
)
PACKAGE = "org/apache/flink/odps/test/emulator"
RELOCATED = re.compile(r"(?<![\w.])(?:com\.aliyun\.odps|com\.google\.gson|org\.apache\.arrow)(?=\.)")


def command(arguments):
    subprocess.run(arguments, cwd=ROOT, check=True)


def port_source(name, source):
    source = RELOCATED.sub(r"flink.connector.odps.\g<0>", source.decode())
    if name != "EmulatorWriteHarness.java":
        return source.encode()
    # These cases inject failures at a specific Tunnel endpoint. Keep the released
    # upsert sink for those requests while leaving source acceleration enabled.
    before = "        try {\n            StringBuilder values = new StringBuilder();"
    after = "        } finally {\n            List<Throwable> cleanupFailures = new ArrayList<>();"
    if source.count(before) != 1 or source.count(after) != 1:
        raise SystemExit("Unrecognized MaxCompute Tunnel fault fixture")
    source = source.replace(before, """        boolean tunnelFault = upsert && !writer.equals("modern") && !stage.equals("none");
        String nativeSink = "streamfusion.operator.maxcomputeSink.enabled";
        String savedNativeSink = System.getProperty(nativeSink);
        if (tunnelFault) {
            System.setProperty(nativeSink, "false");
            evidence.put("required_sink_transport", "tunnel");
        }
""" + before)
    source = source.replace(after, """        } finally {
            if (tunnelFault) {
                if (savedNativeSink == null) System.clearProperty(nativeSink);
                else System.setProperty(nativeSink, savedNativeSink);
            }
            List<Throwable> cleanupFailures = new ArrayList<>();""")
    return source.encode()


def prepare_sources():
    destination = TARGET / "upstream-test-sources" / PACKAGE
    destination.mkdir(parents=True, exist_ok=True)
    sources = {}
    archive_url = f"https://codeload.github.com/aliyun/maxcompute-connector-for-apache-flink/tar.gz/{UPSTREAM}"
    with urllib.request.urlopen(archive_url, timeout=30) as response:
        with tarfile.open(fileobj=response, mode="r|gz") as archive:
            for member in archive:
                directory, name = member.name.rsplit("/", 1) if "/" in member.name else ("", member.name)
                if not member.isfile() or not directory.endswith(f"/src/test/java/{PACKAGE}"):
                    continue
                if not name.endswith(".java"):
                    continue
                source = archive.extractfile(member).read()
                prepared = port_source(name, source)
                (destination / name).write_bytes(prepared)
                sources[name] = {
                    "upstream": hashlib.sha256(source).hexdigest(),
                    "prepared": hashlib.sha256(prepared).hexdigest(),
                }
    if not sources or set(sources) != {path.name for path in destination.glob("*.java")}:
        raise SystemExit("MaxCompute upstream test sources are incomplete or stale")
    (TARGET / "upstream-test-manifest.json").write_text(
        json.dumps({"commit": UPSTREAM, "sources": sources}, indent=2, sort_keys=True) + "\n"
    )
    # Match the upstream Maven emulator profile's integration-test class selection.
    return sorted(name[:-5] for name in sources if name.endswith("ITCase.java"))


def read_invocations(path, classes, report_prefix=PACKAGE.replace("/", ".")):
    counts = Counter()
    failed = []
    for report in sorted(path.glob(f"TEST-{report_prefix}.*.xml")):
        root = ET.parse(report).getroot()
        class_name = root.attrib["name"].rsplit(".", 1)[-1]
        if class_name not in classes:
            raise SystemExit(f"Unexpected MaxCompute suite {class_name}")
        for case in root.findall("testcase"):
            name = case.attrib["name"]
            counts[class_name, name] += 1
            for outcome in ("skipped", "failure", "error"):
                if case.find(outcome) is not None:
                    failed.append(f"{class_name}.{name} ({outcome})")
                    break
    missing = set(classes) - {name for name, _ in counts}
    failed.extend(f"{name} (missing)" for name in sorted(missing))
    return counts, failed


def invocation_fingerprint(counts):
    leaves = sorted((suite, case, count) for (suite, case), count in counts.items())
    return hashlib.sha256(json.dumps(leaves, separators=(",", ":")).encode()).hexdigest()


def native_nodes(path):
    result = Counter()
    for report in path.glob("*.json"):
        data = json.loads(report.read_text())
        for job in data.get("jobs", {}).values():
            if job.get("status") != "SUCCEEDED":
                continue
            for node in job.get("graph", {}).get("nodes", []):
                for name in ("NativeMaxComputeSource", "NativeMaxComputeSink"):
                    if name in node.get("name", ""):
                        result[name] += 1
    return result


def verify_upstream_native_jobs(path, invocations):
    source, sink = "NativeMaxComputeSource", "NativeMaxComputeSink"
    conversions = ("ArrowToRowData", "RowDataToArrow")
    columnar_round_trip = ((source, sink), conversions)
    # Streaming Tunnel record packs still need a native read in the INSERT job.
    # The later SELECT aggregate can also contain a native scan.
    record_round_trip = ((source, "Odps sink"), (sink,))
    options_case = "readsOnlySelectedPartitionsWithProjectionAndLimit"
    partition_case = "sqlRoutesRowsToTheirDeclaredPartitions"
    round_trip_case = "flinkSqlReadsTransformsAndWritesAllTypes"
    upsert_suite = "EmulatorUpsertSqlITCase"
    upsert_case = "sqlUpsertReplacesOrPreservesColumnsAndDeletesKeys"
    expected = {
        ("EmulatorSourceSqlOptionsITCase", f"{options_case}[{route}/streaming={mode}]"): (
            (source,), ("RowDataToArrow",)
        )
        for route in ("pruned", "static", "all")
        for mode in ("false", "true")
    }
    expected.update({
        ("EmulatorPartitionSqlITCase", f"{partition_case}[{writer}/{route}]"): (
            (sink,), ("NativeSort", "Sort[") if route == "dynamic" else ()
        )
        for writer in ("record", "cached", "grouped-record", "grouped-cached", "modern")
        for route in ("static", "dynamic")
        if route == "dynamic" or not writer.startswith("grouped")
    })
    expected.update({
        ("EmulatorArraySqlITCase", f"{round_trip_case}[arrow]"): columnar_round_trip,
        ("EmulatorArraySqlITCase", f"{round_trip_case}[modern]"): columnar_round_trip,
        ("EmulatorArraySqlITCase", f"{round_trip_case}[cached]"): columnar_round_trip,
    })
    expected.update({
        ("EmulatorSqlBoundaryITCase", f"{round_trip_case}[{writer}/{split}]"): columnar_round_trip
        for writer in ("arrow", "modern")
        for split in ("ROW_OFFSET", "BYTE_SIZE")
    })
    read_case = "boundedSourceReadsProjectionAndNull"
    expected.update({
        ("EmulatorSourceITCase", f"{read_case}[{layout}/{split}]"): ((source,), ("RowDataToArrow",))
        for layout in ("bigint", "struct", "binary")
        for split in ("ROW_OFFSET", "BYTE_SIZE")
    })
    expected.update({
        (upsert_suite, f"{upsert_case}[{mode}/partial=false]"): (
            (sink,), ("ArrowToRowData",)
        )
        for mode in ("record", "cached", "modern")
    })
    expected.update({
        (upsert_suite, f"{upsert_case}[{mode}/partial=true]"): (
            ("Odps sink",), (sink,)
        )
        for mode in ("record", "cached")
    })
    # The invocation fingerprint verifies the pinned codec/cache matrix separately.
    expected.update({
        (suite, case): columnar_round_trip
        for suite, case in invocations
        if suite == "EmulatorSqlRoundTripITCase"
    })
    # The upstream record and cached cases leave the Arrow option unset.
    arrow_writers = ("record", "arrow", "standalone-record", "standalone-arrow", "cached", "modern")
    record_writers = ("stream-record", "stream-arrow")
    for mode in arrow_writers + record_writers:
        route = columnar_round_trip if mode in arrow_writers else record_round_trip
        for parallelism in (1, 2):
            expected["EmulatorWriteModesITCase", f"{round_trip_case}[{mode}/{parallelism}]"] = route
    verified = set()
    for report in path.glob("*.json"):
        data = json.loads(report.read_text())
        runner = re.search(
            r"\[runner:org\.apache\.flink\.odps\.test\.emulator\.(\w+)\]", data["junit_id"]
        )
        if runner is None or data["junit_status"] != "SUCCESSFUL":
            continue
        case = (runner.group(1), data["display_name"])
        if case not in expected:
            continue
        required, excluded = expected[case]
        for job in data["jobs"].values():
            if job.get("status") != "SUCCEEDED":
                continue
            graph = job.get("graph", {})
            # The streaming upsert processes the mutation and delete after the batch inserts.
            if case[0] == upsert_suite and graph.get("job_type") != "STREAMING":
                continue
            names = [node["name"] for node in graph.get("nodes", [])]
            if (
                all(any(operator in name for name in names) for operator in required)
                and not any(operator in name for operator in excluded for name in names)
            ):
                verified.add(case)
                break
    for suite, invocation in sorted(expected.keys() - verified):
        print(f"Missing expected MaxCompute job graph for {suite}.{invocation}", flush=True)
    print(
        f"Verified MaxCompute job graphs in {len(verified)}/{len(expected)} targeted upstream invocations.",
        flush=True,
    )
    return verified == expected.keys()


def run_adapter_suite(base, path, image):
    suites = (
        "MaxComputeSqlIT", "MaxComputeArrowBuffersTest", "MaxComputeBucketRouterTest",
        "MaxComputeArrowSourceCheckpointIT", "MaxComputeCheckpointManifestTest",
        "MaxComputeCachedCommitCoordinatorTest", "MaxComputeLengthEnforcerTest",
    )
    reports = path / "adapter-reports"
    fixture = path / "adapter-fixtures"
    fixture.mkdir()
    arguments = [
        *base, f"-Dtest={','.join(suites)}",
        f"-Dmaxcompute.test.reports={reports}", f"-Dmaxcompute.test.workdir={fixture}",
        f"-Dsf.extraJvmArgs=-Dfile.encoding=UTF-8 -Duser.timezone=UTC -Djava.io.tmpdir={fixture}",
    ]
    process_failed = False
    try:
        with_emulator(lambda endpoint: command(arguments + [f"-Demulator.endpoint={endpoint}"]), image)
    except subprocess.CalledProcessError:
        process_failed = True
    counts, failed = read_invocations(reports, suites, "tech.streamfusion")
    print(f"Adapter: {sum(counts.values())} invocations, {len(failed)} failures or missing classes.", flush=True)
    for failure in failed:
        print(f"  {failure}", flush=True)
    return not process_failed and not failed


def run_suite(build_native, classes, modes, image, include_adapter):
    profiles = "flink-1.18,maxcompute,maxcompute-upstream" if modes else "flink-1.18,maxcompute"
    base = [
        "mvn", "-B", "-ntp", f"-P{profiles}", "-pl", "streamfusion-maxcompute", "-am",
        "test", "-Dsurefire.failIfNoSpecifiedTests=false", "-Dsf.testForks=1",
    ]
    if not build_native:
        base.append("-Dnative.build.skip=true")
    upstream_selection = ",".join(classes)
    results = {}
    incomplete = False
    with tempfile.TemporaryDirectory(prefix="maxcompute-sql-runs-", dir=TARGET) as directory:
        path = Path(directory)
        if "native" in modes:
            agent_dir = path / "agent"
            command([
                "mvn", "-B", "-ntp", "-f", "dev/flink-suite/agent/pom.xml", "package", "-DskipTests",
                "-Dmaven.compiler.source=17", "-Dmaven.compiler.target=17",
                f"-Dsuite.agent.output={agent_dir}",
            ])
            agent = agent_dir / "streamfusion-flink-suite-agent-1.0-SNAPSHOT.jar"
        for mode in modes:
            reports = path / mode
            jvm_arguments = "-Dfile.encoding=UTF-8 -Duser.timezone=UTC"
            fixture = path / f"{mode}-fixtures"
            fixture.mkdir()
            jvm_arguments += f" -Djava.io.tmpdir={fixture}"
            if mode == "native":
                jvm_arguments += (
                    f" -javaagent:{agent} -Dstreamfusion.flink-suite.flink-line=1.18"
                    f" -Dstreamfusion.flink-suite.native-reports={path / 'native-reports'}"
                    f" -Dstreamfusion.flink-suite.sql-inventory={path / 'sql-inventory'}"
                )
            try:
                with_emulator(
                    lambda endpoint: command(base + [
                        f"-Dtest={upstream_selection}", f"-Demulator.endpoint={endpoint}",
                        f"-Dmaxcompute.test.reports={reports}", f"-Dmaxcompute.test.workdir={fixture}",
                        f"-Dsf.extraJvmArgs={jvm_arguments}",
                    ]),
                    image,
                )
            except subprocess.CalledProcessError:
                incomplete = True
            counts, failed = read_invocations(reports, classes)
            results[mode] = counts
            print(f"{mode}: {sum(counts.values())} upstream invocations, {len(failed)} failures or missing classes.", flush=True)
            for failure in failed:
                print(f"  {failure}", flush=True)
            incomplete |= bool(failed)
            fingerprint = invocation_fingerprint(counts)
            if fingerprint != INVOCATION_FINGERPRINT:
                print(
                    f"{mode}: MaxCompute invocation identities differ from the pinned "
                    f"214-case upstream suite (observed {fingerprint}).",
                    flush=True,
                )
                incomplete = True
        if len(results) == 2 and results["stock"] != results["native"]:
            print("Stock and StreamFusion did not run the same MaxCompute invocations.", flush=True)
            incomplete = True
        if "native" in modes:
            nodes = native_nodes(path / "sql-inventory")
            print(f"Native MaxCompute nodes in successful submitted jobs: {dict(nodes)}.", flush=True)
            incomplete |= not all(nodes[name] > 0 for name in ("NativeMaxComputeSource", "NativeMaxComputeSink"))
            incomplete |= not verify_upstream_native_jobs(path / "sql-inventory", results["native"])
        if include_adapter:
            # Adapter SQL tests select their own planner for each parity run.
            adapter_base = base + ["-Dnative.build.skip=true"] if modes and build_native else base
            incomplete |= not run_adapter_suite(adapter_base, path, image)
    if incomplete:
        raise SystemExit("MaxCompute SQL verification did not pass.")


def local_image_id(reference):
    result = subprocess.run(
        ["docker", "image", "inspect", "--format", "{{.Id}}", reference],
        capture_output=True, text=True, check=False,
    )
    return result.stdout.strip() if result.returncode == 0 else None


def cached_emulator_image():
    for reference in sorted(EMULATOR_ARCHIVE_IDS):
        image = local_image_id(reference)
        if image in EMULATOR_ARCHIVE_IDS:
            print(f"Using locally cached pinned MaxCompute emulator image {image}.", flush=True)
            return image
    return EMULATOR


def load_emulator_archive(path):
    with path.open("rb") as archive:
        checksum = hashlib.sha256()
        for chunk in iter(lambda: archive.read(1024 * 1024), b""):
            checksum.update(chunk)
        if checksum.hexdigest() != EMULATOR_ARCHIVE_SHA256:
            raise SystemExit(f"{path} does not match the pinned MaxCompute emulator release archive")
        image = local_image_id(EMULATOR_ARCHIVE_TAG)
        if image is None:
            archive.seek(0)
            subprocess.run(["docker", "image", "load"], stdin=archive, check=True)
            image = local_image_id(EMULATOR_ARCHIVE_TAG)
        if image not in EMULATOR_ARCHIVE_IDS:
            raise SystemExit(f"{EMULATOR_ARCHIVE_TAG} does not resolve to the pinned release image")
    print(f"Verified MaxCompute emulator release archive. Using {image}.", flush=True)
    return image


def prepare_emulator_image(image):
    if image != EMULATOR or local_image_id(image) is not None:
        return
    arguments = ["docker", "pull", image]
    for attempt in range(EMULATOR_PULL_ATTEMPTS):
        try:
            result = subprocess.run(
                arguments, capture_output=True, text=True, timeout=EMULATOR_PULL_TIMEOUT_SECONDS,
            )
            if result.returncode == 0:
                return
            status, error = result.returncode, result.stderr or result.stdout
        except subprocess.TimeoutExpired:
            status, error = 124, f"Image pull timed out after {EMULATOR_PULL_TIMEOUT_SECONDS} seconds"
        print(f"MaxCompute emulator image pull failed (attempt {attempt + 1}/"
              f"{EMULATOR_PULL_ATTEMPTS}): {error[-4000:]}", file=sys.stderr, flush=True)
        if attempt == EMULATOR_PULL_ATTEMPTS - 1 or not TRANSIENT_PULL_FAILURE.search(error):
            raise subprocess.CalledProcessError(status, arguments, stderr=error)
        time.sleep(2 ** (attempt + 1))


def with_emulator(run, image=EMULATOR):
    prepare_emulator_image(image)
    container = subprocess.check_output(
        [
            "docker", "run", "--rm", "-d", "--platform", "linux/amd64",
            "--pull", "never",
            "-p", "127.0.0.1::8080", image, "--listen", "0.0.0.0:8080",
            "--max-sessions", "4096", "--test-mode", "--test-network",
        ],
        text=True,
    ).strip()
    try:
        endpoint = "http://" + subprocess.check_output(
            ["docker", "port", container, "8080/tcp"], text=True
        ).strip()
        for _ in range(60):
            try:
                with urllib.request.urlopen(endpoint + "/readyz", timeout=2) as response:
                    if response.status == 200:
                        break
            except OSError:
                pass
            time.sleep(1)
        else:
            raise SystemExit("MaxCompute emulator did not become ready")
        return run(endpoint)
    finally:
        command(["docker", "stop", container])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prepare-only", action="store_true")
    parser.add_argument("--reuse-native", action="store_true")
    parser.add_argument(
        "--mode", choices=("stock", "native", "native-upstream", "adapter", "both"), default="both",
        help="choose an upstream mode, the adapter suite, or both engines and the adapter suite",
    )
    parser.add_argument(
        "--emulator-archive", type=Path, metavar="PATH",
        help="use the official pinned MaxCompute emulator release archive on disk",
    )
    args = parser.parse_args()
    image = EMULATOR
    if not args.prepare_only:
        image = (
            load_emulator_archive(args.emulator_archive)
            if args.emulator_archive
            else cached_emulator_image()
        )
    modes = {
        "stock": ("stock",),
        "native": ("native",),
        "native-upstream": ("native",),
        "adapter": (),
        "both": ("stock", "native"),
    }[args.mode]
    if modes or args.prepare_only:
        classes = prepare_sources()
        print(f"Prepared {len(classes)} upstream MaxCompute integration test classes.", flush=True)
    else:
        classes = []
        TARGET.mkdir(parents=True, exist_ok=True)
    if not args.prepare_only:
        run_suite(
            not args.reuse_native, classes, modes, image,
            include_adapter=args.mode in ("native", "adapter", "both"),
        )


if __name__ == "__main__":
    main()

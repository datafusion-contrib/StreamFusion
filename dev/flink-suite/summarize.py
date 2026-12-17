#!/usr/bin/env python3
"""Summarize Flink Surefire XML reports after an upstream StreamFusion run."""

from __future__ import annotations

import argparse
import base64
from collections import Counter
import json
import os
import pathlib
import re
import sys
import tempfile
import xml.etree.ElementTree as ET


CONTRACT_FILE = (
    pathlib.Path(__file__).parent / "agent/src/main/resources/native-execution.tsv"
)


def execution_contracts(
    path: pathlib.Path = CONTRACT_FILE,
) -> dict[str, dict[str, str]]:
    contracts = {}
    for line in path.read_text().splitlines():
        if not line.strip() or line.startswith("#"):
            continue
        fields = line.split("\t")
        if (
            len(fields) != 3
            or not re.fullmatch(r"[\w.$]+#[\w$]+(?:\([\w.$, ]*\)\[\d+\])?", fields[0])
            or not re.fullmatch(r"\*|\w+=\w+(?:&\w+=\w+)*", fields[1])
            or not re.fullmatch(r"\w+(?:[+|]\w+)*|!.+|@restore:\w+|@resume:\w+(?:&&\w+(?:[+|]\w+)*)?|@elided:(?:TemporalSort|IntervalJoin)", fields[2])
            or fields[2].startswith("!@") and not re.fullmatch(r"!@\w+:.+", fields[2])
        ):
            raise ValueError(f"Invalid native execution contract: {line}")
        if fields[2] == "@elided:TemporalSort" and (
            fields[0] != "org.apache.flink.table.planner.plan.nodes.exec.stream.TemporalSortRestoreTest#testRestore"
            or fields[1] != "program=temporal_sort_proctime"
        ):
            raise ValueError("Elided sort proof is restricted to the unchanged PROCTIME fixture")
        if fields[2] == "@elided:IntervalJoin" and (
            fields[0] != "org.apache.flink.table.planner.plan.nodes.exec.stream.IntervalJoinRestoreTest#testRestore"
            or fields[1] != "program=interval_join_negative_interval"
        ):
            raise ValueError("Elided interval proof is restricted to the unchanged negative-interval fixture")
        if "&&" in fields[2]:
            clauses = fields[2].split("&&")
            if not fields[2].startswith(("!@", "@resume:")) or len(clauses) != 2 or not re.fullmatch(r"\w+(?:[+|]\w+)*", clauses[1]):
                raise ValueError(f"Invalid stock state-owner contract: {line}")
        variants = contracts.setdefault(fields[0], {})
        if fields[1] in variants:
            raise ValueError(f"Duplicate native execution contract: {line}")
        variants[fields[1]] = fields[2]
    if not contracts:
        raise ValueError("No native execution contracts")
    return contracts


def valid_elided_sort_graph(graph, interval=False):
    if not isinstance(graph, dict) or set(graph) != {"nodes"}:
        return False
    nodes = graph["nodes"]
    if not isinstance(nodes, list) or len(nodes) < 2:
        return False
    indexed = {}
    for node in nodes:
        if not isinstance(node, dict) or set(node) != {"id", "operator", "inputs", "outputs"}:
            return False
        if (type(node["id"]) is not int or node["id"] in indexed
            or not isinstance(node["operator"], str) or not node["operator"].strip()
            or "SortOperator" in node["operator"]
            or interval and ("Join" in node["operator"] or "CoProcess" in node["operator"])):
            return False
        if any(not isinstance(node[field], list) or any(type(value) is not int for value in node[field])
               for field in ("inputs", "outputs")):
            return False
        indexed[node["id"]] = node
    for ident, node in indexed.items():
        if any(source not in indexed or ident not in indexed[source]["outputs"] for source in node["inputs"]):
            return False
        if any(target not in indexed or ident not in indexed[target]["inputs"] for target in node["outputs"]):
            return False
    outgoing = Counter((ident, target) for ident, node in indexed.items() for target in node["outputs"])
    incoming = Counter((source, ident) for ident, node in indexed.items() for source in node["inputs"])
    if incoming != outgoing:
        return False
    degrees = {ident: len(node["inputs"]) for ident, node in indexed.items()}
    ready = [ident for ident, degree in degrees.items() if degree == 0]
    visited = 0
    while ready:
        ident = ready.pop()
        visited += 1
        for target in indexed[ident]["outputs"]:
            degrees[target] -= 1
            if degrees[target] == 0:
                ready.append(target)
    return (visited == len(indexed) and any(not node["inputs"] for node in nodes)
            and any(not node["outputs"] for node in nodes) and any(node["outputs"] for node in nodes))


def check_execution(
    directory: pathlib.Path | None,
    executed: Counter,
    contracts: dict[str, dict[str, str]],
    observations: list[dict] | None = None,
) -> tuple[int, int, list[str]]:
    observed = Counter()
    problems = []
    proved = 0
    fallback = 0
    for path in sorted(directory.glob("*.tsv")) if directory else []:
        try:
            fields = path.read_text().rstrip("\n").split("\t")
            if (
                len(fields) not in (4, 5, 6, 7)
                or fields[0] not in contracts
                or fields[1] not in contracts[fields[0]]
            ):
                raise ValueError("unknown test or malformed record")
            test, variant, raw_counts, raw_reasons = fields[:4]
            reasons = base64.b64decode(raw_reasons, validate=True).decode().splitlines()
            def parse_counts(raw):
                counts = {}
                for item in raw.split(",") if raw else []:
                    if not re.fullmatch(r"\w+=\d+", item):
                        raise ValueError(f"invalid operator count: {item}")
                    operator, count = item.split("=")
                    if operator in counts:
                        raise ValueError(f"duplicate operator count: {operator}")
                    counts[operator] = int(count)
                return counts
            counts = parse_counts(raw_counts)
            restored = parse_counts(fields[4]) if len(fields) >= 5 else {}
            stock = parse_counts(fields[5]) if len(fields) >= 6 else {}
            if any(name.startswith("Stock") for name in counts):
                raise ValueError("stock state-owner work cannot be reported as native input")
            if any(name not in ("StockSessionTableFunction", "StockSessionWindowAggregate", "StockTemporalSort", "StockWindowJoin", "StockOverAggregate") for name in stock):
                raise ValueError("unknown stock state-owner witness")
            def work_satisfied(expression):
                return any(all((stock if operator.startswith("Stock") else counts).get(operator, 0) > 0
                    for operator in route.split("+")) for route in expression.split("|"))
            observed[test] += 1
            contract = contracts[test][variant]
            matched = False
            graph_evidence = None
            if len(fields) == 7:
                if not contract.startswith("@elided:"):
                    raise ValueError("unexpected submitted graph evidence")
                graph_evidence = json.loads(base64.b64decode(fields[6], validate=True).decode())
            if contract.startswith("@elided:"):
                interval = contract == "@elided:IntervalJoin"
                expected_test = ("IntervalJoinRestoreTest" if interval else "TemporalSortRestoreTest")
                expected_variant = "program=interval_join_negative_interval" if interval else "program=temporal_sort_proctime"
                valid = (contract in ("@elided:IntervalJoin", "@elided:TemporalSort")
                    and test == "org.apache.flink.table.planner.plan.nodes.exec.stream." + expected_test + "#testRestore"
                    and variant == expected_variant
                    and (not interval or counts.get("NativeCalcOperator", 0) > 0)
                    and not stock and not restored and not reasons
                    and set(counts) <= {"NativeCalcOperator"}
                    and isinstance(graph_evidence, dict)
                    and set(graph_evidence) == {"submitted_graphs", "native_opened", "native_imports"}
                    and isinstance(graph_evidence["submitted_graphs"], dict)
                    and bool(graph_evidence["submitted_graphs"])
                    and all(isinstance(job, str) and bool(job) and valid_elided_sort_graph(graph, interval)
                            for job, graph in graph_evidence["submitted_graphs"].items())
                    and isinstance(graph_evidence["native_opened"], list)
                    and all(name == "NativeCalcOperator" for name in graph_evidence["native_opened"])
                    and graph_evidence["native_imports"] == {})
                matched = bool(valid)
                if not matched:
                    problems.append(f"{test} [{variant}]: missing complete submitted graph without elided operator/state work")
            elif contract.startswith("@restore:"):
                operator = contract.removeprefix("@restore:")
                if not counts and not stock and not reasons and restored.get(operator, 0) > 0:
                    proved += 1
                    matched = True
                else:
                    problems.append(f"{test} [{variant}]: missing native canonical import; observed {restored}")
            elif contract.startswith("@resume:"):
                operator, separator, required = contract.removeprefix("@resume:").partition("&&")
                if counts.get(operator, 0) > 0 and restored.get(operator, 0) > 0 and not stock and not reasons and (not separator or work_satisfied(required)):
                    proved += 1
                    matched = True
                else:
                    problems.append(f"{test} [{variant}]: missing native canonical import and new input for {operator}")
            elif contract.startswith("!@"):
                base_contract, separator, required = contract.partition("&&")
                operator, reason = base_contract[2:].split(":", 1)
                if counts.get(operator, 0) == 0 and restored.get(operator, 0) == 0 and reason in reasons and (not separator or work_satisfied(required)):
                    fallback += 1
                    matched = True
                else:
                    problems.append(
                        f"{test} [{variant}]: expected {operator} fallback with reason {reason}"
                    )
            elif contract.startswith("!"):
                if not counts and not restored and contract[1:] in reasons:
                    fallback += 1
                    matched = True
                else:
                    problems.append(
                        f"{test} [{variant}]: expected full fallback with reason {contract[1:]}"
                    )
            elif work_satisfied(contract):
                proved += 1
                matched = True
            else:
                problems.append(
                    f"{test}: missing native execution; observed {counts} ({path.name})"
                )
            if observations is not None:
                native_work = any(count > 0 for count in counts.values())
                route = (
                    "interval_elided" if contract == "@elided:IntervalJoin" and matched else
                    "ordering_elided" if contract == "@elided:TemporalSort" and matched else
                    "mixed" if native_work and (reasons or stock) else
                    "native" if native_work else
                    "native_restore" if contract.startswith("@restore:") and matched else
                    "full_fallback" if reasons else "unclassified"
                )
                observations.append({
                    "test": test,
                    "variant": variant,
                    "evidence_file": path.name,
                    "native_input_rows": counts,
                    "native_canonical_import_rows": restored,
                    "stock_state_owner_rows": stock,
                    "fallback_reasons": reasons,
                    "observed_route": route,
                    "submitted_graph_evidence": graph_evidence,
                    "expected_contract": contract,
                    "contract_satisfied": matched,
                })
        except (OSError, ValueError) as exc:
            problems.append(f"{path}: invalid native execution evidence: {exc}")
    for test in sorted(executed.keys() | observed.keys()):
        if executed[test] != observed[test]:
            problems.append(
                f"{test}: {executed[test]} executed invocations but {observed[test]} native evidence records"
            )
    return proved, fallback, problems


def process_result(status: int, evidence: pathlib.Path | None, expected_only: bool) -> int:
    if evidence is None:
        return status
    try:
        result = evidence.read_text().strip()
    except OSError as exc:
        print(f"Missing Maven session result: {exc}")
        return status or 1
    prefix = "streamfusion-maven-result-v1\t"
    if status == 0 and result == prefix + "success":
        return 0
    if status == 1 and expected_only and result == prefix + "test-failures":
        print("Maven failed only for explicitly allowed upstream test assertions.")
        return 0
    print(f"Maven/process failure: exit {status}, session result {result!r}")
    return status or 1


def write_audit(path: pathlib.Path | None, audit: dict) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as output:
            temporary = pathlib.Path(output.name)
            json.dump(audit, output, indent=2, sort_keys=True)
            output.write("\n")
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def empty_audit() -> dict:
    return {
        "schema_version": 1,
        "status": "failed",
        "scope": {
            "contract_source": "dev/flink-suite/agent/src/main/resources/native-execution.tsv",
            "evidence_granularity": "test_method_and_contract_variant",
            "outside_contract_scope": "unclassified",
        },
        "summary": {},
        "testcases": [],
        "execution_evidence": [],
        "validation_problems": [],
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("reports", type=pathlib.Path)
    parser.add_argument("--xfail", action="append", default=[])
    parser.add_argument("--native-reports", type=pathlib.Path)
    parser.add_argument("--contracts", type=pathlib.Path, default=CONTRACT_FILE)
    parser.add_argument("--require-all-contracts", action="store_true")
    parser.add_argument("--require-contract-prefix", action="append", default=[])
    parser.add_argument("--require-contract-classes", type=pathlib.Path)
    parser.add_argument("--require-test", action="append", default=[])
    parser.add_argument("--require-test-class", action="append", default=[])
    parser.add_argument("--require-test-method", action="append", default=[])
    parser.add_argument("--process-exit", type=int, default=0)
    parser.add_argument("--maven-result", type=pathlib.Path)
    parser.add_argument("--audit-output", type=pathlib.Path)
    parser.add_argument("--sql-inventory", type=pathlib.Path)
    parser.add_argument("--flink-line", choices=("2.2", "1.18"))
    parser.add_argument("--require-runtime-route-prefix", action="append", default=[])
    parser.add_argument("--runtime-route-scope", type=pathlib.Path)
    args = parser.parse_args()

    audit = empty_audit()
    files = sorted(args.reports.rglob("TEST-*.xml"))
    if not files:
        print("No Surefire XML reports found.")
        audit["validation_problems"].append("No Surefire XML reports found.")
        audit["summary"] = {"reports_found": 0, "tests": 0, "executed": 0}
        write_audit(args.audit_output, audit)
        return args.process_exit or 2

    tests = failures = errors = skipped = 0
    problems: list[tuple[str, str, str, str]] = []
    expected: list[tuple[str, str, str, str]] = []
    malformed: list[tuple[pathlib.Path, str]] = []
    contracts = execution_contracts(args.contracts)
    executed = Counter()
    executed_tests = Counter()
    executed_methods = Counter()
    executed_classes = Counter()

    for report in files:
        try:
            suite = ET.parse(report).getroot()
            if suite.tag != "testsuite":
                raise ValueError("expected a Surefire testsuite root")
            totals = [int(suite.attrib.get(name, 0)) for name in ("tests", "failures", "errors", "skipped")]
            cases = suite.findall("testcase")
            observed = [len(cases)] + [sum(case.find(kind) is not None for case in cases)
                                      for kind in ("failure", "error", "skipped")]
            if totals != observed or any(value < 0 for value in totals):
                raise ValueError(f"test counts {totals} disagree with test cases {observed}")
        except (ET.ParseError, OSError, ValueError) as exc:
            malformed.append((report, str(exc)))
            continue

        tests += int(suite.attrib.get("tests", 0))
        failures += int(suite.attrib.get("failures", 0))
        errors += int(suite.attrib.get("errors", 0))
        skipped += int(suite.attrib.get("skipped", 0))
        for case_index, case in enumerate(suite.findall("testcase")):
            suite_name = suite.attrib.get("name", "unknown")
            class_name = case.attrib.get("classname", suite_name)
            # Surefire 3.0.0-M5 emits simple class names for JUnit 4 parameterized tests.
            if "." not in class_name and suite_name.endswith("." + class_name):
                class_name = suite_name
            case_key = (
                class_name
                + "#"
                + case.attrib.get("name", "unknown")
            )
            outcome = next(
                (kind for kind in ("skipped", "failure", "error") if case.find(kind) is not None),
                "passed",
            )
            method_key = case_key.split("(", 1)[0].split("[", 1)[0]
            contract_test = case_key if case_key in contracts else method_key if method_key in contracts else None
            audit["testcases"].append({
                "test": case_key,
                "report": str(report.relative_to(args.reports)),
                "case_index": case_index,
                "outcome": outcome,
                "contracted": contract_test is not None,
                "contract_test": contract_test,
                "expected_failure": outcome == "failure" and case_key in args.xfail,
            })
            if case.find("skipped") is None:
                executed_tests[case_key] += 1
                executed_methods[case_key.split("(", 1)[0].split("[", 1)[0]] += 1
                executed_classes[class_name] += 1
                if contract_test is not None:
                    executed[contract_test] += 1
            problem = case.find("failure")
            kind = "failure"
            if problem is None:
                problem = case.find("error")
                kind = "error"
            if problem is None:
                continue
            detail = (problem.attrib.get("message") or problem.text or "").strip()
            detail = " ".join(detail.split())[:800]
            item = (
                class_name,
                case.attrib.get("name", "unknown"),
                kind,
                detail,
            )
            key = f"{item[0]}#{item[1]}"
            (expected if key in args.xfail and kind == "failure" else problems).append(item)

    expected_failures = sum(kind == "failure" for _, _, kind, _ in expected)
    expected_errors = sum(kind == "error" for _, _, kind, _ in expected)
    unexpected_failures = failures - expected_failures
    unexpected_errors = errors - expected_errors
    proved, fallback, execution_problems = check_execution(
        args.native_reports, executed, contracts, audit["execution_evidence"]
    )
    if args.sql_inventory:
        try:
            if not args.flink_line:
                raise ValueError("--sql-inventory requires --flink-line")
            import execution_inventory
            execution_inventory.attach(audit, args.reports, args.sql_inventory, args.flink_line)
        except (ValueError, KeyError, TypeError, OSError, ET.ParseError) as failure:
            execution_problems.append(f"Invalid invocation execution join: {failure}")
    classes = (set(args.require_contract_classes.read_text().splitlines())
               if args.require_contract_classes else None)
    audit["scope"]["required_runtime_route_prefixes"] = args.require_runtime_route_prefix
    if args.runtime_route_scope:
        try:
            if not args.sql_inventory:
                raise ValueError("--runtime-route-scope requires --sql-inventory")
            import execution_scope
            execution_problems.extend(execution_scope.validate(
                audit, args.runtime_route_scope, args.flink_line, classes))
        except (ValueError, TypeError, OSError) as failure:
            execution_problems.append(f"Invalid runtime route scope: {failure}")
    for prefix in args.require_runtime_route_prefix:
        selected = [case for case in audit["testcases"] if case["test"].startswith(prefix)]
        if not prefix or not selected:
            execution_problems.append(f"No testcases match required runtime route prefix {prefix!r}")
        for case in selected:
            if case.get("runtime_route", "unclassified") == "unclassified":
                gap = case.get("runtime_route_gap")
                detail = f" ({gap})" if gap else ""
                execution_problems.append(f"{case['test']}: required runtime route is unclassified{detail}")
    required = set(contracts) if args.require_all_contracts else set()
    if classes is not None:
        required.update(test for test in contracts if test.split("#", 1)[0] in classes)
    for prefix in args.require_contract_prefix:
        matching = {test for test in contracts if test.startswith(prefix)}
        if not matching:
            execution_problems.append(f"No execution contracts match required prefix {prefix}")
        required.update(matching)
    execution_problems.extend(
        f"{test}: contracted test did not execute"
        for test in sorted(required)
        if not executed[test]
    )
    execution_problems.extend(
        f"{test}: required test did not execute"
        for test in args.require_test
        if not executed_tests[test]
    )

    execution_problems.extend(
        f"{test}: required test method did not execute"
        for test in args.require_test_method
        if not executed_methods[test]
    )

    execution_problems.extend(
        f"{class_name}: required test class did not execute"
        for class_name in args.require_test_class
        if not executed_classes[class_name]
    )

    print("# StreamFusion upstream Flink suite")
    print()
    print(f"- Reports: {len(files)}")
    print(f"- Tests: {tests}")
    print(f"- Passed: {tests - failures - errors - skipped}")
    print(f"- Failures: {unexpected_failures}")
    print(f"- Errors: {unexpected_errors}")
    print(f"- Expected upstream failures: {len(expected)}")
    print(f"- Skipped: {skipped}")
    print(
        f"- Execution contracts: {sum(executed.values())} invocations, {proved} native, {fallback} expected fallback, "
        f"{sum(record['contract_satisfied'] and record['observed_route'] == 'ordering_elided' for record in audit['execution_evidence'])} ordering elided, "
        f"{sum(record['contract_satisfied'] and record['observed_route'] == 'interval_elided' for record in audit['execution_evidence'])} interval elided"
    )

    if malformed:
        print(f"- Malformed reports: {len(malformed)}")

    if problems:
        print()
        print("## Issues")
        for class_name, test_name, kind, detail in problems:
            print()
            print(f"- `{class_name}#{test_name}` ({kind})")
            if detail:
                print(f"  - {detail}")

    if malformed:
        print()
        print("## Malformed reports")
        for report, detail in malformed:
            print(f"- `{report}`: {detail}")

    if expected:
        print()
        print("## Expected upstream failures")
        for class_name, test_name, kind, detail in expected:
            print(f"- `{class_name}#{test_name}` ({kind})")
            if detail:
                print(f"  - {detail}")

    if execution_problems:
        print()
        print("## Native execution contract failures")
        for problem in execution_problems:
            print(f"- {problem}")

    summary_failed = bool(
        unexpected_failures or unexpected_errors or malformed or execution_problems
    )
    status = process_result(
        args.process_exit, args.maven_result, bool(expected) and not summary_failed
    )
    result = status or int(summary_failed)
    valid_routes = Counter(
        record["observed_route"] for record in audit["execution_evidence"]
        if record["contract_satisfied"]
    )
    audit["status"] = "failed" if result else "passed"
    audit["summary"] = {
        "reports_found": len(files),
        "reports_parsed": len(files) - len(malformed),
        "tests": tests,
        "executed": sum(executed_tests.values()),
        "passed": tests - failures - errors - skipped,
        "failures": failures,
        "errors": errors,
        "skipped": skipped,
        "expected_failures": len(expected),
        "contracted_executed": sum(executed.values()),
        "unclassified_outside_contract_scope": sum(executed_tests.values()) - sum(executed.values()),
        "evidence_records": len(audit["execution_evidence"]),
        "satisfied_evidence_records_by_route": dict(sorted(valid_routes.items())),
        "testcases_by_runtime_route": dict(sorted(Counter(
            case.get("runtime_route", "unclassified") for case in audit["testcases"]
        ).items())),
        "testcases_by_runtime_route_gap": dict(sorted(Counter(
            case["runtime_route_gap"] for case in audit["testcases"] if case.get("runtime_route_gap")
        ).items())),
        "process_exit": args.process_exit,
        "result_exit": result,
    }
    audit["validation_problems"] = [
        *execution_problems,
        *(f"{report.relative_to(args.reports)}: {detail}" for report, detail in malformed),
        *(f"{name}#{test}: {kind}: {detail}" for name, test, kind, detail in problems),
    ]
    if status:
        audit["validation_problems"].append(f"Maven/process validation failed with exit {status}")
    write_audit(args.audit_output, audit)
    return result


if __name__ == "__main__":
    sys.exit(main())

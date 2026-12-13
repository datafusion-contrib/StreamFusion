"""Join validated execution witnesses through the inventory's exact JUnit identities."""
from pathlib import Path

import execution_routes

import sql_inventory


def validate_generated_calc_rows(row, jobs):
    unattributed = row['unattributed_generated_calc_rows']
    unmatched = row['unmatched_generated_calc_rows']
    if type(unattributed) is not int or unattributed < 0 or not isinstance(unmatched, dict):
        raise ValueError('Invalid generated Calc row observations')
    if any(not isinstance(job, str) or not job or job in jobs
           or type(rows) is not int or rows <= 0 for job, rows in unmatched.items()):
        raise ValueError('Invalid unmatched generated Calc row observations')
    counts = (result['generated_calc_rows'] for result in jobs.values()
              if 'generated_calc_rows' in result)
    if any(type(rows) is not int or rows <= 0 for rows in counts):
        raise ValueError('Invalid job-generated Calc row observations')


def attach(audit: dict, reports: Path, inventory: Path, line: str) -> None:
    rows = sql_inventory.collect(reports, inventory, line)
    cases = {(case['report'], case['case_index']): case for case in audit['testcases']}
    witnesses = {record['evidence_file']: record for record in audit['execution_evidence']}
    used = set()
    bindings = []
    if len(rows) != len(cases):
        raise ValueError('Inventory and execution audit have different testcase denominators')
    for row in rows:
        case = cases.get((row['report'], row['case_index']))
        if case is None or case['test'] != row['test_class'] + '#' + row['test_name']:
            raise ValueError('Inventory testcase identity does not match execution audit')
        jobs = row.get('jobs')
        if jobs is not None and (not isinstance(jobs, dict) or any(
                not isinstance(job, str) or not job or not isinstance(result, dict)
                or result.get('status') not in ('SUBMITTED', 'SUCCEEDED', 'RESULT_FAILED', 'UNAVAILABLE')
                for job, result in jobs.items())):
            raise ValueError(f"{case['test']}: invalid job-result observations")
        validate_generated_calc_rows(row, jobs or {})
        work = row['native_work']
        links = row['execution_contracts']
        if row['outcome'] == 'skipped' and not row['invocation_id']:
            work, links = {}, []
        execution_routes.work_counts(work)
        partition_valid = execution_routes.validate_partition(row)
        if not isinstance(links, list):
            raise ValueError(f"{case['test']}: missing execution-contract links")
        required = int(case['contracted'] and case['outcome'] != 'skipped')
        if len(links) != required:
            raise ValueError(f"{case['test']}: expected {required} exact contract links, got {len(links)}")
        bound = []
        for link in links:
            if not isinstance(link, dict) or not isinstance(link.get('record_id'), str):
                raise ValueError('Invalid contract witness link')
            filename = link['record_id'] + '.tsv'
            witness = witnesses.get(filename)
            if filename in used or witness is None:
                raise ValueError(f'Duplicate or missing linked witness: {filename}')
            if link.get('test') != case['contract_test'] or any(
                    link.get(key) != witness[key] for key in ('test', 'variant')):
                raise ValueError(f'Witness test or fixture variant mismatch: {filename}')
            if any(count > work.get(operator, 0)
                   for operator, count in witness['native_input_rows'].items()):
                raise ValueError(f'Witness exceeds invocation work: {filename}')
            used.add(filename)
            bound.append(witness)
        bindings.append((case, row, work, bound, partition_valid))
    if used != set(witnesses):
        raise ValueError(f'{len(set(witnesses) - used)} execution witnesses lack exact invocation links')
    # Do not mark a partial join as exact when a later record fails validation.
    for case, row, work, bound, partition_valid in bindings:
        job_observations = {
            job: execution_routes.observe_job_route(result, row)
            for job, result in (row.get('jobs') or {}).items()
        } if partition_valid else {}
        job_routes = {job: route for job, (route, _) in job_observations.items()}
        job_route_gaps = {job: reason for job, (_, reason) in job_observations.items() if reason}
        invocation_route, route_gap = execution_routes.classify_invocation(row, partition_valid, job_routes)
        fallback_reasons = {}
        for job, route in job_routes.items():
            if route in ('full_fallback', 'mixed'):
                reasons = execution_routes.linked_fallback_reasons(
                    row, row['jobs'][job], allow_native=route == 'mixed')
                if reasons:
                    fallback_reasons[job] = reasons
        case.update(invocation_id=row['invocation_id'], junit_id=row['junit_id'],
                    display_name=row['display_name'],
                    execution_contract_variant=bound[0]['variant'] if len(bound) == 1 else None,
                    native_input_rows=work, jobs=row.get('jobs'),
                    translation_details=row.get('translation_details'),
                    unattributed_native_work=row.get('unattributed_native_work'),
                    unmatched_native_jobs=row.get('unmatched_native_jobs'),
                    unmatched_job_results=row.get('unmatched_job_results'),
                    unmatched_generated_calc_rows=row['unmatched_generated_calc_rows'],
                    unattributed_generated_calc_rows=row['unattributed_generated_calc_rows'],
                    runtime_job_routes=job_routes, runtime_fallback_reasons=fallback_reasons,
                    runtime_job_route_gaps=job_route_gaps, runtime_route_gap=route_gap,
                    runtime_route=invocation_route)
        for witness in bound:
            witness.update(invocation_id=row['invocation_id'], report=row['report'],
                           case_index=row['case_index'])
    audit['scope']['evidence_granularity'] = 'exact_junit_invocation'

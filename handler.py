import json
import logging
import math
import os

import config
import verdict
from event_limits import limit_event
from dispatcher import build_judge_request, dispatch_judge
from log_context import submission_id_var
from test_case_sync import ensure_present, maybe_sweep

log = logging.getLogger("judge-worker")

# What the submitter sees when the problem's checker does not compile. The sandbox's error text is then the checker's
# compiler output, which quotes the checker's source: it stays in the worker's log.
SPJ_COMPILE_ERROR_MESSAGE = "SPJCompileError: the problem's checker does not compile"

# A record names its job by one of these (Run code design §8): a submission by submissionId, a run by runId. The
# verdict echoes the one the request used, under the same name.
JOB_ID_KEYS = ("submissionId", "runId")


def job_identity(event):
    """(key, id) of the job the event names — ("submissionId", …) or ("runId", …) — or None when it names neither,
    or is not a JSON object at all (`[]`, `1`, `"x"` parse fine but name nothing)."""
    if not isinstance(event, dict):
        return None
    for key in JOB_ID_KEYS:
        value = event.get(key)
        if value:
            return key, str(value)
    return None


def build_judged_event(submission_id, judge_response, id_key="submissionId", expected_count=None, cases=None):
    """cases is the `test_cases` of the bundle's info: where a scored problem keeps its points and subtasks."""
    err = judge_response.get("err")
    data = judge_response.get("data")

    # Case 1: envelope-level error, e.g. {"err":"CompileError","data":"..."}.
    if err is not None:
        if err == "SPJCompileError":
            log.warning("Submission %s: the problem's checker does not compile: %s", submission_id, data)
            message = SPJ_COMPILE_ERROR_MESSAGE
        else:
            message = err if data is None else f"{err}: {data}"
        return _event(submission_id, verdict.map_envelope_error(err),
                      None, 0, 0, 0, message, [], id_key)

    # Case 2: per-testcase result array.
    if isinstance(data, list):
        incomplete = verdict.incomplete_reason(data, expected_count)
        if incomplete:
            log.error("Submission %s: %s", submission_id, incomplete)
            return _event(submission_id, verdict.SYSTEM_ERROR, None, 0, 0, 0, incomplete, [], id_key)
        status = verdict.resolve_verdict(data, expected_count)
        max_cpu, max_real, max_mem, first_fail = verdict.compute_stats(data)
        scored = None if status == verdict.SYSTEM_ERROR else verdict.score(data, cases or {})
        if scored:
            if status != verdict.ACCEPTED and scored[0] > 0:
                status = verdict.PARTIALLY_ACCEPTED
            data = [{**item, "points": case.get("points", 0), "subtask": case.get("subtask")}
                    for item in data for case in [cases.get(item.get("test_case"), {})]]
        return _event(submission_id, status, first_fail,
                      max_cpu, max_real, max_mem, None, data, id_key, scored or (None, None))

    # Case 3: anything else is a malformed response.
    return _event(submission_id, verdict.SYSTEM_ERROR,
                  None, 0, 0, 0, "Unexpected judge response", [], id_key)


def _event(submission_id, status, result, cpu, real, mem, error_message, details, id_key="submissionId",
           scored=(None, None)):
    return limit_event({
        id_key: submission_id,
        "status": status,
        "result": result,
        "cpu_time": cpu,
        "real_time": real,
        "memory": mem,
        "error_message": error_message,
        "details": details,
        "score": scored[0],
        "maxScore": scored[1],
        # The worker (the pod, under Kubernetes) that judged it: an audit trail for a pod with a bad disk or sandbox.
        "judgedBy": config.Config.WORKER_ID,
    })


def system_error_event(submission_id, message, id_key="submissionId"):
    """Build a SYSTEM_ERROR judged-event envelope (shared with worker.py), named as the request was."""
    return _event(submission_id, verdict.SYSTEM_ERROR, None, 0, 0, 0, message, [], id_key)


def bundle_info(bundle_dir):
    """The bundle's `info`, the file the problem service wrote, or {} when it cannot be read."""
    try:
        with open(os.path.join(bundle_dir, "info"), encoding="utf-8") as f:
            info = json.load(f)
    except (TypeError, OSError, ValueError):
        return {}
    return info if isinstance(info, dict) else {}


def bundle_case_count(info):
    """The bundle's test_case_number, or None when info does not say (the count is a cross-check, not a precondition:
    without it only an empty result array is refused)."""
    count = info.get("test_case_number")
    return count if isinstance(count, int) and not isinstance(count, bool) and count > 0 else None


def judge_deadline_seconds(config, max_cpu_time_ms, case_count, has_spj):
    """The deadline of one Judge call. The sandbox judges the cases through a bounded pool, so a big bundle takes longer
    than a small one: JUDGE_TIMEOUT_SECONDS, plus 3 x the CPU limit for every case (an unknown or empty bundle counts as
    one case), plus the checker's compile allowance when the request carries a checker, held at
    JUDGE_TIMEOUT_MAX_SECONDS. A flat deadline would fail a big bundle that is judging fine (DEADLINE_EXCEEDED, which is
    not retried). A negative limit counts as 0: the sandbox rejects a non-positive limit as INVALID_ARGUMENT, which a
    negative deadline would hide as a timeout."""
    cases_seconds = math.ceil((case_count or 1) * 3 * max(max_cpu_time_ms, 0) / 1000)
    spj_seconds = config.SPJ_COMPILE_ALLOWANCE_SECONDS if has_spj else 0
    return min(config.JUDGE_TIMEOUT_SECONDS + cases_seconds + spj_seconds, config.JUDGE_TIMEOUT_MAX_SECONDS)


def process_event(event, config, on_started=None, on_case=None):
    """Judge one record and build its judged event. on_started is called once the bundle is in place, just before the
    dispatch, and again before each failover to another sandbox (a submission only). on_case(case, total), when given, is called for each case as a sandbox judges it (a
    submission only: a run has nobody watching a ladder), with the bundle's case count, or None when the bundle's info
    could not be read."""
    key, job_id = job_identity(event) or ("submissionId", "-")
    token = submission_id_var.set(job_id)
    try:
        # A run (Run code design §8) carries its cases inline: no bundle to sync, no cache to sweep, and no start to
        # announce (there is no submission row to move to JUDGING). A submission names its bundle.
        inline = "test_case" in event
        log.info("Judging %s %s", "run" if inline else "submission", job_id)
        expected_count = len(event["test_case"]) if inline else None
        info = {}
        if not inline:
            maybe_sweep()  # rate-limited; prunes stale cached bundles
            info = bundle_info(ensure_present(event["test_case_id"]))
            expected_count = bundle_case_count(info)
            if on_started is not None:
                on_started()
        request = build_judge_request(event)
        # The sandbox may first have to compile a checker (Config.SPJ_COMPILE_ALLOWANCE_SECONDS) and then judges every
        # case of the bundle: the deadline grows with both, up to Config.JUDGE_TIMEOUT_MAX_SECONDS.
        timeout = judge_deadline_seconds(config, event["max_cpu_time"], expected_count, request.HasField("spj"))
        report = None if inline or on_case is None else (lambda case: on_case(case, expected_count))
        judge_response = dispatch_judge(
            config.JUDGE_SERVER_URLS, config.JUDGE_SERVER_TOKEN, request, timeout=timeout, on_case=report,
            on_failover=None if inline else on_started,
        )
        return build_judged_event(job_id, judge_response, id_key=key, expected_count=expected_count,
                                  cases=info.get("test_cases"))
    finally:
        submission_id_var.reset(token)

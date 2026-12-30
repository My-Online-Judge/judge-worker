import verdict


def test_all_pass_is_accepted():
    details = [{"error": 0, "result": 0, "cpu_time": 5, "real_time": 6, "memory": 100},
               {"error": 0, "result": 0, "cpu_time": 3, "real_time": 4, "memory": 90}]
    assert verdict.resolve_verdict(details) == verdict.ACCEPTED


def test_first_failing_result_wins():
    details = [{"error": 0, "result": 0},
               {"error": 0, "result": verdict.WRONG_ANSWER},
               {"error": 0, "result": verdict.MEMORY_LIMIT_EXCEEDED}]
    assert verdict.resolve_verdict(details) == verdict.WRONG_ANSWER


def test_sandbox_error_overrides_everything():
    details = [{"error": 0, "result": verdict.WRONG_ANSWER},
               {"error": -1, "result": 0}]
    assert verdict.resolve_verdict(details) == verdict.SYSTEM_ERROR


def test_compute_stats_takes_maxima_and_first_fail():
    details = [{"error": 0, "result": 0, "cpu_time": 5, "real_time": 6, "memory": 100},
               {"error": 0, "result": 3, "cpu_time": 9, "real_time": 2, "memory": 400}]
    assert verdict.compute_stats(details) == (9, 6, 400, 3)


def test_compute_stats_handles_none_values():
    details = [{"cpu_time": None, "real_time": None, "memory": None, "result": 0}]
    assert verdict.compute_stats(details) == (0, 0, 0, 0)


def test_map_envelope_error():
    assert verdict.map_envelope_error("CompileError") == verdict.COMPILE_ERROR
    # A checker that does not compile is the problem's fault, not the contestant's (SP13).
    assert verdict.map_envelope_error("SPJCompileError") == verdict.SYSTEM_ERROR
    assert verdict.map_envelope_error("TokenVerificationFailed") == verdict.SYSTEM_ERROR


def test_no_results_is_system_error_not_accepted():
    assert verdict.resolve_verdict([]) == verdict.SYSTEM_ERROR


def test_fewer_results_than_test_cases_is_system_error():
    assert verdict.resolve_verdict([{"error": 0, "result": 0}], expected_count=2) == verdict.SYSTEM_ERROR


def test_a_wrong_answer_is_still_reported_when_every_case_has_a_result():
    details = [{"error": 0, "result": 0}, {"error": 0, "result": -1}]
    assert verdict.resolve_verdict(details, expected_count=2) == verdict.WRONG_ANSWER


def test_all_cases_present_and_passing_is_accepted():
    assert verdict.resolve_verdict([{"error": 0, "result": 0}] * 2, expected_count=2) == verdict.ACCEPTED


def test_a_case_without_a_result_does_not_count_as_a_pass():
    assert verdict.resolve_verdict([{"error": 0}], expected_count=1) == verdict.SYSTEM_ERROR


# --- points and subtasks ---

def _judged(**results):
    return [{"test_case": name[1:], "error": 0, "result": result} for name, result in results.items()]


SUBTASKS = {
    "1": {"points": 0},
    "2": {"points": 10, "subtask": 1}, "3": {"points": 20, "subtask": 1},
    "4": {"points": 40, "subtask": 2}, "5": {"points": 30, "subtask": 2},
}


def test_a_test_outside_a_subtask_earns_its_own_points():
    cases = {str(n): {"points": 20} for n in range(1, 6)}
    assert verdict.score(_judged(t1=0, t2=-1, t3=0, t4=1, t5=0), cases) == (60, 100)


def test_one_failed_test_loses_its_whole_subtask_and_no_other():
    assert verdict.score(_judged(t1=0, t2=0, t3=0, t4=0, t5=-1), SUBTASKS) == (30, 100)


def test_every_test_passing_earns_every_point():
    assert verdict.score(_judged(t1=0, t2=0, t3=0, t4=0, t5=0), SUBTASKS) == (100, 100)


def test_a_failed_test_without_points_costs_nothing():
    assert verdict.score(_judged(t1=-1, t2=0, t3=0, t4=0, t5=0), SUBTASKS) == (100, 100)


def test_a_failed_test_without_points_still_fails_its_subtask():
    cases = {"1": {"points": 0, "subtask": 1}, "2": {"points": 50, "subtask": 1}, "3": {"points": 50}}
    assert verdict.score(_judged(t1=-1, t2=0, t3=0), cases) == (50, 100)


def test_a_test_the_sandbox_did_not_name_is_not_passed():
    assert verdict.score(_judged(t2=0), SUBTASKS) == (0, 100)


def test_a_bundle_without_points_has_no_score():
    assert verdict.score(_judged(t1=0), {"1": {"input_name": "1.in"}}) is None
    assert verdict.score(_judged(t1=0), {}) is None

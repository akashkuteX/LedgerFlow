"""The benchmark's arithmetic: what counts as a committed transfer, and when."""

from loadtests.analyze import Committed, Sample, commit_times, percentiles, verify, window_summary


def sample(key: str, sent: float, done: float, transfer: str = "", status: int = 201) -> Sample:
    return Sample("measure", "new", key, sent, sent, done, status, False, transfer, "")


def test_commits_are_placed_by_the_generator_clock_not_the_database_clock() -> None:
    samples = [sample("a", 0, 0.5, "t1"), sample("b", 1, 1.5, "t2")]
    stored = {"a": Committed("t1", 99), "b": Committed("t2", -99)}  # a wall clock gone wrong
    assert commit_times(samples, stored) == {"a": 0.5, "b": 1.5}


def test_an_answer_the_database_cannot_confirm_is_not_throughput() -> None:
    samples = [sample("missing", 0, 1, "t1"), sample("other-id", 0, 1, "t2")]
    assert commit_times(samples, {"other-id": Committed("t9", 1)}) == {}


def test_a_replayed_key_counts_once_at_its_first_answer() -> None:
    samples = [sample("a", 2, 3, "t1"), sample("a", 0, 1, "t1")]
    stored = {"a": Committed("t1", 1)}
    times = commit_times(samples, stored)
    assert times == {"a": 1}
    assert window_summary(samples, times, 0, 10)["unique_commits"] == 1


def test_window_keeps_failures_and_queueing_in_the_figures() -> None:
    samples = [sample("a", 0, 0.1, "t1"), sample("b", 1, 6, status=503)]
    result = window_summary(samples, commit_times(samples, {"a": Committed("t1", 0)}), 0, 10)
    assert result["failures"] == {"http_503": 1}
    assert result["failure_rate"] == 0.5
    assert result["all_attempts_latency_ms"]["max"] == 5000


def test_verify_reports_a_lost_and_an_extra_transfer() -> None:
    lost = verify([sample("a", 0, 1, "t1")], {}, 0)
    assert lost["acknowledged_but_missing"] == 1 and not lost["ok"]
    extra = verify([sample("a", 0, 1, "t1")], {"a": Committed("t1", 1)}, 2)
    assert extra["extra_transfers"] == 1 and not extra["ok"]


def test_percentiles_are_nearest_rank() -> None:
    assert percentiles(range(1, 101)) == {"count": 100, "p50": 50, "p95": 95, "p99": 99, "max": 100}

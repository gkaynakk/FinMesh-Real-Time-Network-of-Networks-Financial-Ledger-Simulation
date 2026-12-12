from datetime import timedelta

import pytest

from simulation.runtime import SimulationRuntime
from simulation.scheduler import EventScheduler


def make_scheduler():
    runtime = SimulationRuntime(seed=42)
    return runtime, EventScheduler(runtime)


def test_empty_scheduler():
    _, scheduler = make_scheduler()

    assert scheduler.pending_events == 0
    assert scheduler.run() == 0
    assert scheduler.step() is False


def test_events_execute_in_timestamp_order():
    _, scheduler = make_scheduler()
    result = []

    scheduler.schedule(10, lambda: result.append("C"))
    scheduler.schedule(1, lambda: result.append("A"))
    scheduler.schedule(5, lambda: result.append("B"))

    scheduler.run()

    assert result == ["A", "B", "C"]


def test_equal_timestamps_preserve_insertion_order():
    _, scheduler = make_scheduler()
    result = []

    for i in range(100):
        scheduler.schedule(
            5,
            lambda i=i: result.append(i),
        )

    scheduler.run()

    assert result == list(range(100))


def test_scheduler_advances_virtual_clock():
    runtime, scheduler = make_scheduler()
    start = runtime.now()

    scheduler.schedule(10, lambda: None)
    scheduler.schedule(30, lambda: None)

    scheduler.run()

    assert runtime.now() == start + timedelta(seconds=30)


def test_scheduling_does_not_advance_clock():
    runtime, scheduler = make_scheduler()
    start = runtime.now()

    scheduler.schedule(100, lambda: None)

    assert runtime.now() == start


def test_callback_can_schedule_another_event():
    runtime, scheduler = make_scheduler()
    start = runtime.now()
    result = []

    def first():
        result.append("first")

        scheduler.schedule(
            5,
            lambda: result.append("second"),
        )

    scheduler.schedule(10, first)
    scheduler.run()

    assert result == ["first", "second"]
    assert runtime.now() == start + timedelta(seconds=15)


def test_zero_delay_event():
    runtime, scheduler = make_scheduler()
    start = runtime.now()
    result = []

    scheduler.schedule(0, lambda: result.append("done"))
    scheduler.run()

    assert result == ["done"]
    assert runtime.now() == start


@pytest.mark.parametrize(
    "delay",
    [-1, float("inf"), float("-inf"), float("nan")],
)
def test_invalid_delay_is_rejected(delay):
    _, scheduler = make_scheduler()

    with pytest.raises(ValueError):
        scheduler.schedule(delay, lambda: None)


def test_step_processes_only_one_event():
    _, scheduler = make_scheduler()
    result = []

    scheduler.schedule(1, lambda: result.append("A"))
    scheduler.schedule(2, lambda: result.append("B"))

    assert scheduler.step() is True
    assert result == ["A"]
    assert scheduler.pending_events == 1


def test_processed_event_counter():
    _, scheduler = make_scheduler()

    for i in range(100):
        scheduler.schedule(i, lambda: None)

    assert scheduler.run() == 100
    assert scheduler.processed_events == 100
    assert scheduler.pending_events == 0


def test_event_limit_prevents_infinite_loop():
    _, scheduler = make_scheduler()

    def repeat():
        scheduler.schedule(0, repeat)

    scheduler.schedule(0, repeat)

    with pytest.raises(RuntimeError):
        scheduler.run(max_events=100)

    assert scheduler.processed_events == 100


def test_callback_exception_is_not_silenced():
    _, scheduler = make_scheduler()

    def fail():
        raise ValueError("Simulated failure")

    scheduler.schedule(1, fail)

    with pytest.raises(ValueError, match="Simulated failure"):
        scheduler.run()


def test_scheduler_reproducibility():
    def simulate(seed):
        runtime = SimulationRuntime(seed=seed)
        scheduler = EventScheduler(runtime)
        trace = []

        for i in range(100):
            delay = runtime.rng.randint(0, 100)

            scheduler.schedule(
                delay,
                lambda i=i: trace.append(
                    (i, runtime.now().isoformat())
                ),
            )

        scheduler.run()

        return trace

    assert simulate(42) == simulate(42)
    assert simulate(42) != simulate(43)


def test_external_clock_advance_cannot_reverse_time():
    runtime, scheduler = make_scheduler()

    scheduler.schedule(1, lambda: None)
    runtime.advance(2)

    with pytest.raises(RuntimeError):
        scheduler.step()

    assert scheduler.pending_events == 1

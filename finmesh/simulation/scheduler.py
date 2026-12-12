import heapq
import math

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from itertools import count
from typing import Callable

from simulation.runtime import SimulationRuntime


@dataclass(order=True)
class ScheduledEvent:
    scheduled_at: datetime
    sequence: int

    callback: Callable[[], None] = field(
        compare=False,
        repr=False,
    )

    name: str = field(
        default="event",
        compare=False,
    )


class EventScheduler:
    def __init__(self, runtime: SimulationRuntime):
        self.runtime = runtime
        self._queue: list[ScheduledEvent] = []
        self._sequence = count()

        self.processed_events = 0

    @property
    def pending_events(self) -> int:
        return len(self._queue)

    def schedule(
        self,
        delay: float,
        callback: Callable[[], None],
        name: str = "event",
    ) -> None:
        if not math.isfinite(delay) or delay < 0:
            raise ValueError(
                "Delay must be finite and non-negative"
            )

        event = ScheduledEvent(
            scheduled_at=(
                self.runtime.now()
                + timedelta(seconds=delay)
            ),
            sequence=next(self._sequence),
            callback=callback,
            name=name,
        )

        heapq.heappush(self._queue, event)

    def step(self) -> bool:
        if not self._queue:
            return False

        event = self._queue[0]

        delay = (
            event.scheduled_at - self.runtime.now()
        ).total_seconds()

        if delay < 0:
            raise RuntimeError(
                "Scheduled event is in the past"
            )

        heapq.heappop(self._queue)

        self.runtime.advance(delay)

        event.callback()

        self.processed_events += 1

        return True

    def run(self, max_events: int = 1_000_000) -> int:
        if max_events <= 0:
            raise ValueError(
                "max_events must be positive"
            )

        processed = 0

        while self._queue:
            if processed >= max_events:
                raise RuntimeError(
                    "Maximum event limit exceeded"
                )

            self.step()
            processed += 1

        return processed

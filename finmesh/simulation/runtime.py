import random
from datetime import datetime, timedelta, timezone
from uuid import UUID


class SimulationRuntime:
    def __init__(
        self,
        seed: int,
        start_time: datetime | None = None,
    ) -> None:
        self.seed = seed
        self.rng = random.Random(seed)
        self._id_rng = random.Random(seed)

        self._now = start_time or datetime(
            2025, 1, 1, tzinfo=timezone.utc
        )

        if self._now.utcoffset() is None:
            raise ValueError("start_time must be timezone-aware")

        self._now = self._now.astimezone(timezone.utc)

    def now(self) -> datetime:
        return self._now

    def new_uuid(self) -> UUID:
        return UUID(
            int=self._id_rng.getrandbits(128),
            version=4,
        )

    def advance(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("Virtual time cannot move backwards")

        self._now += timedelta(seconds=seconds)

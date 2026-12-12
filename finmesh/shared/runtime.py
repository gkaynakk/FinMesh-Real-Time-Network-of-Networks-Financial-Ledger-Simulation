import random
from datetime import datetime, timezone
from typing import Protocol
from uuid import UUID, uuid4


class Runtime(Protocol):
    rng: random.Random

    def now(self) -> datetime:
        ...

    def new_uuid(self) -> UUID:
        ...


class ProductionRuntime:
    def __init__(self) -> None:
        self.rng = random.Random()

    def now(self) -> datetime:
        return datetime.now(timezone.utc)

    def new_uuid(self) -> UUID:
        return uuid4()

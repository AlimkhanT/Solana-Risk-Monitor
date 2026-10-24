from dataclasses import dataclass
from enum import Enum


class QuoteStatus(str, Enum):
    FOUND = "FOUND"
    ROUTE_LOSS = "ROUTE_LOSS"
    NO_ROUTE = "ROUTE_LOSS"
    SOURCE_ERROR = "SOURCE_ERROR"


@dataclass(frozen=True)
class Quote:
    status: QuoteStatus
    out_amount: int | None = None
    raw: str = ""
    error: str | None = None
    http_status: int | None = None
    latency_s: float = 0.0
    limiter_wait_s: float = 0.0
    taken_at: float = 0.0

    @property
    def latency(self) -> float:
        return self.latency_s

    @property
    def limiter_wait(self) -> float:
        return self.limiter_wait_s


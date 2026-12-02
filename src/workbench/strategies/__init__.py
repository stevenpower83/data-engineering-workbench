"""Bronze load strategies, selected by `bronze.strategy` in the feed file."""

from workbench.strategies.append_batch import AppendBatch
from workbench.strategies.base import BronzeStrategy, WriteOutcome

STRATEGIES: dict[str, type[BronzeStrategy]] = {
    AppendBatch.name: AppendBatch,
}


def strategy_for(name: str) -> BronzeStrategy:
    try:
        return STRATEGIES[name]()
    except KeyError:
        raise ValueError(f"unknown bronze strategy {name!r}; known: {sorted(STRATEGIES)}") from None


__all__ = ["STRATEGIES", "AppendBatch", "BronzeStrategy", "WriteOutcome", "strategy_for"]

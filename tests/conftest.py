import pytest

from dwf import Client, FakeClock, Store, Worker
from examples.ledger import Ledger, set_ledger
from examples.orders import registry


class Env:
    """One engine database + external ledger + fake clock per test."""

    def __init__(self, tmp_path, dedupe=True):
        self.tmp = tmp_path
        self.db = str(tmp_path / "engine.db")
        self.clock = FakeClock()
        self.store = Store(self.db)
        self.ledger = Ledger(str(tmp_path / "ledger.db"), dedupe=dedupe)
        set_ledger(self.ledger)
        self.client = Client(self.store, self.clock)
        self.registry = registry

    def worker(self, registry=None, **kw):
        """A fresh worker: new connection, empty cache (i.e. a restarted process)."""
        return Worker(Store(self.db), registry or self.registry, clock=self.clock, **kw)

    def drain(self, worker=None, step=1.0, rounds=50):
        """Run to quiescence, advancing fake time so timers/retries/leases come due."""
        w = worker or self.worker()
        for _ in range(rounds):
            w.run_until_idle()
            nxt = self.store.next_wakeup()
            if nxt is None:
                break
            self.clock.advance(max(step, nxt - self.clock.now() + 0.001))
        return w


@pytest.fixture
def env(tmp_path):
    e = Env(tmp_path)
    yield e
    set_ledger(None)


ORDER = {"order_id": "o1", "qty": 2, "amount": 500}

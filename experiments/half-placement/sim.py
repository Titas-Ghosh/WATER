"""Half-placement experiment for WATER.

Question: when every site is run by a different organization and can refuse
work, how often does a multi-site workflow end up only partly placed, and what
does it cost to prevent that?

This is a discrete-event simulation using only the standard library. It has no
real network, containers or data; see README.md for what is and isn't modelled.

Model
-----
* ``n_sites`` independent sites, each with ``capacity`` slots. Only a site knows
  its own true free capacity. It accepts a request if it has room and refuses
  otherwise.
* Every site also submits workflows. A requester plans from its own view of
  the other sites' free capacity. That view is refreshed every
  ``gossip_period`` seconds and from the free count each reply carries, so it
  can be stale.
* A workflow is a set of units. A unit needs some slots on a single site. A
  pinned unit must run where its data is. An unpinned unit goes to the site the
  requester believes has the most free slots.
* Messages between different sites take ``one_way_latency`` seconds. A
  requester talking to its own site has no delay.

Protocols compared
------------------
send_and_run       Send each part to its site. A site that has room starts the
                   part at once. If any part is refused, the parts already
                   running are left to run to the end, and the requester retries.
send_run_cancel    As above, but the requester cancels the started parts when
                   any part is refused.
two_phase          Reserve on every site in parallel, then commit if all said
                   yes, otherwise release the reservations. Nothing starts until
                   every part has a reservation.
two_phase_ordered  As two_phase, but reserve one site at a time in site-id
                   order, stopping at the first refusal.

A failed attempt is retried with exponential backoff, up to ``max_attempts``.
"""

from __future__ import annotations

import heapq
import itertools
import random
import statistics
from dataclasses import dataclass, field

PROTOCOLS = ("send_and_run", "send_run_cancel", "two_phase", "two_phase_ordered")
SEND_PROTOCOLS = ("send_and_run", "send_run_cancel")


@dataclass(frozen=True)
class Config:
    n_sites: int = 4
    capacity: int = 8
    one_way_latency: float = 0.040
    gossip_period: float = 5.0
    mean_duration: float = 30.0
    horizon: float = 3600.0
    load: float = 0.8
    max_attempts: int = 5
    backoff: float = 1.0
    lease: float = 5.0
    # (shape, probability). Every shape needs 3 slots in total.
    mix: tuple[tuple[str, float], ...] = (
        ("pipeline", 0.4),
        ("loop", 0.3),
        ("federated", 0.3),
    )


@dataclass(frozen=True)
class Unit:
    slots: int
    pin: int | None  # site that holds the data, or None if it can run anywhere


@dataclass(frozen=True)
class Workflow:
    wid: int
    shape: str
    origin: int
    submit: float
    duration: float
    units: tuple[Unit, ...]


SHAPE_SLOTS = {"pipeline": 3, "loop": 3, "federated": 3}


def make_units(shape: str, origin: int, other: int) -> tuple[Unit, ...]:
    if shape == "pipeline":
        # Preprocess where the data is, then hand off to a bigger stage anywhere.
        return (Unit(1, origin), Unit(2, None))
    if shape == "loop":
        # A tightly coupled loop stays together on one site.
        return (Unit(3, None),)
    if shape == "federated":
        # Data at two sites, plus an aggregator that can run anywhere.
        return (Unit(1, origin), Unit(1, other), Unit(1, None))
    raise ValueError(shape)


def make_workload(cfg: Config, seed: int) -> list[Workflow]:
    """Poisson arrivals sized so offered load is about ``cfg.load`` of capacity."""
    rng = random.Random(seed)
    shapes = [s for s, _ in cfg.mix]
    weights = [w for _, w in cfg.mix]
    mean_slots = sum(SHAPE_SLOTS[s] * w for s, w in cfg.mix) / sum(weights)
    total = cfg.n_sites * cfg.capacity
    rate = cfg.load * total / (mean_slots * cfg.mean_duration)

    out: list[Workflow] = []
    t = 0.0
    while True:
        t += rng.expovariate(rate)
        if t > cfg.horizon:
            return out
        origin = rng.randrange(cfg.n_sites)
        shape = rng.choices(shapes, weights)[0]
        other = rng.choice([s for s in range(cfg.n_sites) if s != origin])
        duration = rng.expovariate(1 / cfg.mean_duration)
        out.append(
            Workflow(len(out), shape, origin, t, duration, make_units(shape, origin, other))
        )


@dataclass
class Attempt:
    aid: int
    wf: Workflow
    number: int
    plan: dict[int, int]  # site -> slots
    order: list[int] = field(default_factory=list)
    replies: dict[int, bool] = field(default_factory=dict)
    run_starts: dict[int, float] = field(default_factory=dict)
    success: bool | None = None
    half_started: bool = False


@dataclass
class Hold:
    attempt: Attempt
    kind: str  # "run" or "reserve"
    slots: int
    start: float


@dataclass
class Result:
    protocol: str
    load: float
    seed: int
    workflows: int
    placed: int
    attempts: int
    half_started_attempts: int
    workflows_half_started: int
    wasted_slot_s: float
    capacity_slot_s: float
    time_to_start: list[float]
    lease_expired: int

    @property
    def placed_pct(self) -> float:
        return 100 * self.placed / self.workflows if self.workflows else 0.0

    @property
    def half_started_pct(self) -> float:
        return 100 * self.workflows_half_started / self.workflows if self.workflows else 0.0

    @property
    def wasted_pct(self) -> float:
        return 100 * self.wasted_slot_s / self.capacity_slot_s

    @property
    def median_start(self) -> float:
        return statistics.median(self.time_to_start) if self.time_to_start else float("nan")

    @property
    def p95_start(self) -> float:
        if len(self.time_to_start) < 2:
            return float("nan")
        return statistics.quantiles(self.time_to_start, n=20)[-1]


class Sim:
    def __init__(self, cfg: Config, protocol: str, workload: list[Workflow], seed: int = 0,
                 check: bool = False):
        if protocol not in PROTOCOLS:
            raise ValueError(protocol)
        self.cfg = cfg
        self.protocol = protocol
        self.workload = workload
        self.rng = random.Random(seed)  # backoff jitter only
        self.check = check
        self.now = 0.0
        self._queue: list = []
        self._seq = itertools.count()
        self._aids = itertools.count()
        n = cfg.n_sites
        self.used = [0] * n
        self.reserved = [0] * n
        self.belief = [[cfg.capacity] * n for _ in range(n)]  # belief[origin][site]
        self.holds: dict[tuple[int, int, str], Hold] = {}
        self.intervals: list[tuple[Attempt, str, int, float, float]] = []
        self.attempts: list[Attempt] = []
        self.lease_expired = 0

    # --- event loop -------------------------------------------------------

    def at(self, t: float, fn, *args) -> None:
        heapq.heappush(self._queue, (t, next(self._seq), fn, args))

    def send(self, src: int, dst: int, fn, *args) -> None:
        delay = 0.0 if src == dst else self.cfg.one_way_latency
        self.at(self.now + delay, fn, *args)

    def run(self) -> Result:
        for wf in self.workload:
            self.at(wf.submit, self.start_attempt, wf, 1)
        self.at(self.cfg.gossip_period, self.gossip)
        while self._queue:
            self.now, _, fn, args = heapq.heappop(self._queue)
            fn(*args)
            if self.check:
                self.check_invariants()
        return self.result()

    def check_invariants(self) -> None:
        for s in range(self.cfg.n_sites):
            assert 0 <= self.used[s] and 0 <= self.reserved[s]
            assert self.used[s] + self.reserved[s] <= self.cfg.capacity, (s, self.now)

    def free(self, s: int) -> int:
        return self.cfg.capacity - self.used[s] - self.reserved[s]

    def gossip(self) -> None:
        for origin in range(self.cfg.n_sites):
            for s in range(self.cfg.n_sites):
                self.belief[origin][s] = self.free(s)
        if self.now < self.cfg.horizon:
            self.at(self.now + self.cfg.gossip_period, self.gossip)

    # --- holds (slots taken by a run or a reservation) ----------------------

    def take(self, a: Attempt, s: int, kind: str) -> None:
        slots = a.plan[s]
        if kind == "run":
            self.used[s] += slots
            a.run_starts[s] = self.now
        else:
            self.reserved[s] += slots
        self.holds[(a.aid, s, kind)] = Hold(a, kind, slots, self.now)

    def release(self, a: Attempt, s: int, kind: str) -> bool:
        h = self.holds.pop((a.aid, s, kind), None)
        if h is None:
            return False
        if kind == "run":
            self.used[s] -= h.slots
        else:
            self.reserved[s] -= h.slots
        self.intervals.append((a, kind, h.slots, h.start, self.now))
        return True

    # --- requester side ------------------------------------------------------

    def plan(self, wf: Workflow) -> dict[int, int]:
        view = list(self.belief[wf.origin])
        plan: dict[int, int] = {}
        for u in sorted(wf.units, key=lambda u: u.pin is None):  # pinned units first
            if u.pin is not None:
                s = u.pin
            else:  # most believed-free site; ties go to the requester's own site
                s = max(range(self.cfg.n_sites), key=lambda x: (view[x], x == wf.origin))
            plan[s] = plan.get(s, 0) + u.slots
            view[s] -= u.slots
        return plan

    def start_attempt(self, wf: Workflow, number: int) -> None:
        a = Attempt(next(self._aids), wf, number, self.plan(wf))
        self.attempts.append(a)
        if self.protocol in SEND_PROTOCOLS:
            for s in a.plan:
                self.send(wf.origin, s, self.site_run, a, s)
        elif self.protocol == "two_phase":
            for s in a.plan:
                self.send(wf.origin, s, self.site_prepare, a, s)
        else:
            a.order = sorted(a.plan)
            self.send(wf.origin, a.order[0], self.site_prepare, a, a.order[0])

    def on_reply(self, a: Attempt, s: int, ok: bool, free: int) -> None:
        self.belief[a.wf.origin][s] = free
        a.replies[s] = ok
        if self.protocol == "two_phase_ordered":
            if ok and len(a.replies) < len(a.order):
                nxt = a.order[len(a.replies)]
                self.send(a.wf.origin, nxt, self.site_prepare, a, nxt)
                return
        elif len(a.replies) < len(a.plan):
            return
        self.decide(a)

    def decide(self, a: Attempt) -> None:
        accepted = [s for s, ok in a.replies.items() if ok]
        a.success = len(accepted) == len(a.plan)
        origin = a.wf.origin
        if self.protocol in SEND_PROTOCOLS:
            if not a.success:
                a.half_started = bool(accepted)
                if self.protocol == "send_run_cancel":
                    for s in accepted:
                        self.send(origin, s, self.site_cancel, a, s)
                self.retry(a)
        elif a.success:
            for s in accepted:
                self.send(origin, s, self.site_commit, a, s)
        else:
            for s in accepted:
                self.send(origin, s, self.site_abort, a, s)
            self.retry(a)

    def retry(self, a: Attempt) -> None:
        if a.number >= self.cfg.max_attempts:
            return
        delay = self.cfg.backoff * 2 ** (a.number - 1) * self.rng.uniform(0.5, 1.5)
        self.at(self.now + delay, self.start_attempt, a.wf, a.number + 1)

    # --- site side -----------------------------------------------------------

    def reply(self, a: Attempt, s: int, ok: bool) -> None:
        self.send(s, a.wf.origin, self.on_reply, a, s, ok, self.free(s))

    def site_run(self, a: Attempt, s: int) -> None:
        if self.free(s) >= a.plan[s]:
            self.take(a, s, "run")
            self.at(self.now + a.wf.duration, self.release, a, s, "run")
            self.reply(a, s, True)
        else:
            self.reply(a, s, False)

    def site_cancel(self, a: Attempt, s: int) -> None:
        self.release(a, s, "run")  # no-op if the part already finished

    def site_prepare(self, a: Attempt, s: int) -> None:
        if self.free(s) >= a.plan[s]:
            self.take(a, s, "reserve")
            self.at(self.now + self.cfg.lease, self.site_lease_expire, a, s)
            self.reply(a, s, True)
        else:
            self.reply(a, s, False)

    def site_commit(self, a: Attempt, s: int) -> None:
        if not self.release(a, s, "reserve"):
            # The lease ran out before the commit arrived. Not expected with
            # the default lease; counted so tests can check it stays at zero.
            self.lease_expired += 1
            return
        self.take(a, s, "run")
        self.at(self.now + a.wf.duration, self.release, a, s, "run")

    def site_abort(self, a: Attempt, s: int) -> None:
        self.release(a, s, "reserve")

    def site_lease_expire(self, a: Attempt, s: int) -> None:
        if self.release(a, s, "reserve"):
            self.lease_expired += 1

    # --- results -------------------------------------------------------------

    def result(self) -> Result:
        placed = {a.wf.wid: a for a in self.attempts if a.success}
        starts = [max(a.run_starts.values()) - a.wf.submit for a in placed.values()]
        wasted = sum(slots * (end - start)
                     for a, _kind, slots, start, end in self.intervals if not a.success)
        half = [a for a in self.attempts if a.half_started]
        return Result(
            protocol=self.protocol,
            load=self.cfg.load,
            seed=-1,
            workflows=len(self.workload),
            placed=len(placed),
            attempts=len(self.attempts),
            half_started_attempts=len(half),
            workflows_half_started=len({a.wf.wid for a in half}),
            wasted_slot_s=wasted,
            capacity_slot_s=self.cfg.n_sites * self.cfg.capacity * self.cfg.horizon,
            time_to_start=starts,
            lease_expired=self.lease_expired,
        )


def simulate(cfg: Config, protocol: str, seed: int, check: bool = False) -> Result:
    """Run one protocol on the workload for ``seed``. Every protocol sees the same workload."""
    workload = make_workload(cfg, seed)
    res = Sim(cfg, protocol, workload, seed=seed, check=check).run()
    res.seed = seed
    return res

import math

import pytest

from sim import PROTOCOLS, Config, Sim, Unit, Workflow, make_workload, simulate

SMALL = Config(horizon=600.0, load=0.9)


def one_pipeline(duration=10.0):
    # Origin 0: one slot pinned at site 0, two slots that can go anywhere.
    return [Workflow(0, "pipeline", 0, 1.0, duration, (Unit(1, 0), Unit(2, None)))]


def test_workload_is_deterministic():
    assert make_workload(SMALL, 3) == make_workload(SMALL, 3)
    assert make_workload(SMALL, 3) != make_workload(SMALL, 4)


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_capacity_is_never_exceeded(protocol):
    # check=True asserts used + reserved <= capacity after every event.
    simulate(SMALL, protocol, seed=1, check=True)


@pytest.mark.parametrize("protocol", ["two_phase", "two_phase_ordered"])
def test_two_phase_never_half_starts(protocol):
    for seed in range(3):
        r = simulate(SMALL, protocol, seed)
        assert r.half_started_attempts == 0
        assert r.lease_expired == 0


@pytest.mark.parametrize("protocol", PROTOCOLS)
def test_empty_system_places_first_try(protocol):
    cfg = Config()
    r = Sim(cfg, protocol, one_pipeline()).run()
    assert r.placed == 1 and r.attempts == 1 and r.wasted_slot_s == 0
    # The 2-slot stage goes to a remote site (8 free beats 7 at home).
    # Sending starts it after one hop; two-phase needs prepare, reply, commit.
    hops = 1 if protocol in ("send_and_run", "send_run_cancel") else 3
    assert math.isclose(r.time_to_start[0], hops * cfg.one_way_latency)


def refused_handoff(protocol, duration=10.0):
    """Site 1 is full but the requester thinks it is empty, so the hand-off is refused."""
    cfg = Config()
    sim = Sim(cfg, protocol, one_pipeline(duration))
    sim.used[1] = cfg.capacity
    sim.belief[0] = [2, cfg.capacity, 0, 0]  # stale view: site 1 looks empty
    return sim.run()


def test_send_and_run_leaves_the_started_part_running():
    r = refused_handoff("send_and_run", duration=10.0)
    assert r.half_started_attempts == 1
    assert r.placed == 1 and r.attempts == 2  # retry lands on site 0
    # The local part (1 slot) ran its full 10 s for nothing.
    assert math.isclose(r.wasted_slot_s, 10.0)


def test_send_run_cancel_stops_it_after_one_round_trip():
    r = refused_handoff("send_run_cancel")
    assert r.half_started_attempts == 1
    # Started at t=1.0 locally; refusal comes back after a round trip; cancel is local.
    assert math.isclose(r.wasted_slot_s, 2 * Config().one_way_latency)


@pytest.mark.parametrize("protocol", ["two_phase", "two_phase_ordered"])
def test_two_phase_only_holds_a_reservation(protocol):
    r = refused_handoff(protocol)
    assert r.half_started_attempts == 0
    assert r.placed == 1
    assert math.isclose(r.wasted_slot_s, 2 * Config().one_way_latency)

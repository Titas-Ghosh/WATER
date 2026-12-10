# Half-placement: what happens when sites can refuse work

WATER sites may be run by different organizations, so no central scheduler can
force a site to take a job. Each site decides for itself. This experiment asks:

> When a workflow's parts go to several independent sites and any site can say
> no, how often does a workflow end up only partly started, and what does it
> cost to prevent that?

It is a small discrete-event simulation using only the standard library, in
`sim.py`. It doesn't use real networks, containers or data.

## Model

- 4 sites with 8 slots each. Only a site knows its own true free capacity. It
  accepts a request if it has room and refuses otherwise.
- Every site also submits workflows. A requester plans from its own view of the
  other sites. That view is refreshed every 5 s and from the free count each
  reply carries, so it can be stale.
- Workflows, each needing 3 slots in total:
  - **pipeline** (40%): 1 slot pinned where the data is, plus 2 slots anywhere.
  - **loop** (30%): 3 slots that must stay together on one site, the rule
    from [Discussion #15](https://github.com/healthyinc/WATER/discussions/15).
  - **federated** (30%): data at two sites, 1 slot pinned at each, plus an
    aggregator anywhere.
- Unpinned parts go to the site the requester believes has the most free slots.
- 40 ms one way between sites, 0 ms within a site. Durations are exponential
  with a 30 s mean; arrivals are Poisson, sized to the target load.
- A failed attempt is retried with exponential backoff (1 s base), up to 5 attempts.

The four protocols compared:

| protocol | what it does |
|---|---|
| `send_and_run` | Send each part to its site, which starts it if it has room. Parts already started keep running if another part is refused. |
| `send_run_cancel` | The same, but cancel the started parts when any part is refused. |
| `two_phase` | Reserve on all sites in parallel. Commit if every site said yes, otherwise release the reservations. Nothing starts until every part is reserved. |
| `two_phase_ordered` | The same, but reserve one site at a time in site-id order. |

## Results

From `python run.py`: 10 seeds, 1 hour of simulated arrivals each, showing the
mean over seeds. The full table, with min–max ranges, is printed by `run.py`;
per-seed rows are in `results.csv`.

| load | protocol | placed | workflows half-started | capacity wasted | median start |
|---|---|---|---|---|---|
| 0.5 | send_and_run | 94.7% | 8.9% | 5.5% | 0.04 s |
| 0.5 | send_run_cancel | 99.0% | 5.7% | 0.0% | 0.04 s |
| 0.5 | two_phase | 99.0% | 0% | 0.0% | 0.12 s |
| 0.7 | send_and_run | 76.5% | 26.2% | 20.4% | 0.04 s |
| 0.7 | send_run_cancel | 94.0% | 17.5% | 0.0% | 0.04 s |
| 0.7 | two_phase | 93.9% | 0% | 0.0% | 0.12 s |
| 0.9 | send_and_run | 57.1% | 39.2% | 34.5% | 0.16 s |
| 0.9 | send_run_cancel | 85.0% | 30.3% | 0.1% | 0.04 s |
| 0.9 | two_phase | 84.9% | 0% | 0.1% | 0.12 s |

Column definitions:

- **workflows half-started**: workflows where at least one part started running
  on some site but the workflow as a whole could not be placed on that attempt.
- **capacity wasted**: slot-seconds held by failed attempts, as a share of all
  capacity.
- **median start**: time from submit until the last part started.

What this shows:

1. **Running parts as soon as a site accepts them is costly.** At 70% load,
   about a quarter of workflows were half-started. The orphaned parts used 20%
   of all capacity, and only 76% of workflows got placed.
2. **Cancelling recovers the capacity but not the half-starts.** With
   cancellation, waste drops to about 0% and placement matches two-phase. But
   17.5% of workflows at 70% load still had parts start and then get killed.
   Each of those parts touched its site's data, and may have written output,
   before the cancel arrived.
3. **Two-phase removes half-starts and costs almost nothing.** Placement rate
   and waste are the same as with cancellation, and no workflow ever
   half-starts. The cost is two extra one-way hops before a workflow starts:
   0.04 s becomes 0.12 s at the median.
4. **Loops are never half-started; only multi-site shapes are.** Under
   `send_run_cancel` at 70% load, pipelines half-started 22.2% of the time,
   federated workflows 28.8%, and loops 0%, because a loop goes to a single
   site.
5. **Reserving in a fixed site order didn't help here** (`two_phase_ordered`
   behaves like `two_phase`). With 30 s jobs and a 40 ms network, two requesters
   rarely race for the same slots in the same instant. Most refusals come from
   stale views and full sites.

**Sensitivity** (load 0.7, `send_run_cancel` vs `two_phase`). Half-started
workflows for `send_run_cancel` were 14.4% with 1 s gossip, 22.1% with 30 s
gossip, 16.9% at 5 ms latency, and 17.9% at 150 ms latency. `two_phase` stayed
at 0% in every case, with placement within 0.6 points of `send_run_cancel`.
Its extra start delay was always two one-way hops: 0.01 s at 5 ms latency and
0.30 s at 150 ms.

## Limits

- No message loss, site crashes or clock skew. Reservations have a 5 s lease so
  a lost commit would not hold slots forever, but that path is never exercised.
- Every site is honest about its capacity. Dishonest or stale reports are the
  subject of [Discussion #12](https://github.com/healthyinc/WATER/discussions/12).
- One placement rule (most believed-free site). A planner that prefers to keep
  parts together would half-start less often.
- Slots are the only resource. Real sites refuse work for policy reasons too,
  which would make refusals, and half-starts, more common.

## Running it

```bash
python run.py              # full sweep, about 5 s
python run.py --seeds 3 --loads 0.7 --latency 0.15 --gossip 1
python -m pytest -q        # 15 tests
```

Only Python 3.10+ is needed; pytest is only for the tests.

<div align="center">

# 🎟️ tito

[![Sponsor](https://img.shields.io/badge/Sponsor-charles2ke-ea4aaa?logo=githubsponsors)](https://github.com/sponsors/charles2ke)

**Together In Together Out** — a batch scheduling queue for groups that must stay whole.

[![Python](https://img.shields.io/badge/python-3.9%2B-blue.svg)](https://www.python.org/downloads/)
[![License: AGPL v3](https://img.shields.io/badge/license-AGPL--3.0-green.svg)](LICENSE)
[![Dependencies](https://img.shields.io/badge/dependencies-none-brightgreen.svg)](pyproject.toml)
[![Thread safe](https://img.shields.io/badge/thread--safe-yes-brightgreen.svg)](#-thread-safety)
[![Examples](https://img.shields.io/badge/examples-13%20languages-orange.svg)](examples/README.md)

**[▶ Try it in your browser](https://charles2ke.github.io/TITO/)**

</div>

---

Members that enter the system as a group are **never split up while they
wait**, and they only leave once *every* member of their group is ready to go.

```text
admit       ┌───────────────┐   ┌─────────┐        release
  ──────▶   │ ann ✓  bob ·  │   │  cy ✓   │   ──────────▶  whole groups only
            └───────────────┘   └─────────┘
              party-1 (waiting)  party-2 (ready)
```

## 📑 Contents

- [Install](#-install)
- [Quick start](#-quick-start)
- [Errors & debugging](#-errors--debugging)
- [Why TITO?](#-why-tito)
- [Ordering policies](#-ordering-policies)
- [Optional features](#-optional-features)
- [asyncio](#-asyncio)
- [Invariants](#-invariants)
- [API](#-api)
- [Complexity](#-complexity)
- [Immutability](#-immutability)
- [Thread safety](#-thread-safety)
- [Examples in 13 languages](#-examples-in-13-languages)
- [Demo website](#-demo-website)
- [Requirements & tests](#-requirements--tests)
- [Further reading](#-further-reading)

## 📦 Install

The distribution is named **`tito-queue`** and the import is **`tito`**:

```bash
pip install tito-queue    # once the first release is on PyPI
```

Until that release is published, install straight from GitHub:

```bash
pip install git+https://github.com/charles2ke/tito.git
```

> ⚠️ **Name collision:** [`tito` on PyPI](https://pypi.org/project/tito/) is an
> unrelated RPM release tool that also installs a `tito` import package. Do not
> install it (`pip install tito`) in the same environment as `tito-queue`.

…or from a checkout, which also gives you the tests and examples:

```bash
git clone https://github.com/charles2ke/tito.git
cd tito
pip install .
```

For a quick look you can also skip installing altogether and run Python from
the repository root — `tito/` is an ordinary importable package.

## 🚀 Quick start

```python
from tito import TitoQueue

queue = TitoQueue()               # strict_order=True by default
queue.admit("party-1", ["ann", "bob"])
queue.admit("party-2", ["cy"])

queue.mark_ready("ann")
queue.release()                   # None - "bob" is not ready yet

queue.mark_ready("bob")
queue.release()                   # Group(group_id='party-1', ...)
```

No third-party dependencies, no configuration, no background threads.

## 🔎 Errors & debugging

Every misuse raises `TitoError` — the single exception type you need to catch —
and the message names the member, group or fix involved:

```python
>>> from tito import TitoQueue
>>> queue = TitoQueue()
>>> queue.admit("party-1", ["ann", "bob"])
>>> queue.admit("party-2", ["cy"])
>>> queue.mark_ready("ann")
>>> queue.admit("party-3", "dee")   # a string is not a collection of members
tito.tito.TitoError: group 'party-3' was given 'dee' as its members; pass a collection such as ['dee'] instead
>>> queue.mark_ready("zoe")
tito.tito.TitoError: 'zoe' is not in the queue; admit the group it belongs to first, or it may already have departed
```

Printing a queue or a group tells you exactly what the queue is waiting for,
which is usually the answer to "why did `release()` return `None`?":

```python
>>> queue
TitoQueue(strict_order=True, groups=2, ready=0)
>>> queue.group_of("ann")
Group(group_id='party-1', members=['ann', 'bob'], ready=1/2, waiting on ['bob'])
```

## 💡 Why TITO?

[`examples/practical_usage.py`](examples/practical_usage.py) applies the real
package to five small, realistic problems — run it with
`python examples/practical_usage.py`:

| Scenario | What it shows |
| -------- | ------------- |
| 🍽️ **Restaurant waitlist** | Strict order: a party is seated only once every guest has arrived, and is never overtaken by a party that arrived later. A guest who steps out is marked waiting again, so the party keeps its place but is not seated without them. |
| 🎮 **Matchmaking lobbies** | Relaxed order: a complete squad starts its match without waiting for an older, half-full lobby. |
| 📦 **Batch publishing** | All-or-nothing: dataset shards publish together, and a failed batch is withdrawn whole with `cancel`, so nothing partial is ever published. |
| 🧵 **Parallel fan-out** | Thread safety: workers mark their own part of a request ready, and the handler sleeps in `release(block=True)` until all parts have landed, with no polling or extra locking. |
| 🛡️ **Guarded admission** | Double-booking a member is refused rather than silently corrupting the group that already holds it. |

## 🔀 Ordering policies

| Policy | Behaviour |
| ------ | --------- |
| `TitoQueue(strict_order=True)` *(default)* | Head-of-line FIFO. Only the oldest waiting group may depart, so groups always exit in arrival order. |
| `TitoQueue(strict_order=False)` | Any fully ready group may depart, so a group that is still waiting does not block younger ready groups. |

## 🧩 Optional features

All are off by default and none ever splits a group. They are available in the
Python package only, not in the [ports](examples/README.md) or the
[playground](#-demo-website).

### Bounded capacity and backpressure

```python
queue = TitoQueue(maxsize=100, max_members=1000)   # groups and/or members

queue.admit("g", members)                          # reject: TitoError if full
queue.admit("g", members, block=True)              # block until there is room
queue.admit("g", members, block=True, timeout=5)   # ...or TitoError after 5 s
```

Blocked producers are admitted strictly in the order they started waiting, and
while any is waiting a non-blocking `admit` is refused, so a large group is not
starved by smaller ones. A group larger than `max_members` is refused at once.

### Expiry

```python
queue = TitoQueue(on_expire=notify_party)          # or collect with expire()
queue.admit("party-1", ["ann", "bob"], ttl=300)    # seconds
```

A group that is **not ready** `ttl` seconds after admission leaves whole: it
goes to `on_expire`, or waits to be collected by `queue.expire()`, and
`group.expired` is true. Strict-order successors then proceed and blocked
callers wake. A ready group does not expire while it waits to be released, but
does if a member steps out after the deadline. There are no timer threads:
expiry happens on the next use of the queue, and on time while a caller is
blocked. If nothing else touches an idle queue, call `expire()` from your own
timer. Without `on_expire`, call `expire()` regularly, since uncollected groups
are kept in memory and do not count towards `maxsize`.

### Priority and aging

```python
queue = TitoQueue(aging_interval=60)
queue.admit("vip", ["zed"], priority=1)            # higher departs sooner
```

Priority changes what "the head of the line" means; it does not relax the
policy. Groups are ordered by priority, then arrival. In strict order only that
head may depart, so **a newly admitted higher-priority group blocks ready
lower-priority ones** until it departs. In relaxed order, priority picks among
the ready groups. Within one priority, order is always arrival order. With
`aging_interval`, one priority level equals that many seconds of waiting, so a
group admitted `priority difference × aging_interval` seconds after another can
no longer overtake it. `groups` and `clear()` still list in arrival order.

### Quorum (k-of-n)

```python
queue.admit("shards", ["s1", "s2", "s3"], quorum=2)
```

**This is an explicit exception to "every member must be ready"**, chosen per
group. Once `quorum` members are ready the *whole* group may depart, including
those still waiting (see `group.waiting_members` on the result). The default is
always the whole group.

### Close and drain

`close()` permanently stops admission: blocked and later `admit` calls raise
`TitoError`. Every blocked consumer wakes, with a ready group if one can depart
and otherwise `None` (`[]` from `release_all`), and blocking releases no longer
sleep. `close(drain=True)` instead lets consumers keep waiting until the queue
is empty; calling `close()` again ends the drain. Queued groups are not
discarded: they can still be readied, released, cancelled or expired.

```python
while (group := queue.release(block=True)) is not None:   # Python 3.9+
    handle(group)
```

### Observability

`on_event(event, group)` is called for `admitted`, `ready`, `waiting`,
`released`, `cancelled` and `expired`. `queue.metrics()` returns a dict with
`admitted`, `released`, `cancelled`, `expired`, `rejected`, `groups`,
`members`, `ready`, `wait_seconds_total`, `wait_seconds_max`,
`oldest_wait_seconds`, `head_blocked_seconds` (how long the current strict head
has held back a ready group) and `head_blocked_seconds_total`. Hooks run while
the queue lock is held, so keep them quick and do not wait on other threads in
them; their exceptions are logged to the `tito` logger and ignored.

### Snapshot and restore

```python
queue.close()                                  # no more admissions or sleepers
state = json.dumps(queue.snapshot())
queue = TitoQueue.restore(json.loads(state))   # pass on_expire/on_event again
```

The snapshot keeps groups, readiness, priority, quorum, sequence numbers,
limits, time waited and remaining ttl; downtime does not count against either
timer. It does not keep blocked callers, hooks, metrics, the closed flag or
uncollected expired groups. Stop consumers before snapshotting, or a group
released afterwards will come back on restore. For a JSON round trip, ids and
members must be strings or numbers.

### Typing

The package ships `py.typed`. `TitoQueue[str, int]` is a queue of `str` members
with `int` group ids, so a type checker catches a swapped id and member.

## ⚡ asyncio

`AsyncTitoQueue` takes the same options and follows the same rules.
`admit`, `release` and `release_all` are coroutines; everything else is an
ordinary call.

```python
from tito import AsyncTitoQueue

async def consume(queue: AsyncTitoQueue):
    while (group := await queue.release(block=True)) is not None:
        await handle(group)

queue = AsyncTitoQueue(maxsize=100)
await queue.admit("g", ["a"], block=True)
```

As with the threaded queue, `release()` without `block=True` does not wait.
Cancelling a waiting `release` never consumes a group, and cancelling a waiting
`admit` never admits one. Use one queue from one event loop.

## 🛡️ Invariants

These hold for both queues and are checked by randomised and concurrency
stress tests ([`tests/test_invariants.py`](tests/test_invariants.py)):

1. A queued group is never split: every member maps to it until all leave together.
2. A group departs at most once: released, cancelled or expired.
3. `release()` returns only a ready group: every member, unless it has a `quorum`.
4. Strict order releases only the head of the line (priority, then arrival).
5. Configured `maxsize` and `max_members` are never exceeded.

## 📚 API

| Call | Purpose |
| ---- | ------- |
| `admit(group_id, members)` | Admit a group; members enter together. |
| `mark_ready(member)` / `mark_group_ready(group_id)` | Signal readiness. |
| `mark_waiting(member)` | Take a member's readiness back; its group keeps its place, but cannot depart until the member is ready again. |
| `peek()` / `release()` / `release_all()` | Inspect or release departing groups. |
| `release(block=True, timeout=None)` / `release_all(block=True, timeout=None)` | Sleep until a group can depart instead of polling; give up after `timeout` seconds and return `None` / `[]`. |
| `cancel(group_id)` / `clear()` | Withdraw waiting groups without releasing them; a cancelled group still leaves as a whole. |
| `close(drain=False)`, `closed` | Stop admission and wake blocked callers. |
| `expire()` | Expire overdue groups and collect them. |
| `metrics()`, `snapshot()`, `TitoQueue.restore(state)` | Observe, save and rebuild the queue. |
| `get(group_id)`, `group_of(member)`, `groups`, `len(queue)`, `member in queue` | Inspection; `get` and `group_of` return `None` for groups that are not waiting. |

Invalid operations (empty groups, duplicate group ids or members, unknown
members, unhashable group ids or members, a `timeout` that is negative or
given without `block=True`) raise [`TitoError`](#-errors--debugging).

A `Group` returned by `admit()`, `get()`, `release()` or `cancel()` is a plain object you can keep and inspect:

| Call | Purpose |
| ---- | ------- |
| `members`, `ready_members`, `waiting_members` | Membership in admission order. |
| `is_ready`, `ready_count` | Whether the whole group may depart, and how far along it is. |
| `sequence` | Arrival order assigned at admission. |
| `priority`, `quorum`, `expired` | The group's optional settings, and whether its ttl ran out. |
| `mark_ready(member)` | Mark one member ready; returns whether the group is now ready. |
| `mark_waiting(member)` | Take one member's readiness back. |
| `len(group)`, `iter(group)`, `member in group` | Inspection. |

## ⚡ Complexity

For a group of `k` members, with `n` groups waiting and `m` total queued members.
Figures are for default options: with a `ttl`, or a non-zero priority in strict
order, admission and removal also cost O(log n) heap work, and `metrics()` is O(1)
apart from expiring overdue groups.

| Operation | Strict order | Relaxed order |
| --------- | ------------ | ------------- |
| `admit()` | O(k) | O(k) |
| `mark_ready()` | O(1) | O(1) |
| `mark_waiting()` | O(1) | O(1) amortised |
| `mark_group_ready()` | O(k) | O(k) |
| `get()` | O(1) | O(1) |
| `peek()` | O(1) | O(log n) amortised |
| `release()` | O(k) | O(k + log n) amortised |
| `cancel()` | O(k) amortised | O(k) amortised |
| `clear()` | O(m) | O(m) |
| `ready_members` / `waiting_members` | O(k) | O(k) |

<details>
<summary>How the queue stays this cheap</summary>

A strict-order queue always releases the head of the line, so it keeps no
ready index at all — becoming ready costs no memory, and only a constant-time
check for blocked consumers. A non-strict queue keeps ready groups in an
arrival-ordered heap, so a long-blocked group at the head is never rescanned,
and the stale entries left by groups that departed or stopped being ready are
compacted away so the heap cannot grow without bound.

Each group stores its members once in admission order plus one hash table
carrying the per-member ready flag, so a fully ready group does not hold a
second copy of its membership. `TitoQueue` and `Group` both use `__slots__`.

</details>

## 🔒 Immutability

`TitoQueue.strict_order` and `Group.sequence` are read-only: both select how
the queue indexes groups, so changing them after admission would corrupt the
release order.

## 🧵 Thread safety

`TitoQueue` and `Group` are thread-safe (for coroutines, see
[asyncio](#-asyncio)). Every public operation is atomic, so
concurrent producers and consumers can share one queue without external
locking:

- exactly one caller ever receives a given group from `release()`, `cancel()`,
  `clear()` or `release_all()`;
- concurrent `mark_ready()` calls count each member once and notify the queue
  once, even when several threads complete the same group;
- once `mark_waiting(member)` returns, that member's group cannot depart until
  the member is marked ready again;
- concurrent `admit()` calls get distinct, arrival-ordered sequence numbers,
  and duplicate group ids or members are still rejected.

Consumers do not need to poll: `release(block=True)` sleeps until a group can
depart. Each change that lets a group depart — a group becoming ready, a
cancelled head of the line, or a consumer releasing the head in front of
other ready groups — wakes one blocked consumer rather than all of them. A
`timeout` lets a consumer notice when it is time to stop:

```python
import threading

stop = threading.Event()

def consume(queue):
    while not stop.is_set():
        group = queue.release(block=True, timeout=1.0)  # None after 1 s idle
        if group is not None:
            handle(group)  # your code
```

A queue and the groups it has admitted share one reentrant lock, so marking a
member ready and the queue bookkeeping it triggers are a single atomic step.
A group keeps that shared lock after it departs, so calls on a released group
briefly contend with its former queue.

> ⚠️ Compound read-then-act sequences are not atomic as a whole: `peek()`
> followed by `release()` may observe different groups. Use `release()`
> directly, or hold your own lock around the sequence.

## 🌍 Examples in 13 languages

The same discipline written from scratch in thirteen popular languages lives in
[`examples/`](examples/README.md) — C, C++, C#, Go, Java, JavaScript, Kotlin,
PHP, Python, Ruby, Rust, Swift and TypeScript. Each one implements the core
API (admission, readiness, release, withdrawal and inspection) without thread
safety, blocking release or the [optional features](#-optional-features), and
prints the same output. [Why, per language](examples/README.md#why-the-ports-are-single-threaded).

## 🌐 Demo website

[charles2ke.github.io/TITO](https://charles2ke.github.io/TITO/) is a playground
for the queue: admit groups, mark members ready and release them under either
ordering policy, while a transcript shows the Python call behind each click and
what it returns. The site is [`index.html`](index.html) and the files in
[`site/`](site/): plain HTML, CSS and JavaScript with no build step, which
GitHub Pages serves from `main` as they are. To preview it locally:

```bash
python -m http.server   # then open http://localhost:8000/
```

The queue behind it, [`site/tito.js`](site/tito.js), is a JavaScript port that
raises the package's error messages and prints its `repr()` output. It covers
the core API with default options.

## ✅ Requirements & tests

Python 3.9 or newer. No third-party dependencies.

```bash
python -m unittest discover -s tests   # the library's own test suite
python examples/practical_usage.py     # five realistic scenarios, end to end
```

`tests/test_site.py` also checks the demo website. Its two tests that run
`site/tito.js` against the package, call for call, are skipped when Node.js is
not installed.

## 📖 Further reading

- [`docs/technical-disclosure.md`](docs/technical-disclosure.md) — the
  algorithm described in detail.
- [`docs/prior-art.md`](docs/prior-art.md) — how TITO compares to known
  techniques.

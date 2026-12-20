from itertools import chain, repeat

import trio


async def scheduler_trace():
    """Returns a scheduler-dependent value we can use to check determinism."""
    trace = []

    async def tracer(name):
        for i in range(10):
            trace.append((name, i))
            await trio.sleep(0)

    async with trio.open_nursery() as nursery:
        for i in range(5):
            nursery.start_soon(tracer, i)

    return tuple(trace)


def test_the_trio_scheduler_is_not_deterministic(monkeypatch):
    async def trace_with_batch_flip(flip_at):
        # Start after Trio's startup batches. The five tracers then run in
        # ten consecutive batches, with one RNG decision per batch.
        draws = chain(repeat(0.75, flip_at), (0.25,), repeat(0.75))
        with monkeypatch.context() as patch:
            patch.setattr(trio._core._run._r, "random", draws.__next__)
            return await scheduler_trace()

    traces = []
    for flip_at in range(10):
        traces.append(trio.run(trace_with_batch_flip, flip_at))
    assert len(set(traces)) == len(traces)


def test_the_trio_scheduler_is_deterministic_if_seeded(monkeypatch):
    monkeypatch.setattr(trio._core._run, "_ALLOW_DETERMINISTIC_SCHEDULING", True)
    traces = []
    for _ in range(10):
        state = trio._core._run._r.getstate()
        try:
            trio._core._run._r.seed(0)
            traces.append(trio.run(scheduler_trace))
        finally:
            trio._core._run._r.setstate(state)

    assert len(traces) == 10
    assert len(set(traces)) == 1

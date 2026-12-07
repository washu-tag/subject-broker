import asyncio
import itertools

import pytest

from scout_subject_broker import labels
from scout_subject_broker.labels import Outcome, assign
from scout_subject_broker.resolver import AmbiguousPatient, LakeUnavailable

from .conftest import StubResolver, label_counts


async def _seed(pool, patient_id: str, label: str) -> None:
    async with pool.connection() as conn:
        await conn.execute(
            "INSERT INTO subject_label (label) VALUES (%s) ON CONFLICT DO NOTHING",
            (label,),
        )
        await conn.execute(
            "INSERT INTO patient_identifier (patient_id, subject_label) VALUES (%s, %s)",
            (patient_id, label),
        )


class _HeldResolver:
    """Answers from `answers`. A lookup of an ID in `held` sets `started[id]`, then
    waits until the test sets `release[id]`."""

    def __init__(self, answers: dict[str, set[str]], held: list[str]) -> None:
        self.answers = answers
        self.started = {pid: asyncio.Event() for pid in held}
        self.release = {pid: asyncio.Event() for pid in held}

    async def linked_ids(self, patient_id: str) -> frozenset[str]:
        if patient_id in self.release:
            self.started[patient_id].set()
            await self.release[patient_id].wait()
        return frozenset(self.answers[patient_id])


async def test_new_then_known(pool):
    resolver = StubResolver()
    first = await assign(pool, resolver, "123", "M")
    assert first.outcome is Outcome.NEW
    second = await assign(pool, resolver, "123", "M")
    assert second == labels.Assignment(first.label, Outcome.KNOWN)
    assert resolver.calls == ["123"]


async def test_linked_ids_get_the_label_at_once(pool):
    resolver = StubResolver([{"A", "B"}])
    a = await assign(pool, resolver, "A", "M")
    assert label_counts() == (1, 2)
    b = await assign(pool, resolver, "B", "M")
    assert b == labels.Assignment(a.label, Outcome.KNOWN)
    assert resolver.calls == ["A"]


async def test_linked_after_label(pool):
    resolver = StubResolver()
    a = await assign(pool, resolver, "A", "M")
    resolver.answers["B"] = frozenset({"A", "B"})
    b = await assign(pool, resolver, "B", "M")
    assert b == labels.Assignment(a.label, Outcome.LINKED)
    assert label_counts() == (1, 2)


async def test_split_takes_earliest_label(pool):
    await _seed(pool, "A", "M00000001")
    await asyncio.sleep(0.01)
    await _seed(pool, "B", "M00000002")
    resolver = StubResolver([{"A", "B", "C", "D"}])
    result = await assign(pool, resolver, "C", "M")
    assert result == labels.Assignment("M00000001", Outcome.SPLIT)
    b = await assign(pool, resolver, "B", "M")
    assert b == labels.Assignment("M00000002", Outcome.KNOWN)
    d = await assign(pool, resolver, "D", "M")
    assert d == labels.Assignment("M00000001", Outcome.KNOWN)


async def test_lake_ids_are_normalized(pool):
    await _seed(pool, "123456789", "M00000001")
    resolver = StubResolver()
    resolver.answers["1234567"] = frozenset({"1234567", " 123456789 "})
    result = await assign(pool, resolver, "1234567", "M")
    assert result.label == "M00000001"
    assert label_counts() == (1, 2)


async def test_label_collision_is_retried(pool, monkeypatch):
    digits = itertools.chain([1, 1, 2])
    monkeypatch.setattr(labels, "_random_digits", lambda: next(digits))
    resolver = StubResolver()
    assert (await assign(pool, resolver, "A", "M")).label == "M00000001"
    assert (await assign(pool, resolver, "B", "M")).label == "M00000002"


async def test_label_space_exhausted(pool, monkeypatch):
    monkeypatch.setattr(labels, "_random_digits", lambda: 7)
    resolver = StubResolver()
    await assign(pool, resolver, "A", "M")
    with pytest.raises(RuntimeError):
        await assign(pool, resolver, "B", "M")
    assert label_counts() == (1, 1)


async def test_ambiguous_creates_nothing(pool):
    resolver = StubResolver()
    resolver.answers["A"] = AmbiguousPatient()
    with pytest.raises(AmbiguousPatient):
        await assign(pool, resolver, "A", "M")
    assert label_counts() == (0, 0)


async def test_lake_unavailable_creates_nothing(pool):
    resolver = StubResolver()
    resolver.down = True
    with pytest.raises(LakeUnavailable):
        await assign(pool, resolver, "A", "M")
    assert label_counts() == (0, 0)


async def test_parallel_requests_for_linked_ids_get_one_label(pool):
    resolver = StubResolver([{"A", "B"}], delay=0.05)
    results = await asyncio.gather(
        *(assign(pool, resolver, pid, "M") for pid in ["A", "B"] * 8)
    )
    assert len({r.label for r in results}) == 1
    assert label_counts() == (1, 2)


async def test_link_between_lookups_gives_one_label(pool):
    # A is looked up before the lake links A and B, B after; B's label is saved first.
    resolver = _HeldResolver({"A": {"A"}, "B": {"A", "B"}}, held=["A"])
    a = asyncio.create_task(assign(pool, resolver, "A", "M"))
    await resolver.started["A"].wait()
    b = await assign(pool, resolver, "B", "M")
    resolver.release["A"].set()
    assert await a == labels.Assignment(b.label, Outcome.KNOWN)
    assert label_counts() == (1, 2)


async def test_link_seen_by_a_known_id_is_saved(pool):
    # A and a first request for B are looked up before the lake links A and B. A second
    # request for B is looked up after, and finds B labeled by the first.
    resolver = _HeldResolver({"A": {"A"}, "B": {"A", "B"}}, held=["A", "B"])
    a = asyncio.create_task(assign(pool, resolver, "A", "M"))
    await resolver.started["A"].wait()
    b = asyncio.create_task(assign(pool, resolver, "B", "M"))
    await resolver.started["B"].wait()
    await _seed(pool, "B", "M00000001")
    resolver.release["B"].set()
    assert await b == labels.Assignment("M00000001", Outcome.KNOWN)
    resolver.release["A"].set()
    assert await a == labels.Assignment("M00000001", Outcome.KNOWN)
    assert label_counts() == (1, 2)


async def test_parallel_requests_for_one_unknown_id_get_one_label(pool):
    resolver = StubResolver(delay=0.05)
    results = await asyncio.gather(
        *(assign(pool, resolver, "A", "M") for _ in range(16))
    )
    assert len({r.label for r in results}) == 1
    assert label_counts() == (1, 1)

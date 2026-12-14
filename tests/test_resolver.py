import asyncio
import gc
import json
import logging
import time

import pytest

from scout_subject_broker.app import build_resolver
from scout_subject_broker.config import settings
from scout_subject_broker.resolver import (
    AmbiguousPatient,
    FixtureResolver,
    LakeUnavailable,
    TrinoResolver,
    linked_ids_sql,
)


class FakeLake:
    """Answers from one (scout_patient_id, consistent, mpi, epic_mrn) row per patient,
    and records the PatientIDs of each query. Queries wait while `gate` is clear."""

    def __init__(self, *patients, error: Exception | None = None) -> None:
        self.patients = patients
        self.error = error
        self.gate: asyncio.Event | None = None
        self.calls: list[list[str]] = []
        self.running = self.peak = 0

    async def query(self, sql, params):
        ids = params[: len(params) // 2]
        assert sql == linked_ids_sql(len(ids)) and params == ids * 2
        self.calls.append(ids)
        self.running += 1
        self.peak = max(self.peak, self.running)
        try:
            if self.gate:
                await self.gate.wait()
            if self.error:
                raise self.error
            wanted = set(ids)
            return [(*p, [p[2], p[3]]) for p in self.patients if wanted & {p[2], p[3]}]
        finally:
            self.running -= 1


def _gated(*patients) -> FakeLake:
    lake = FakeLake(*patients)
    lake.gate = asyncio.Event()
    return lake


class TestTrinoResolver:
    async def test_one_patient(self):
        lake = FakeLake(("sp1", True, "1234567", "123456789"))
        resolver = TrinoResolver(lake.query)
        assert await resolver.linked_ids("1234567") == {"1234567", "123456789"}
        assert lake.calls == [["1234567"]]

    async def test_missing_id_type_is_skipped(self):
        lake = FakeLake(("sp1", True, "1234567", None))
        assert await TrinoResolver(lake.query).linked_ids("1234567") == {"1234567"}

    async def test_unknown_patient(self):
        assert await TrinoResolver(FakeLake().query).linked_ids("1") == frozenset()

    async def test_inconsistent_patient_links_nothing(self):
        lake = FakeLake(("sp1", False, "1234567", "123456789"))
        assert await TrinoResolver(lake.query).linked_ids("1234567") == frozenset()

    async def test_two_patients_are_ambiguous(self):
        lake = FakeLake(("sp1", True, "1", "2"), ("sp2", False, "3", "1"))
        with pytest.raises(AmbiguousPatient):
            await TrinoResolver(lake.query).linked_ids("1")

    async def test_query_failure_is_unavailable(self):
        lake = FakeLake(error=RuntimeError())
        with pytest.raises(LakeUnavailable) as caught:
            await TrinoResolver(lake.query).linked_ids("1")
        assert isinstance(caught.value.__cause__, RuntimeError)

    async def test_patient_ids_waiting_together_share_a_query(self):
        lake = _gated(("sp1", True, "1", "2"), ("sp3", True, "3", None))
        resolver = TrinoResolver(lake.query, concurrency=1)
        first = asyncio.create_task(resolver.linked_ids("9"))
        await asyncio.sleep(0.01)
        rest = asyncio.gather(*(resolver.linked_ids(p) for p in ("1", "2", "3", "4")))
        await asyncio.sleep(0.01)
        lake.gate.set()
        assert await first == frozenset()
        assert await rest == [{"1", "2"}, {"1", "2"}, {"3"}, frozenset()]
        assert lake.calls == [["9"], ["1", "2", "3", "4"]]

    async def test_each_patient_id_gets_its_own_answer(self):
        lake = _gated(
            ("sp1", True, "1", "2"), ("sp2", True, "3", "1"), ("sp5", True, "5", None)
        )
        resolver = TrinoResolver(lake.query, concurrency=1)
        first = asyncio.create_task(resolver.linked_ids("0"))
        await asyncio.sleep(0.01)
        ambiguous = asyncio.create_task(resolver.linked_ids("1"))
        other = asyncio.create_task(resolver.linked_ids("5"))
        await asyncio.sleep(0.01)
        lake.gate.set()
        await first
        with pytest.raises(AmbiguousPatient):
            await ambiguous
        assert await other == {"5"}
        assert lake.calls == [["0"], ["1", "5"]]

    async def test_a_repeated_patient_id_is_looked_up_once(self):
        lake = _gated(("sp1", True, "1", "2"))
        resolver = TrinoResolver(lake.query, concurrency=1)
        first = asyncio.create_task(resolver.linked_ids("0"))
        await asyncio.sleep(0.01)
        both = asyncio.gather(resolver.linked_ids("1"), resolver.linked_ids("1"))
        await asyncio.sleep(0.01)
        lake.gate.set()
        await first
        assert await both == [{"1", "2"}, {"1", "2"}]
        assert lake.calls == [["0"], ["1"]]

    async def test_a_query_starts_at_once_when_none_is_running(self):
        resolver = TrinoResolver(FakeLake().query, batch_delay=10)
        async with asyncio.timeout(1):
            assert await resolver.linked_ids("1") == frozenset()

    async def test_a_query_beside_a_running_one_waits_for_the_delay(self):
        lake = _gated()
        resolver = TrinoResolver(lake.query, concurrency=2, batch_delay=0.2)
        first = asyncio.create_task(resolver.linked_ids("1"))
        await asyncio.sleep(0.01)
        second = asyncio.create_task(resolver.linked_ids("2"))
        await asyncio.sleep(0.05)
        third = asyncio.create_task(resolver.linked_ids("3"))
        await asyncio.sleep(0.05)
        assert lake.calls == [["1"]]
        await asyncio.sleep(0.25)
        assert lake.calls == [["1"], ["2", "3"]]
        lake.gate.set()
        await asyncio.gather(first, second, third)

    async def test_queries_wait_for_a_free_slot(self):
        lake = _gated()
        resolver = TrinoResolver(lake.query, concurrency=2, batch_delay=0)
        lookups = []
        for i in range(5):
            lookups.append(asyncio.create_task(resolver.linked_ids(str(i))))
            await asyncio.sleep(0.01)
        assert lake.running == 2
        lake.gate.set()
        await asyncio.gather(*lookups)
        assert lake.peak == 2
        assert lake.calls == [["0"], ["1"], ["2", "3", "4"]]

    async def test_a_query_carries_at_most_batch_size_patient_ids(self):
        lake = _gated()
        resolver = TrinoResolver(lake.query, concurrency=1, batch_size=2)
        first = asyncio.create_task(resolver.linked_ids("0"))
        await asyncio.sleep(0.01)
        rest = asyncio.gather(*(resolver.linked_ids(str(i)) for i in range(1, 6)))
        await asyncio.sleep(0.01)
        lake.gate.set()
        await first
        await rest
        assert lake.calls == [["0"], ["1", "2"], ["3", "4"], ["5"]]

    async def test_lookups_beyond_the_queue_are_turned_away(self):
        lake = _gated()
        resolver = TrinoResolver(lake.query, concurrency=1, queue_size=1)
        running = asyncio.create_task(resolver.linked_ids("1"))
        waiting = asyncio.create_task(resolver.linked_ids("2"))
        await asyncio.sleep(0.01)
        with pytest.raises(LakeUnavailable):
            await resolver.linked_ids("3")
        lake.gate.set()
        assert await running == frozenset()
        assert await waiting == frozenset()
        assert lake.calls == [["1"], ["2"]]

    async def test_timeout_includes_the_wait_for_a_query(self):
        lake = _gated()
        resolver = TrinoResolver(lake.query, concurrency=1, lookup_timeout=0.05)
        running = asyncio.create_task(resolver.linked_ids("1"))
        await asyncio.sleep(0.01)
        with pytest.raises(LakeUnavailable) as caught:
            await resolver.linked_ids("2")
        assert isinstance(caught.value.__cause__, TimeoutError)
        with pytest.raises(LakeUnavailable):
            await running

    async def test_a_lookup_past_its_deadline_starts_no_query(self):
        lake = _gated()
        resolver = TrinoResolver(lake.query, concurrency=1, lookup_timeout=0.1)
        running = asyncio.create_task(resolver.linked_ids("1"))
        await asyncio.sleep(0.01)
        expired = asyncio.create_task(resolver.linked_ids("2"))
        await asyncio.sleep(0.01)
        lake.gate.set()
        # Blocks the loop past both deadlines, so the slot frees before they fire.
        time.sleep(0.15)  # noqa: ASYNC251
        await asyncio.gather(running, expired, return_exceptions=True)
        assert lake.calls == [["1"]]

    async def test_an_error_set_before_a_cancel_is_not_logged(self, caplog):
        lake = _gated()
        lake.error = RuntimeError("1")
        lookup = asyncio.create_task(TrinoResolver(lake.query).linked_ids("1"))
        await asyncio.sleep(0.01)
        lake.gate.set()
        await asyncio.sleep(0)
        lookup.cancel()
        await asyncio.gather(lookup, return_exceptions=True)
        del lookup
        gc.collect()
        assert not [r for r in caplog.records if r.name == "asyncio"]

    async def test_an_error_that_beats_the_timeout_is_not_logged(self, caplog):
        lake = _gated()
        lake.error = RuntimeError("1")
        resolver = TrinoResolver(lake.query, lookup_timeout=0.1)
        lookup = asyncio.create_task(resolver.linked_ids("1"))
        await asyncio.sleep(0.01)
        lake.gate.set()
        # Blocks the loop past the deadline, so the error and the timeout land together.
        time.sleep(0.15)  # noqa: ASYNC251
        await asyncio.gather(lookup, return_exceptions=True)
        del lookup
        gc.collect()
        assert not [r for r in caplog.records if r.name == "asyncio"]

    async def test_a_timed_out_query_keeps_its_slot_until_it_stops(self):
        stopped = asyncio.Event()
        running = peak = 0

        async def query(sql, params):
            nonlocal running, peak
            running += 1
            peak = max(peak, running)
            try:
                if params[0] == "slow":
                    try:
                        await asyncio.sleep(10)
                    except asyncio.CancelledError:
                        await stopped.wait()
                        raise
                return []
            finally:
                running -= 1

        resolver = TrinoResolver(query, concurrency=1, lookup_timeout=0.2)
        with pytest.raises(LakeUnavailable):
            await resolver.linked_ids("slow")
        second = asyncio.create_task(resolver.linked_ids("fast"))
        await asyncio.sleep(0.05)
        assert running == 1 and not second.done()
        stopped.set()
        assert await second == frozenset()
        assert peak == 1

    def test_built_from_the_settings(self, monkeypatch):
        for name, value in {
            "resolver": "trino",
            "lookup_concurrency": 2,
            "lookup_batch_delay": 0.5,
            "lookup_batch_size": 3,
            "lookup_queue_size": 7,
            "lookup_timeout": 9.0,
        }.items():
            monkeypatch.setattr(settings, name, value)
        resolver = build_resolver()
        assert isinstance(resolver, TrinoResolver)
        assert (
            resolver._concurrency,
            resolver._batch_delay,
            resolver._batch_size,
            resolver._queue_size,
            resolver._lookup_timeout,
        ) == (2, 0.5, 3, 7, 9.0)


class TestFixtureResolver:
    def _write(self, tmp_path, data) -> FixtureResolver:
        path = tmp_path / "patients.json"
        path.write_text(json.dumps(data))
        return FixtureResolver(path)

    async def test_linked_group(self, tmp_path):
        resolver = self._write(tmp_path, {"patients": [["1234567", " 123456789 "]]})
        assert await resolver.linked_ids("123456789") == {"1234567", "123456789"}

    async def test_unknown(self, tmp_path):
        resolver = self._write(tmp_path, {"patients": [["1"]]})
        assert await resolver.linked_ids("2") == frozenset()

    async def test_ambiguous(self, tmp_path):
        resolver = self._write(tmp_path, {"patients": [["1", "2"], ["2", "3"]]})
        with pytest.raises(AmbiguousPatient):
            await resolver.linked_ids("2")

    async def test_unavailable(self, tmp_path):
        resolver = self._write(tmp_path, {"patients": [["1"]], "unavailable": True})
        with pytest.raises(LakeUnavailable):
            await resolver.linked_ids("1")

    async def test_edits_apply_without_restart(self, tmp_path):
        resolver = self._write(tmp_path, {"patients": []})
        assert await resolver.linked_ids("1") == frozenset()
        self._write(tmp_path, {"patients": [["1", "2"]]})
        assert await resolver.linked_ids("1") == {"1", "2"}

    @pytest.mark.parametrize("content", [None, "not json", "[]"])
    async def test_unreadable_file_is_unavailable(self, tmp_path, content):
        path = tmp_path / "patients.json"
        if content is not None:
            path.write_text(content)
        with pytest.raises(LakeUnavailable):
            await FixtureResolver(path).linked_ids("1")

    def test_startup_warns_that_links_come_from_the_file(
        self, tmp_path, monkeypatch, caplog
    ):
        path = str(tmp_path / "patients.json")
        monkeypatch.setattr(settings, "resolver", "fixture")
        monkeypatch.setattr(settings, "fixture_path", path)
        assert isinstance(build_resolver(), FixtureResolver)
        [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert warning.fixture_path == path

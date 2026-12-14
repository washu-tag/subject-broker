"""Finds the patient IDs the lake links to a PatientID."""

import asyncio
import json
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from .metrics import LAKE_QUERY_DURATION, LAKE_QUERY_SIZE
from .patient_ids import normalize


class AmbiguousPatient(Exception):
    """The PatientID matches more than one lake patient."""


class LakeUnavailable(Exception):
    """The lake couldn't answer, so no label may be created."""


class Resolver(Protocol):
    async def linked_ids(self, patient_id: str) -> frozenset[str]:
        """IDs the lake links to `patient_id`, possibly including it; empty for an
        unknown or inconsistent patient."""


def linked_ids_sql(count: int) -> str:
    """The patients whose MPI or Epic MRN is one of `count` PatientIDs, which are
    passed twice, with every ID each patient has."""
    marks = ", ".join(["?"] * count)
    return f"""
SELECT scout_patient_id, bool_and(consistent), max(mpi), max(epic_mrn),
       array_distinct(array_agg(mpi) || array_agg(epic_mrn))
FROM delta.app_views.patient_id_links
WHERE scout_patient_id IN (
    SELECT scout_patient_id
    FROM delta.app_views.patient_id_links
    WHERE mpi IN ({marks}) OR epic_mrn IN ({marks})
)
GROUP BY scout_patient_id
"""


def _links(patient_id: str, rows: Sequence[tuple]) -> frozenset[str]:
    matches = [row for row in rows if patient_id in row[4]]
    if len(matches) > 1:
        raise AmbiguousPatient
    if not matches:
        return frozenset()
    _, consistent, mpi, epic_mrn, _ = matches[0]
    if not consistent:
        return frozenset()
    return frozenset(i for i in (mpi, epic_mrn) if i)


# Returns a query's rows. Once cancelled, it cancels the query and returns only when
# the query has stopped.
Query = Callable[[str, Sequence[Any]], Awaitable[list[tuple]]]


@dataclass(eq=False)
class _Lookup:
    future: asyncio.Future[frozenset[str]]
    deadline: float


class TrinoResolver:
    """Looks up the PatientIDs that wait at the same time in one query.

    A query starts as soon as a PatientID arrives while none is running. While some
    are running, the next starts once the oldest waiting PatientID has waited
    `batch_delay` seconds, so PatientIDs that arrive together share it. At most
    `concurrency` queries run at once, each for at most `batch_size` PatientIDs, and
    a lookup that would leave more than `queue_size` waiting is turned away. A
    lookup's timeout includes its wait, and a query stops when the last lookup in it
    times out.
    """

    def __init__(
        self,
        query: Query,
        concurrency: int = 4,
        batch_delay: float = 0.25,
        batch_size: int = 200,
        queue_size: int = 1000,
        lookup_timeout: float = 20.0,
    ) -> None:
        self._query = query
        self._concurrency = concurrency
        self._batch_delay = batch_delay
        self._batch_size = batch_size
        self._queue_size = queue_size
        self._lookup_timeout = lookup_timeout
        self._waiting: dict[str, list[_Lookup]] = {}
        self._waiting_count = 0
        self._waiting_since = 0.0
        self._running = 0
        self._timer: asyncio.TimerHandle | None = None
        self._queries: set[asyncio.Task] = set()

    async def linked_ids(self, patient_id: str) -> frozenset[str]:
        loop = asyncio.get_running_loop()
        lookup = _Lookup(loop.create_future(), loop.time() + self._lookup_timeout)
        if not self._waiting:
            self._waiting_since = loop.time()
        self._waiting.setdefault(patient_id, []).append(lookup)
        self._waiting_count += 1
        self._schedule()
        queue_full = self._waiting_count > self._queue_size
        if queue_full and self._withdraw(patient_id, lookup):
            raise LakeUnavailable
        try:
            async with asyncio.timeout_at(lookup.deadline):
                return await lookup.future
        except TimeoutError as exc:
            if lookup.future.done() and not lookup.future.cancelled():
                lookup.future.exception()  # an answer that lost the race with the timeout
            raise LakeUnavailable from exc
        finally:
            self._withdraw(patient_id, lookup)

    def _withdraw(self, patient_id: str, lookup: _Lookup) -> bool:
        lookups = self._waiting.get(patient_id, [])
        if lookup not in lookups:
            return False
        lookups.remove(lookup)
        if not lookups:
            del self._waiting[patient_id]
        self._waiting_count -= 1
        return True

    def _schedule(self) -> None:
        loop = asyncio.get_running_loop()
        while self._waiting and self._running < self._concurrency:
            start = self._waiting_since + self._batch_delay
            if self._running and loop.time() < start:
                if self._timer is None:
                    self._timer = loop.call_at(start, self._timer_fired)
                return
            self._start_query()

    def _timer_fired(self) -> None:
        self._timer = None
        self._schedule()

    def _start_query(self) -> None:
        now = asyncio.get_running_loop().time()
        batch: dict[str, list[_Lookup]] = {}
        while self._waiting and len(batch) < self._batch_size:
            patient_id = next(iter(self._waiting))
            lookups = self._waiting.pop(patient_id)
            self._waiting_count -= len(lookups)
            live = [lk for lk in lookups if not lk.future.done() and lk.deadline > now]
            if live:
                batch[patient_id] = live
        if batch:
            self._running += 1
            task = asyncio.create_task(self._run(batch))
            self._queries.add(task)
            task.add_done_callback(self._queries.discard)

    async def _run(self, batch: dict[str, list[_Lookup]]) -> None:
        deadline = max(lookup.deadline for lks in batch.values() for lookup in lks)
        try:
            async with asyncio.timeout_at(deadline):
                rows = await self._timed(list(batch))
            for patient_id, lookups in batch.items():
                try:
                    links = _links(patient_id, rows)
                except AmbiguousPatient:
                    _settle(lookups, error=AmbiguousPatient)
                else:
                    _settle(lookups, result=links)
        except LakeUnavailable as exc:
            _fail(batch, exc.__cause__ or exc)
        except Exception as exc:  # noqa: BLE001
            _fail(batch, exc)
        finally:
            self._running -= 1
            self._schedule()

    async def _timed(self, patient_ids: list[str]) -> list[tuple]:
        LAKE_QUERY_SIZE.observe(len(patient_ids))
        start = time.monotonic()
        result = "error"
        try:
            rows = await self._query(linked_ids_sql(len(patient_ids)), patient_ids * 2)
            result = "ok"
            return rows
        except Exception as exc:
            raise LakeUnavailable from exc
        finally:
            LAKE_QUERY_DURATION.labels(result=result).observe(time.monotonic() - start)


def _settle(
    lookups: list[_Lookup],
    result: frozenset[str] = frozenset(),
    error: type[Exception] | None = None,
) -> None:
    for lookup in lookups:
        if lookup.future.done():
            continue
        if error:
            lookup.future.set_exception(error())
        else:
            lookup.future.set_result(result)


def _fail(batch: dict[str, list[_Lookup]], cause: BaseException) -> None:
    for lookups in batch.values():
        for lookup in lookups:
            if not lookup.future.done():
                error = LakeUnavailable()
                error.__cause__ = cause
                lookup.future.set_exception(error)


class FixtureResolver:
    """Reads linked-ID groups from a JSON file, for testing without a lake.

    The file holds `{"patients": [["<id>", ...], ...], "unavailable": false}`, one
    list of IDs per patient. It's re-read on every lookup, so edits apply at once;
    `"unavailable": true` makes every lookup fail as if the lake were down.
    """

    def __init__(self, path: Path) -> None:
        self._path = path

    def _groups(self) -> list[frozenset[str]]:
        try:
            data = json.loads(self._path.read_text())
            if data.get("unavailable"):
                raise LakeUnavailable
            return [
                frozenset(normalize(str(i)) for i in group)
                for group in data.get("patients", [])
            ]
        except (OSError, ValueError, AttributeError, TypeError) as exc:
            raise LakeUnavailable from exc

    async def linked_ids(self, patient_id: str) -> frozenset[str]:
        matches = [g for g in self._groups() if patient_id in g]
        if len(matches) > 1:
            raise AmbiguousPatient
        return matches[0] if matches else frozenset()

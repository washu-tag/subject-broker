# ADR 0002: Lake Lookups Are Batched

**Date:** 2026-12
**Status:** Proposed
**Decision Owner:** TAG Team

## Context

A PatientID with no label costs a lake lookup (ADR 0001). The lookup reads the whole table
behind the `patient_id_links` app view twice: once to find the patients whose MPI or Epic
MRN is the PatientID, and once for those patients' other IDs. The table has one row per
report, so on a large lake a lookup reads tens of millions of rows and takes several
seconds with Trino otherwise idle. It costs about the same whether it looks for one
PatientID or hundreds.

The indexing plugin asks for many labels at once when it indexes a set of studies. With
one query per PatientID, those queries compete for Trino's CPUs and wait for each other,
and most pass the lookup timeout and get 503.

A table keyed by ID would make each lookup cheap
([washu-tag/scout#1189](https://github.com/washu-tag/scout/issues/1189)). Batching works
around slow lookups in large patient mapping tables, and doesn't depend on that table.

## Decision

The broker looks up the PatientIDs that wait at the same time in one query. The query
matches them all and returns every ID of each matched patient, so the broker answers each
PatientID from the shared scan as it would from a query of its own, including a 409 for
one that matches two patients.

Several queries run at once, up to a limit:

- When none is running, a query starts as soon as a PatientID arrives, so a lone lookup
  waits for nothing.
- While some are running, the next starts once the oldest waiting PatientID has waited a
  short delay, so PatientIDs that arrive together share it.
- A query carries at most a set number of PatientIDs, and the broker turns a lookup away
  with 503 when too many are waiting.

Each request keeps its own timeout, which counts its wait for a query. A query stops when
the last request in it times out, and when it fails, every request in it gets 503.

The timeouts, the number of queries, the delay and both limits are settings, which the
chart exposes as named values.

## Consequences

- A burst of first-seen PatientIDs costs one scan per query rather than one per PatientID.
- A request waits for another query to finish only when every slot is busy. Batching keeps
  requests inside the lookup timeout only while one scan takes well under half of it, and
  the scan grows with the lake.
- A failed or slow query fails every PatientID in it.
- A PatientID that arrives while a query runs waits up to the batch delay, even with Trino
  idle.

## Alternatives Considered

### A longer lookup timeout

Requests would wait out the queue rather than fail, but each still costs a full scan, so a
burst takes as long as all its scans, a few at a time.

### One query at a time

The fewest scans, but a PatientID that arrives during a scan waits for that scan to finish
before its own starts.

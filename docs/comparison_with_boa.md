# The Same Import With BOA and With the Framework

## Overview

A frequent question is why an import should use this framework when it can be written "simply" with BOA (`vm.tools.boa`). This page answers it with one task, implemented twice:

* [examples/comparison/import_with_boa.py](../examples/comparison/import_with_boa.py): BOA only, written with care
* [examples/comparison/import_with_framework.py](../examples/comparison/import_with_framework.py): the framework

Both scripts are complete and solve the same task. The BOA version is not a straw man: it handles every requirement and marks each place where its author has to know something about USM with a `PITFALL` comment.

## 1. The Task

Import servers from the staging type `XStageServer` (source `CMDB`) into `Server`:

1. Find the server by `serialNo`; create it if it does not exist.
2. Write the trimmed name. A record without a name is rejected and must not leave a half-created server behind.
3. Link the `SystemType` by name; create it if it does not exist, only once even if several records bring the same new type.
4. Set `status` to `ACTIVE` on new servers only.
5. Write the result back to the staging record (`importStatus`, `importMessage`).
6. Commit every 500 records.
7. Deactivate active servers that were not delivered, but not those whose record failed.

These are the requirements of an ordinary production import, not a constructed edge case.

## 2. Result in Numbers

| | BOA | Framework |
|---|---|---|
| Lines of code (without comments and docstrings) | 71 | 47 |
| Places that need USM knowledge (`PITFALL`) | 7 | 0 |
| Queries for the servers of 500 records | one `find` per record | one `in()` query |
| Queries for the system types of 500 records | one `find` per distinct type | one `in()` query |

The line count is not the main difference. The difference is what the author has to know and get right, see the next section.

## 3. Requirement by Requirement

| Requirement | BOA: what the author must do | Framework |
|---|---|---|
| Find or create the server | Build the condition by hand (see pitfall 1), remember servers of this run in a dict (pitfall 2), decide what to do with duplicates (pitfall 3) | `match_key=True` |
| Reject a record without a name | Validate *before* creating anything (pitfall 4); otherwise remove the new server | `processor_func` raising `ValidationError`; the new server is removed |
| Find or create the system type | Same as the server, plus a second dict | `RelationField(..., on_not_found_create=...)` |
| Status only on new servers | `create(status=...)` | `StaticField(..., processor_func=only_on_create)` |
| Write back the result | `try`/`except` around every record, counters | hooks `on_record_processed` / `on_record_failed` |
| Commit every 500 | count, `doCommitResume()`, clear the dicts (pitfall 5) | `run(chunk_size=500)` |
| Deactivate the rest | collect monikers, also of failed records (pitfall 6); only after a complete run (pitfall 7) | `Reconciler` |

## 4. The Pitfalls

What the BOA author has to know. Each point is handled once in the framework and covered by its tests.

1. **Keyword queries use `like`.** `Server.findFirst(serialNo=serial)` builds `serialNo like '...'` instead of `==` as soon as the value contains `%` or `_` (see `boa.query`). `%` in the value is then a wildcard, and so is `_` if the database follows SQL `LIKE`: a serial number `AB_12` could also match `ABX12`. The condition has to be built by hand with `getAsQueryLiteral`.
2. **New objects of the run.** `find` queries the database; to include objects created in the transaction and not yet committed, BOA offers `findFirst(_with_new=True)`. It searches all new objects of the transaction on every call, which gets slower the longer the run. Without it, or a dict of your own, two records with the same serial number in one commit window can create two servers.
3. **Duplicates go unnoticed.** `findFirst` returns the first match. If two servers have the same serial number, the import updates one of them and nobody notices. The framework fails the record (`MultipleRecordsFoundError`) and logs it.
4. **No rollback per record.** After a rollback the USM transaction cannot be used any more. Whatever a failed record created has to be removed by hand, so the order "validate, then create" matters.
5. **What happens after a commit.** Remembered objects are only needed until the next commit; afterwards `find` sees them. The dicts are cleared after every commit.
6. **Failed records protect their server.** A failed record means the server was delivered; it must not be deactivated just because the record had an error.
7. **Reconciliation only after a complete run.** If the import aborts, the set of delivered servers is incomplete; deactivating would hit servers that are still valid.

## 5. Performance

The BOA version issues one `find` per record for the server, and one per distinct system type and commit window. The framework in chunk mode loads the servers and the system types of a chunk with one `in()` query each and then works from its cache (see [performance.md](performance.md)).

The difference grows with the number of records and of `RelationField`s. On a production-like import of about 52,000 records the framework took 24 minutes with one lookup per record and under 6 minutes with chunk mode and the lookup optimizations. The BOA version was not measured; it works with one lookup per record, like the first run.

## 6. Testing

The processor and the factory of the framework version run unchanged against the fakes in `tests/lib` (see `tests/unit`): a test feeds staging records in and checks the servers that come out, without a USM server. The BOA version can only be tested against a running USM.

## 7. Improvements Reach Every Import

Every import built on the framework profits from an improvement of the framework without being changed, or with a small change. The work on chunk mode is an example:

| Improvement | Change needed in an import |
|---|---|
| Lookups of a whole chunk with one `in()` query instead of one `find` per record | `run(chunk_size=500)` instead of `run()` |
| `RelationField`s with `target_lookup_field` are prefetched as well | none |
| New objects of the run are found without searching all new objects of the transaction on every lookup | none |
| Fewer accesses to the `VM` proxy in the hot paths | none |
| Lookup conditions with a correctly escaped literal (a `'` in the value no longer breaks the query) | none |
| A computed lookup value (`lookup_value_func`) can be prefetched | `prefetch=True` on the field |

With BOA the same knowledge has to be built into every script by hand, and every script has to be changed and tested again for each improvement.

The other side: a bug in the framework affects every import as well. That is why every change is covered by the tests in `tests/unit`, and an import that subclasses the framework should use the documented hooks and fields rather than its internals.

## 8. When BOA Is Enough

* One-off data corrections, a few hundred records, no reconciliation.
* Scripts that read or report, but do not import.
* Logic that does not fit "one staging record, one target", such as aggregations across many objects.

Even then the pitfalls above apply as soon as objects are found and created in the same run.

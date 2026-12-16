# Chunk Processing: Design Notes

Development notes on chunk mode: why it exists, how it works inside, which decisions were made and why, and what was measured. How to *use* chunk mode is described in [performance.md](../performance.md). Open work and open questions are in [TODO.md](../../TODO.md).

Developed against USM 5.5 HF06 (Jython 2.7); the API reference used is USM 5.3 HF10.

## 1. Goal

The business logic keeps running per staging record; reading and looking up are bundled:

1. Read a chunk of staging records (e.g. 500).
2. Load the targets and related objects of the whole chunk with a few `in()` queries.
3. Run the processors record by record, mostly from the cache.
4. Commit once per chunk.

## 2. Where the Round Trips Come From

Without chunk mode a record costs:

| Place | Cost per record | Status |
|---|---|---|
| Target lookup (`get_bo` → `find`) | 1 query | prefetched per chunk |
| `RelationField` lookup via `target_lookup_field` | 1 query per field | prefetched per chunk |
| `RelationField` lookup via `target_lookup_func` / `processor_func` | 1 query per field | cached per chunk, not prefetched |
| `RelationProcessorFactoryBase` source and target lookup | 2 queries | cached per chunk, not prefetched |
| `link_nm` → `getCollection()` | loads the collection on first access | open (`withResolved`) |
| `createFilterForNewObjects` | scans the new objects of the transaction; grows with the transaction | only after an empty lookup |
| `Reconciler.run` → `findBObjectMoniker` | 1 query per deactivated object | open |

## 3. How It Works

### Main loop

`AbstractFactory._process_in_chunks` (used by `process_all(..., chunk_size=n)` and `ImportOrchestrator.run(chunk_size=n)`):

1. `chunked()` reads up to `n` records; on an `ApiBOIterator` the read increment is set to `n`.
2. `prefetch(tr, chunk)` fills the `LookupCache`. If it raises, the error is logged and the chunk is processed with single lookups.
3. Every record goes through the normal row pipeline.
4. `tr.doCommitResume()`, then the cache is cleared.
5. At the end the lookup statistics are logged (see [performance.md](../performance.md)).

`commitedAfter` is not used in chunk mode; the loop commits itself.

### LookupCache

* An entry is keyed by `(BO type name, condition string, TRL type)` and holds `(bo or None, is_more)`. Because the key is the exact condition string, an entry is only used for the very lookup it was made for; if a computed value differs between prefetch and mapping, the prefetched entry is simply not used.
* Entries come from three sources: `find` results, `prefetch_equal` (the `in()` queries) and `add_created` (objects the framework created: new targets, `on_not_found_create`). `discard` removes an object again, e.g. a new target removed after a `ValidationError`.
* `in()` queries are split into parts of `IN_BATCH_SIZE = 500` values (assumption; no documented USM limit, Oracle allows 1000).
* The database may compare more loosely than Python (case, trailing blanks). `prefetch_equal` therefore stores a result only if it is unambiguous on the Python side; everything else is left to `find`. Assumption: the database is at most as loose as lower-casing and stripping.
* Several matches are stored as ambiguous; `strict` lookups then raise `MultipleRecordsFoundError` as before.

### Prefetch

`MappingProcessorFactory.prefetch` works in two stages:

1. **Targets:** reads the match key of every record of the chunk (with its `processor_func` only if the field has `prefetch=True`) and loads the targets with one `in()` query per target type, key attribute and TRL.
2. **Related objects:** computes the lookup values of every `RelationField` with `target_lookup_field` and loads them the same way. A `lookup_value_func` runs ahead only with `prefetch=True`; it gets a `LookupContext` with the target from stage 1 (`None` for a new target). If it raises, that lookup is left to `find`.

Not prefetched: `target_lookup_func`, `processor_func` on a `RelationField`, `ChainedRelationField`, `StaticRelationField`, `RelationProcessorFactoryBase`.

### Lookup order in `get_bo`

1. Cache hit → return the object.
2. `find` in the database.
3. Only if nothing was found (also for a cached "not found"): `createFilterForNewObjects`.

### Access to `VM`

In a library `VM` is a proxy (`vm.core.upperframe`) that walks the Python stack up to the workflow script on every access. The framework therefore

* takes `LOG_*` and `TRL_*` as module constants from `de.usu.s3.api.Application`;
* resolves `VM` once per run via `vm.core.api.getVM` and binds it per thread (`bound_vm`); framework code uses `_vm()`;
* uses `vm.core.api.getTransaction` in `ImportOrchestrator` when no `tr` is given;
* can drop unimportant log messages before they reach USM (`set_log_level`).

Assumption: `getVM`/`getTransaction` exist in `vm.core.api` in USM 5.5 as in the 5.3 reference; otherwise the slow but correct proxy is used.

## 4. Decisions

* **No rollback per record.** After `doRollBack` the USM transaction cannot be used any more (observed); in chunk mode every open record of the chunk would be affected. Instead all field values are computed first (`map_value`) and only then written (`set_target_value`); a new target is removed with `remove()` on a `ValidationError`.
* **Prefetch is an optimization only.** Every prefetch failure falls back to `find`; the result of an import must not depend on it.
* **The exact condition string as cache key** instead of normalized values: no own model of the database's comparison rules, and a cache entry can never answer a different lookup.
* **`createFilterForNewObjects` only after an empty lookup.** Thread dumps showed it walking an internal map of the transaction on every call (`S3Transaction.selectNewlyCreated`), and the transaction grows over the run. Objects the framework creates are registered in the cache instead. As in BOA's `findFirst`, an object from the database wins over a new one.
* **`prefetch` is switched per field**, not per factory: whether a function may run twice depends on the function, and with rules each processor decides for its own fields. A factory-wide switch was tried first; a measurement run without it fell back to one `find` per record unnoticed.
* **Literals via `getAsQueryLiteral`** (`query_literal`, `string_literal`, `equals_condition`) instead of formatting `'%s'`: a `'` in a value no longer breaks the query.
* **Commit settings left alone.** `setValidateOnCommit` and `setRunSaveWorkflowOnCommit` are `False` by default since VM 5.0. `setCollectTouchedObjects(False)` would save work but disables propagation; that is a decision per import, not for the framework.

## 5. Measurements

### Production-like import, about 52,000 staging records (11.12.2026)

Without reconciliation and follow-up workflows; two factories.

| Run | Factory 1 | Factory 2 | Total |
|---|---|---|---|
| without chunks | 4:48 | 19:26 | 24:14 |
| chunks, first version | 3:50 | 16:13 | 20:03 |
| chunks, after the `get_bo` and `VM` changes | 0:51 | 4:54 | 5:45 |

Thread dumps of the first chunk version (script thread 60–90 % on the CPU):

* Factory 1 (20 samples): 10× `find` of a relation (including the JDBC rollback when the session is released), 3× `createFilterForNewObjects`, 3× logging via the `VM` proxy.
* Factory 2 (40 samples): 32× `createFilterForNewObjects`, almost always in `S3Transaction.selectNewlyCreated`.

After the `get_bo` and `VM` changes (40 samples, Factory 2): no `createFilterForNewObjects` and no `VM` proxy any more; the script thread used about 11 % of a core. Remaining: 22× `find` for a detail relation looked up via `target_lookup_func`, 11× `link_nm` → `getCollection()`, 3× commit. All objects existed already (`new-object checks: 0`). The relation prefetch was built after this measurement.

### Run with objects to create (16.12.2026)

Several hundred target objects of all involved types were deleted before the run; the run was limited to part of the staging records, so the times are not comparable with the table above. Everything was created again; no errors were found.

| | Factory 1 | Factory 2 |
|---|---|---|
| Duration | 0:29 | 1:51 |
| cache hits | 97,127 | 155,351 |
| finds | 0 | 97 |
| new-object checks | 100 | 1,679 |
| registered new objects | 100 | 1,679 |
| prefetch queries | 206 | 312 |

* The path for new objects (`add_created`, `on_not_found_create`, search in new objects) ran under real load for the first time.
* `new-object checks` equals `registered new objects`: every search in the new objects found nothing and led to exactly one creation; later records got the new object from the cache. This speaks against duplicates within the run (a count per key in the database is still to be done).
* Assumption: the 97 `find`s in Factory 2 are computed lookup values (`lookup_value_func`) of new targets, which have no target yet during the prefetch.

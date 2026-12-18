# TODO

Open bugs, known errors and planned changes of the framework. User-facing behaviour is documented in `docs/`; this list is for development.

## Planned changes

* **Target information only in processors.** `target_bo_name`, `source_key` and `target_key` on `MappingProcessorFactory` and processors without `Meta.target_bo_name` or match key are deprecated (warning in `MappingProcessorFactory._warn_deprecated_mapping`). Next step: remove the arguments and the fallbacks in `_setup_mapping`, `_get_match_spec` and `resolve_target` (also removes the known error "`generate_key()` is `None`"), and make a processor without `Meta.target_bo_name` or match key an error when the factory is created. Rework `RelationProcessorFactoryBase` the same way: its BO names and key attributes are factory class attributes today, so rules cannot select processors for different source or target types.
* **Prefetch collections** (`ApiBOIterator.withResolved`) for `RelationField`s on CollectionLinks: `link_nm` loads the collection of every target with one query per record (measured in a production-like import).
* **Key blocks for new objects** (`makeKeyReservation`, `getBusinessKeyBlock` with `createBOWithKeyBlock`): after the prefetch it is known how many objects of a chunk are new.
* **`updateOnDatabase` for reconciler and status marking**: bulk updates directly in the database. Only for generic types with an integer primary key; bypasses the ORM, whether history and workflows run is not known (probably not). Use selectively.
* **Reconciler without one query per deactivated object**: `Reconciler.run` collects monikers and loads every object to deactivate again with `findBObjectMoniker`.
* **Retry a chunk record by record when its commit fails**, to isolate the failing record. Today the error aborts the import.
* **Prefetch for `RelationProcessorFactoryBase`**: source and target lookups are only cached within a chunk, not prefetched.
* **Prefetch for `ChainedRelationField`**: the chained factories look up record by record.
* **Prefetchable lookups instead of `processor_func`** (only if the current gains are not enough): lookups in a `processor_func` are neither cached nor prefetched, because the framework does not know what the result depends on. Preferred: extend the declarative lookup forms the framework can prefetch safely, e.g. a composite key (equality on several attributes, loaded with `in()` and matched in Python). Free hints from the script (a cache key function for memoizing per chunk, or a batch loader `values -> {value: bo}`) are possible but put correctness on the script author: a wrong hint links wrong objects silently, and a batch loader has to handle ambiguous matches, case and collation itself. First check which patterns the `processor_func`s of real imports use.

## Known errors

* **`generate_key()` is `None` when the target type is only defined on the factory.** A processor without `Meta.target_bo_name` in a factory with `target_bo_name` creates new targets with `createBO(tr, None)`. Whether Jython treats `None` as `false` or raises is not verified. Not fixed on purpose (see "Target information only in processors"); marked `# KNOWN ERROR` in `MappingProcessorFactory.resolve_target`.
* **A new target is not removed when the record fails with an exception other than `ValidationError`** (e.g. an error in `pre_process()`/`post_process()`). `MappingProcessorFactory.run_processor` removes it only on `ValidationError`; the half-mapped target is committed.
* **Prefetch ignores `prepare_source_record`.** `_prefetch_targets` reads the match key and evaluates the rules on the raw repository record. If the hook changes the key or the processor selection, the record falls back to a single `find` (correct, but slow).
* **`StaticRelationField` keeps a negative result.** `get_processed_value` caches whatever the first lookup returned, also `CLEAR_LINK` or `undefined` (both truthy). An object created later is never linked. The field also keeps the object across runs as long as the processor class lives (e.g. in a library module that stays loaded) – not verified in USM.
* **`FromAnywhere` docstring** says `callable_func(context)`, but the function is called as `func(context, None)`.
* **`RelationshipProcessor` does not keep `row_bo`.** `RelationProcessorFactoryBase.run_processor` passes the staging row as `row_bo`, but `AbstractProcessor.__init__` drops it; processors must override `__init__` to use it.

## Open questions

Design and measurements of chunk mode: `docs/design/chunk_processing.md`.

* **Duplicates after the run with objects to create (16.12.2026)**: count per key in the database for the newly created targets and related objects.
* **Limit of the `in()` list.** `LookupCache.IN_BATCH_SIZE = 500` is an assumption; whether chunks with 500 distinct values per query work has not been observed.
* **Does `withResolved` load the collections for `link_nm`?** Prerequisite for "Prefetch collections".
* **Does `find` see objects created in the transaction but not committed yet?** `get_bo` assumes it does not and searches them with `createFilterForNewObjects`.
* **Cached objects after `doCommitResume` and `doRollBack(sp)`.** The cache is cleared after every commit; whether objects held elsewhere stay usable is unknown.
* **Case and trailing blanks of key attributes in the database.** `prefetch_equal` assumes the database compares at most as loosely as lower-casing and stripping (no accent-insensitive collation).
* **State of the transaction after a failed `doCommitResume`.**
* **One primary key lookup per processed record (observed in a production-like import, chunk mode).** The SQL trace shows a PK lookup for every record, also for targets that do not change; no `UPDATE` and no history entries follow. The framework calls `setValue`/`setObject` on every mapped field without comparing (`PlainField.set_target_value`, `RelationField.set_target_value`), so one candidate is the ORM checking written objects at commit. Other candidates: iterators that load objects one by one by PK after reading the keys, or lazy loading. To check:
  1. Which table do the lookups hit (target, staging, related objects)?
  2. When do they run: during processing or bundled at the commit?
  3. Do they disappear with `set_target_value` disabled for a test run?

  Worth optimizing only if their total time (count × average duration) is a relevant share of the chunk time. If `setValue` is the cause, skip it only where no ORM cast is involved: both values are strings and equal, or both `None`; write in every other case (an unneeded write is harmless, a skipped one is not). Re-implementing the ORM casts for a full comparison is out of scope. Alternative for all types: let the ORM cast on an unregistered object (`ApiBOType.createBOWithoutRegister`) and compare the result; whether that casts identically and has no side effects is not known.
* **`ValidationError` edge cases without rollback**: objects already created in `map_value` (`on_not_found_create`, `ChainedRelationField`) remain when a later field fails; a `ValidationError` in `pre_process`/`post_process` leaves values already written on an existing target. Does this occur in practice?

* **Skipped records do not protect their targets from reconciliation.** A target whose record is skipped (`should_process`, no matching rule, `ifUpdate`) is not in the active keys and is deactivated if it is in the baseline, while the target of a *failed* record is protected. Intended?

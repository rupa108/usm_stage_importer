# TODO

Open bugs, known errors and planned changes of the framework. User-facing behaviour is documented in `docs/`; this list is for development.

## Planned changes

* **Target information only in processors.** Deprecate `target_bo_name`, `source_key` and `target_key` on `MappingProcessorFactory`; the target type belongs in the processor's `Meta`, the key in a `match_key` field. Rework `RelationProcessorFactoryBase` the same way: its BO names and key attributes are factory class attributes today, so rules cannot select processors for different source or target types.
* **Remove the deprecated prefetch switches** `prefetch_processed_match_keys` and `prefetch_processed_lookups` on the factory (replaced by `prefetch=True` on the fields; they log a deprecation warning).
* **Prefetch collections** (`ApiBOIterator.withResolved`) for `RelationField`s on CollectionLinks: `link_nm` loads the collection of every target with one query per record (measured in a production-like import).
* **Key blocks for new objects; `updateOnDatabase` for reconciler and status marking** (step 5 of `docs/chunk_processing_plan.md`).
* **Prefetch for `RelationProcessorFactoryBase`**: source and target lookups are only cached within a chunk, not prefetched.

## Known errors

* **`generate_key()` is `None` when the target type is only defined on the factory.** A processor without `Meta.target_bo_name` in a factory with `target_bo_name` creates new targets with `createBO(tr, None)`. Whether Jython treats `None` as `false` or raises is not verified. Not fixed on purpose (see "Target information only in processors"); marked `# KNOWN ERROR` in `MappingProcessorFactory.resolve_target`.
* **A new target is not removed when the record fails with an exception other than `ValidationError`** (e.g. an error in `pre_process()`/`post_process()`). `MappingProcessorFactory.run_processor` removes it only on `ValidationError`; the half-mapped target is committed.
* **Prefetch ignores `prepare_source_record`.** `_prefetch_targets` reads the match key and evaluates the rules on the raw repository record. If the hook changes the key or the processor selection, the record falls back to a single `find` (correct, but slow).
* **`StaticRelationField` keeps a negative result.** `get_processed_value` caches whatever the first lookup returned, also `CLEAR_LINK` or `undefined` (both truthy). An object created later is never linked. The field also keeps the object across runs as long as the processor class lives (e.g. in a library module that stays loaded) – not verified in USM.
* **`FromAnywhere` docstring** says `callable_func(context)`, but the function is called as `func(context, None)`.
* **`RelationshipProcessor` does not keep `row_bo`.** `RelationProcessorFactoryBase.run_processor` passes the staging row as `row_bo`, but `AbstractProcessor.__init__` drops it; processors must override `__init__` to use it.

## Open questions

* **Skipped records do not protect their targets from reconciliation.** A target whose record is skipped (`should_process`, no matching rule, `ifUpdate`) is not in the active keys and is deactivated if it is in the baseline, while the target of a *failed* record is protected. Intended?

# MappingProcessorFactory Documentation

## Overview

The `MappingProcessorFactory` connects a source of staging records with one or more `MappingProcessor` classes. For every staging record it

1. selects the processor class (default processor or rules),
2. finds the target BO by the processor's match key, or creates it,
3. runs the processor (`pre_process()`, `process()`, `post_process()`),
4. counts the result and remembers the touched objects for reconciliation.

Factories are run by the `ImportOrchestrator` (see [import_orchestrator.md](import_orchestrator.md)). To link existing objects without mapping fields, see [relation_processing.md](relation_processing.md).

## 1. Creating a Factory

**Arguments:**
* **`repository`** (*AbstractRepository*): Provides the staging records, usually a `StagingRepository`.
* **`default_processor_class`** (*MappingProcessor subclass*): The processor for every record no rule matches.
* **`rules`** (*list of tuples*): `(matcher, processor_class)` tuples, see section 3.
* **`target_bo_name`**, **`source_key`**, **`target_key`** (*str*): Deprecated, see below.

Either `default_processor_class` or `rules` must be given.

**Example:**
```python
factory = MappingProcessorFactory(
    repository=StagingRepository("XStageServer", "importStatus == 'NEW'"),
    default_processor_class=ServerProcessor,
)
```

### Deprecated: Target Type and Key on the Factory

Every processor defines its target type in `Meta.target_bo_name` and its key with `match_key=True`. The factory arguments `target_bo_name`, `source_key` and `target_key` still work, but the factory logs a warning when it is created

* for each of these arguments that is given, and
* for each processor without `Meta.target_bo_name` or without a match key. Such a processor takes the target type and key from the factory; a processor selected by a rule also takes the target type of the `default_processor_class`.

Migration:

```python
# deprecated
class ServerProcessor(MappingProcessor):
    name = PlainField(source_field="NAME")

factory = MappingProcessorFactory(
    repository=StagingRepository("XStageServer"),
    default_processor_class=ServerProcessor,
    target_bo_name="Server", source_key="PK", target_key="xSourcePk",
)

# instead
class ServerProcessor(MappingProcessor):
    xSourcePk = PlainField(source_field="PK", match_key=True)
    name = PlainField(source_field="NAME")

    class Meta:
        target_bo_name = "Server"

factory = MappingProcessorFactory(
    repository=StagingRepository("XStageServer"),
    default_processor_class=ServerProcessor,
)
```

> **Note:** With `source_key`/`target_key` the key attribute is only searched, not written: a new target gets no key unless a field maps it, and is created again in the next run. A match key field writes the key like any other field.

## 2. Finding the Target

The target is searched with `<match key attribute> == <match key value>` in the processor's `Meta.target_bo_name`. The value is the staging field of the match key, transformed by its `processor_func` if there is one (see `LookupContext` in [mapping_processor.md](mapping_processor.md)).

| Situation | Result |
|---|---|
| exactly one target found | it is updated (`is_update`) |
| nothing found | a new target is created (`is_create`) |
| more than one target found | the record fails (`MultipleRecordsFoundError`) |
| match key value is empty | the record fails |
| the found target has an attribute `ifUpdate` and its value is false or empty | the record is skipped |

By default only currently valid targets are searched. With `Meta.include_inactive = True` expired ones are found as well (and then updated instead of created again).

> **Note:** Within one run a target created for an earlier record is found again, also before it is committed. Two staging records with the same key update the same target.

## 3. Rules: Several Processors in One Factory

If the records of one staging table need different processors, give the factory rules. A rule is a tuple `(matcher, processor_class)`; `matcher(staging_record)` returns `True` if the processor is responsible for the record.

```python
def record_type(*types):
    def matcher(record):
        return record.getBOField("TYPE").getValue() in types
    return matcher

factory = MappingProcessorFactory(
    repository=StagingRepository("XStageCi"),
    rules=[
        (record_type("server"), ServerProcessor),
        (record_type("client"), ClientProcessor),
    ],
    default_processor_class=OtherCiProcessor,   # optional
)
```

| Matching rules | Result |
|---|---|
| exactly one | its processor is used |
| none | `default_processor_class`; without one the record is skipped (warning) |
| more than one | the record fails (`AmbiguousProcessorError`) |

All matchers are evaluated for every record, the order of the rules does not matter.

Each processor has its own `Meta.target_bo_name` and its own match key, so one factory can fill several target types.

> **Note:** Matchers are called more than once per record (in chunk mode once more while the chunk is prefetched). They must only read the record and must not have side effects.

## 4. Hooks

Subclass the factory and override a hook to add logic around the processors. All hooks are optional; the base implementations do nothing (or pass the record through).

| Hook | Called | Typical use |
|---|---|---|
| `prepare_source_record(tr, row_bo)` | first, for every record. Return the record, or `None` to skip it | normalize values |
| `should_process(tr, source_record)` | after `prepare_source_record`. Return `False` to skip the record | filter records |
| `on_target_created(tr, target_bo, source_record)` | a new target was created, before the processor runs | set creation-only attributes |
| `on_target_found(tr, target_bo, source_record)` | an existing target was found, before the processor runs | |
| `build_processor(tr, processor_class, source_bo, target_bo, **kwargs)` | creates the processor instance | pass extra data to your processors |
| `on_record_processed(tr, record, result)` | the record was processed. `result.target`, `result.created` | mark the staging record as processed |
| `on_record_skipped(tr, record, result)` | the record was skipped. `result.reason` | |
| `on_record_failed(tr, record, exc)` | the record failed, after it was counted and logged | write the error back to the staging record; re-raise `exc` to abort the whole import |

**Example:**
```python
class ServerFactory(MappingProcessorFactory):
    def on_record_processed(self, tr, record, result):
        record.getBOField("importStatus").setValue("DONE")

    def on_record_failed(self, tr, record, exc):
        record.getBOField("importStatus").setValue("ERROR")
        record.getBOField("importMessage").setValue(unicode(exc)[:255])
```


## 5. Errors

A record **fails** if `ValidationError` or any other exception reaches the factory: from the target lookup, from `pre_process()`/`post_process()`, or a `ValidationError` from a field. Then

* the failure is counted (`failed_count`) and logged with the record;
* on a `ValidationError` a target that was created for this record is removed again; an existing target keeps its previous values if the error came from a field (values are only written after all fields were computed);
* `on_record_failed()` is called and the import continues with the next record.

A record is **skipped** if `prepare_source_record` returns `None`, `should_process` returns `False`, no processor matches or `ifUpdate` forbids the update. An error inside a single field function only skips that field (see [mapping_processor.md](mapping_processor.md), section 4).

> **Note:** There is no rollback per record. Changes that `pre_process()` or a field function already made to *other* objects remain when the record fails later.

After the run the counters `processed_count`, `skipped_count` and `failed_count` are available; `get_summary()` returns them as text.

## 6. Chunk Mode

With `chunk_size` the factory prefetches the lookups of a whole chunk and commits once per chunk. How it works, what is prefetched and how to read the lookup statistics: [performance.md](performance.md).

# Performance: Chunk Mode and Prefetching

## Overview

Most of the time of an import is spent on lookups: finding the target of each record and the objects its `RelationField`s link. Without chunk mode each lookup is a separate database query. Chunk mode loads them for many records at once.

Rules of thumb:

* Always run larger imports with `chunk_size` (e.g. `orchestrator.run(chunk_size=500)`).
* Prefer `target_lookup_field` over `target_lookup_func` and `processor_func` in `RelationField`s.
* Set `prefetch=True` on fields whose function has no side effects.
* Check the lookup statistics in the log after a test run.

## 1. How Chunk Mode Works

With `chunk_size` (`orchestrator.run(chunk_size=500)`) the records are processed in chunks:

1. read `chunk_size` staging records;
2. **prefetch**: load the targets and related objects of the whole chunk with a few `in()` queries;
3. process the records; lookups are answered from the prefetched objects;
4. commit; forget the prefetched objects.

Without `chunk_size` every lookup is a separate `find` and the commit interval is `commit_batch_size`. For larger imports chunk mode is much faster; `chunk_size=500` is a good start.

## 2. What Is Prefetched

| Lookup | Prefetched |
|---|---|
| target by match key without `processor_func` | yes |
| target by match key with `processor_func` | only with `prefetch=True` on the match key field |
| `RelationField` with `target_lookup_field` | yes |
| `RelationField` with `target_lookup_field` + `lookup_value_func` | only with `prefetch=True` on the field |
| `RelationField` with `target_lookup_func` | no; one `find` per distinct condition, the result is reused within the chunk |
| `RelationField` with `processor_func` | no; the function returns the object itself, the framework neither caches nor sees its lookups |
| `StaticRelationField` | no; looked up once, then kept on the field |
| `ChainedRelationField` | no; the chained factory looks up per record, the result is reused within the chunk |

`prefetch=True` makes the function run once more per record, before the mapping, with a `LookupContext`. Only set it for functions without side effects.

```python
class DetailProcessor(MappingProcessor):
    hash = PlainField("HASH", match_key=True)
    details = RelationField(
        "TEXT",
        target_bo_name="Detail",
        target_lookup_field="hash",
        lookup_value_func=detail_hash,
        prefetch=True,
    )
```

## 3. Checking the Effect

 after each factory a line like this is logged:

```
MappingProcessorFactory lookup statistics: cache hits: 50, finds: 25, new-object checks: 0,
registered new objects: 0, prefetch queries: 2, prefetched lookups: 26
```

* `finds`: lookups that went to the database one by one. If this number grows with the number of records, a lookup is not prefetched – check the table above.
* `prefetch queries`: `in()` queries; about one per chunk and prefetched lookup.
* `cache hits`: lookups answered without a database query.
* `registered new objects`: objects created in a chunk and reused by later records of the same chunk.

> **Note:** In chunk mode a commit happens after every chunk. A failure later in the run does not undo earlier chunks.

## 4. Functions That Run Before the Mapping

Prefetching computes lookup values before the records are mapped. These functions are therefore called more than once per record and must only read:

| Function | Runs ahead of the mapping |
|---|---|
| rule matchers | always in chunk mode |
| `processor_func` of the match key | always (to find the target); with `prefetch=True` once more during the prefetch |
| `lookup_value_func` | with `prefetch=True` |

Ahead of the mapping they get a `LookupContext` (see [mapping_processor.md](mapping_processor.md), section 5). If such a function raises during the prefetch, the lookup is simply done with a `find` later; the record is not affected.

## 5. Typical Causes of Slow Imports

| Symptom in the statistics | Cause | Remedy |
|---|---|---|
| `finds` about one per record | a relation uses `lookup_value_func` without `prefetch=True` | set `prefetch=True` if the function has no side effects |
| `finds` about one per record | `target_lookup_func` in a `RelationField` | use `target_lookup_field`, if needed with `lookup_value_func` |
| slow, but few `finds` | `processor_func` in a `RelationField`: its lookups do not appear in the statistics | use `target_lookup_field`, if needed with `lookup_value_func`, or cache inside the function |
| no statistics line at all | the import runs without `chunk_size` | pass `chunk_size` to `run()` |

Lookups the framework cannot see (your own `find`s in `pre_process()`, `post_process()` or field functions) are not prefetched. Cache their results yourself if they repeat, e.g. reference data in a module-level dict that is reset at the start of `main()`.

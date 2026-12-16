# ImportOrchestrator and Repositories

## Overview

The `ImportOrchestrator` runs a complete import: first all factories (import phase), then all reconcilers (reconciliation phase). The factories are described in [mapping_processor_factory.md](mapping_processor_factory.md), the processors in [mapping_processor.md](mapping_processor.md).

```python
set_log_domain("SERVER_IMPORT")

def main():
    server_factory = MappingProcessorFactory(
        repository=StagingRepository("XStageServer"),
        default_processor_class=ServerProcessor,
    )
    # ServerReconciler: a Reconciler with deactivate_record(), see reconciliation.md
    reconciler = ServerReconciler(ReconciliationBaseline("Server", "source == 'SCANNER'"))

    orchestrator = ImportOrchestrator(
        factories=[server_factory],
        reconcilers=[reconciler],
        tr=transaction,
    )
    orchestrator.run(chunk_size=500)

main()
```

## 1. `ImportOrchestrator`

**Arguments:**
* **`factories`** (*list*): The factories, run in this order.
* **`reconcilers`** (*list*, optional): The reconcilers, run in this order after all factories.
* **`tr`** (*ApiTransaction*): The transaction. Always pass `transaction` from the workflow script: without it the orchestrator has to determine the transaction itself, which is slow inside library code.

### `run(commit_batch_size=None, chunk_size=None)`

* **`chunk_size`** (*int*): Process the records in chunks with prefetching and one commit per chunk. Recommended for everything but tiny imports.
* **`commit_batch_size`** (*int*): Without `chunk_size`: commit every `commit_batch_size` records. Ignored with `chunk_size`.

**When is committed?**

| Arguments | Commits |
|---|---|
| `chunk_size` | after every chunk, after each phase |
| `commit_batch_size` only | every `commit_batch_size` records, after each phase |
| neither | after the import phase and after the reconciliation phase |

The factories share one transaction. A later factory therefore finds the objects an earlier one created, e.g. the second factory can link the objects the first one imported.

If a factory raises (e.g. because `on_record_failed` re-raised), the import is aborted and **no reconciler runs**. Records that failed normally (counted as failed) do not abort the import.

## 2. Repositories

### `StagingRepository`
Reads the records of a staging BOType.

**Arguments:**
* **`staging_bo_name`** (*str*): The staging BOType.
* **`condition`** (*str*): A query condition; empty for all records.

```python
StagingRepository("XStageServer", "importStatus == 'NEW' && source == 'SCANNER'")
```

### Own repositories
Subclass `AbstractRepository` and implement `get_unprocessed_records(tr)`. It returns the records to import, usually an `ApiBOIterator`. Without chunk mode, `commit_batch_size` needs an iterator with `commitedAfter()`; an `ApiBOIterator` has it.

```python
class LatestDeliveryRepository(AbstractRepository):
    def get_unprocessed_records(self, tr):
        delivery = get_latest_delivery(tr)
        return VM.getBOType("XStageServer").createIterator(tr, "deliveryId == %s" % delivery)
```

## 3. Reconciliation

Reconcilers run after all factories and deactivate target objects that were not delivered: [reconciliation.md](reconciliation.md).

## 4. Logging

* **`set_log_domain(name)`**: The log domain of all framework messages. Call it once at the top of the script.
* **`set_log_level(level)`**: Suppresses messages less important than `level` (e.g. `VM.LOG_INFO` to drop debug messages in production).
* **`log_(message, level, bo=None)`**: Logs like the framework does; with `bo` the message is attached to that object. `LOG_INFO`, `LOG_WARN`, `LOG_ERROR` and `LOG_EXCEPTION` are also printed to the console.

Each factory logs `--- Starting <Factory> ---`, every failed record with its error, and in chunk mode the lookup statistics (see [performance.md](performance.md)).

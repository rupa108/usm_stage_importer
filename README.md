# USM Stage Importer Framework

A framework for USM workflow scripts (Jython 2.7) that import data from staging tables into business objects. You describe *what* is mapped – declaratively, one class per target type – and the framework takes care of finding or creating the targets, error handling, commits, performance and the deactivation of objects that are no longer delivered.

## How an Import Works

```
staging table ──> Repository ──> Factory ──────────────> Processor ──> target object
                                 │ selects processor     │ maps fields, links related objects
                                 │ finds/creates target  │
                                 │ counts, logs, commits │
                                 v
                 ImportOrchestrator: runs all factories, then all reconcilers
                                 │
                                 v
                 Reconciler: deactivates targets that were not delivered
```

* A **processor** (`MappingProcessor`) describes how one staging record is mapped onto one target object: which field goes where, how values are transformed, which related objects are linked.
* A **factory** (`MappingProcessorFactory`) reads the staging records, selects the processor for each record, finds the target by the processor's match key or creates it, and runs the processor.
* The **orchestrator** (`ImportOrchestrator`) runs one or more factories in one transaction and then the reconcilers.
* A **reconciler** (`Reconciler`) deactivates the target objects that none of the factories touched.

## Quick Start

```python
from vm.XCustomerLib.stage_importer_framework import (
    MappingProcessor, MappingProcessorFactory, StagingRepository,
    ImportOrchestrator, Reconciler, ReconciliationBaseline,
    PlainField, StaticField, RelationField, FromSource, undefined, set_log_domain,
)

set_log_domain("SERVER_IMPORT")


def only_on_create(context, value):
    return value if context.is_create else undefined


class ServerProcessor(MappingProcessor):
    __processing_order__ = ("serialNo", "name", "systemType", "status")

    serialNo = PlainField(source_field="SERIAL", match_key=True)    # identifies the target
    name = PlainField(source_field="NAME", processor_func=lambda c, v: v.strip() if v else v)
    systemType = RelationField(                                     # ObjectLink to SystemType
        source_field="TYPE",
        target_bo_name="SystemType",
        target_lookup_field="name",
        on_not_found_create={"name": FromSource("TYPE")},
    )
    status = StaticField("ACTIVE", processor_func=only_on_create)

    class Meta:
        target_bo_name = "Server"


class ServerReconciler(Reconciler):
    def deactivate_record(self, tr, bo):            # how to deactivate is up to the project
        bo.getBOField("status").setValue("INACTIVE")


def main():
    factory = MappingProcessorFactory(
        repository=StagingRepository("XStageServer", "source == 'CMDB'"),
        default_processor_class=ServerProcessor,
    )
    reconciler = ServerReconciler(ReconciliationBaseline("Server", "status == 'ACTIVE'"))

    orchestrator = ImportOrchestrator(
        factories=[factory],
        reconcilers=[reconciler],
        tr=transaction,
    )
    orchestrator.run(chunk_size=500)

main()
```

What happens per staging record: the factory searches a `Server` with `serialNo == SERIAL`; if there is none, it creates one. The processor writes `name`, links the `SystemType` (creating it if needed) and sets `status` on new servers. Every 500 records are committed together. Finally all active servers that were not in the delivery get the status `INACTIVE`.

## Documentation

| Document | Topic |
|---|---|
| [docs/mapping_processor.md](docs/mapping_processor.md) | Processors and fields: mapping a staging record onto a target object |
| [docs/mapping_processor_factory.md](docs/mapping_processor_factory.md) | Factories: finding targets, rules, hooks, error handling |
| [docs/relation_processing.md](docs/relation_processing.md) | Linking existing objects from relationship rows |
| [docs/import_orchestrator.md](docs/import_orchestrator.md) | Running an import, commits, repositories, logging |
| [docs/reconciliation.md](docs/reconciliation.md) | Deactivating objects that are no longer delivered |
| [docs/performance.md](docs/performance.md) | Chunk mode, prefetching, lookup statistics |
| [docs/comparison_with_boa.md](docs/comparison_with_boa.md) | The same import with BOA and with the framework |

## Examples

| Script | Shows |
|---|---|
| [examples/example_simple.py](examples/example_simple.py) | the minimal import with reconciliation |
| [examples/example_processor.py](examples/example_processor.py) | `pre_process`/`post_process`, value transformation, find-or-create |
| [examples/example_match_key_processor.py](examples/example_match_key_processor.py) | a match key with `processor_func` |
| [examples/example_chained_relation.py](examples/example_chained_relation.py) | `ChainedRelationField` |
| [examples/example_factory_hooks.py](examples/example_factory_hooks.py) | factory hooks |
| [examples/example_relation.py](examples/example_relation.py) | relationship import |
| [examples/example_reconciliation.py](examples/example_reconciliation.py) | reconciliation variants |
| [examples/comparison/](examples/comparison/) | one server import twice: `import_with_boa.py` and `import_with_framework.py` |

## Installation

`stage_importer_framework.py` is a single module without dependencies outside USM. Put it into a USM script library and import from it in your workflow scripts; the import path depends on the library (the Quick Start assumes `vm.XCustomerLib`).

## Development

* Unit tests run outside USM against fakes of the USM API (`tests/lib`). In the root directory run

  ```console
  > jython run_tests.py
  ```

  Python 2.7 works as well, but Jython is closer to the runtime in USM.
* Open bugs, known errors and planned changes: [TODO.md](TODO.md).
* Design notes and measurements of chunk processing: [docs/design/chunk_processing.md](docs/design/chunk_processing.md).

# Reconciliation

## Overview

Reconciliation deactivates target objects that are no longer delivered (mark and sweep). Reconcilers are passed to the `ImportOrchestrator` and run after all factories (see [import_orchestrator.md](import_orchestrator.md)).

## 1. How It Works

1. **Mark:** during the import phase every processor remembers the objects it touched: its target, the objects linked by `RelationField`s and `ChainedRelationField`s, link objects of N:M relations and everything added with `add_touched_object()`. The keys of all factories are collected together.
2. **Sweep:** each reconciler reads its baseline (all objects that *should* have been delivered) and calls `deactivate_record()` for every object that was not touched.

## 2. `ReconciliationBaseline`

**Arguments:**
* **`target_bo_name`** (*str*): The BOType to reconcile.
* **`active_condition`** (*str*): Selects the objects this import is responsible for. Default: `"status == 'ACTIVE'"`.

> **Note:** The baseline decides what may be deactivated. Restrict it to what the delivery really covers. If a source system delivered only part of its data (e.g. some hosts were not scanned), exclude the rest in `active_condition`, otherwise it is deactivated.

## 3. `Reconciler`
How an object is deactivated differs from project to project (`validto`, a status, both, ...), so the `Reconciler` does not deactivate by itself: subclass it and override `deactivate_record(tr, bo)`. Creating a `Reconciler` without this override raises `NotImplementedError`, before the import runs.

```python
class FindingReconciler(Reconciler):
    def deactivate_record(self, tr, bo):
        bo.getBOField("statusBeforeClose").setValue(bo.getBOField("status").getValue())
        bo.getBOField("status").setValue("CLOSED")
```

If `deactivate_record()` raises, the reconciliation is aborted. After the run, `deactivated_count` holds the number of deactivated objects.

## 4. What Counts as Touched

| Record result | Target counts as touched |
|---|---|
| processed | yes |
| failed, existing target | yes: a record with an error does not deactivate its target |
| failed with `ValidationError`, new target | no (the target was removed again) |
| skipped (`should_process`, no matching rule, `ifUpdate`, ...) | no |

> **Note:** With `Meta.collect_bos = False` a processor collects nothing. Do not use it for a target type that a reconciler checks: all of its objects would be deactivated.

> **Note:** Objects you change or create yourself in `pre_process()`, `post_process()` or a field function are only protected if you register them with `add_touched_object()`.

## 5. Several Reconcilers

With several reconcilers the order can matter. Reconcile child objects before their parents if the child's baseline depends on the parent's status:

```python
orchestrator = ImportOrchestrator(
    factories=[finding_factory],
    reconcilers=[finding_detail_reconciler, finding_reconciler],   # details first
    tr=transaction,
)
```

## 6. Pitfalls

* Reconcilers only run if the import phase finished. An aborted import deactivates nothing.
* The keys are collected from **all** factories of the orchestrator: an object touched by any factory is protected in every reconciler.
* Relationship factories ([relation_processing.md](relation_processing.md)) protect both linked objects of every row they handle.

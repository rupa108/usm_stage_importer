# Relation Processing: Linking Existing Objects

## Overview

Some deliveries contain only relationships: one staging row per link between two objects that already exist, e.g. "system S-1 runs on host H-7". For these, a relationship factory finds both objects by their keys and a `RelationshipProcessor` links them. No fields are mapped and no objects are created.

**Which tool for which case:**

| Delivery | Use |
|---|---|
| the staging row describes an object, and a column names a related object | a `RelationField` in the object's `MappingProcessor` ([mapping_processor.md](mapping_processor.md)) |
| the related object must be created with several attributes and its own logic | a `ChainedRelationField` |
| the staging row only names two existing objects that are to be linked | a relationship factory (this document) |

## 1. Example

```python
class SystemToComponentProcessor(RelationshipProcessor):
    rel_attr_name = "compsystems"          # relation attribute on the source BO

class SystemToComponentFactory(RelationProcessorFactoryBase):
    # source BO: System with systemname == row.srcSystem
    source_bo_name = "System"
    source_bo_key_attribute = "systemname"
    stage_bo_source_attribute = "srcSystem"

    # target BO: Component with ident == row.tgtComponent
    target_bo_name = "Component"
    target_bo_key_attribute = "ident"
    stage_bo_target_attribute = "tgtComponent"

factory = SystemToComponentFactory(
    source_repository=StagingRepository("XStageSystemComponent"),
    default_processor_class=SystemToComponentProcessor,
)
ImportOrchestrator(factories=[factory], tr=transaction).run(chunk_size=500)
```

## 2. The Factory: `RelationProcessorFactoryBase`

Subclass it and define all six class attributes:

| Attribute | Meaning |
|---|---|
| `source_bo_name` | BOType of the object that holds the relation attribute |
| `source_bo_key_attribute` | attribute of the source BO that identifies it |
| `stage_bo_source_attribute` | staging field with the source BO's key value |
| `target_bo_name` | BOType of the linked object |
| `target_bo_key_attribute` | attribute of the target BO that identifies it |
| `stage_bo_target_attribute` | staging field with the target BO's key value |

**Arguments:**
* **`source_repository`** (*AbstractRepository*): Provides the relationship rows.
* **`default_processor_class`** (*RelationshipProcessor subclass*): Creates the link.
* **`rules`** (*list of tuples*): `(matcher, processor_class)`, as for the `MappingProcessorFactory` ([mapping_processor_factory.md](mapping_processor_factory.md), section 3).

The hooks `prepare_source_record`, `should_process`, `build_processor` and `on_record_*` work as described in [mapping_processor_factory.md](mapping_processor_factory.md), section 4. For conditions other than "key attribute equals staging value" override `get_source_condition(tr, row_bo)` or `get_target_condition(tr, row_bo)`; they return a query condition.

```python
class SystemToComponentFactory(RelationProcessorFactoryBase):
    ...
    def get_target_condition(self, tr, row_bo):
        # equals_condition quotes the value correctly
        return "%s && %s" % (
            equals_condition("ident", row_bo.getBOField("tgtComponent").getValue()),
            equals_condition("sourceSystem", row_bo.getBOField("source").getValue()),
        )
```

**Result per row:**

| Situation | Result |
|---|---|
| source and target found | the processor links them; processed |
| source or target not found | skipped |
| more than one source or target found | failed (`MultipleRecordsFoundError`) |
| no rule matches and no default processor | skipped |

## 3. The Processor: `RelationshipProcessor`

Subclass it and set **`rel_attr_name`**, the relation attribute on the source BO.

| `rel_attr_name` is | Effect |
|---|---|
| an ObjectLink | `source.rel_attr_name` is set to the target |
| a CollectionLink | the target is added to the collection if it is not contained yet; for N:M the link object counts as touched |

Existing links are never removed; that is a task for a reconciler ([reconciliation.md](reconciliation.md)).

`pre_process()` and `post_process()` work as for the `MappingProcessor`; `self.source` and `self.target` are the two BOs to link. The staging row is passed to the constructor as `row_bo`. To use it, store it in `__init__`, e.g. for attributes of an N:M link object:

```python
class ServiceLinkProcessor(RelationshipProcessor):
    rel_attr_name = "services"

    def __init__(self, tr, source_bo, target_bo, row_bo=None, **kwargs):
        super(ServiceLinkProcessor, self).__init__(tr, source_bo, target_bo, **kwargs)
        self.row_bo = row_bo

    def process(self):
        link = super(ServiceLinkProcessor, self).process()
        if link:
            link.getBOField("role").setValue(self.row_bo.getBOField("role").getValue())
        return link
```

## 4. Reconciliation and Performance

* Every handled row marks both the source and the target BO as touched, also if the processor fails. A reconciler on these types therefore does not deactivate them.
* In chunk mode the source and target lookups are cached within the chunk, but not prefetched: each distinct key costs one `find` per chunk.

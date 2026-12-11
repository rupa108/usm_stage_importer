# MappingProcessor Class Documentation

## Overview

The `MappingProcessor` class is the default implementation of the `AbstractProcessor` interface. It provides a declarative, metadata-driven approach to mapping fields from a source business object to a target business object. The class uses a metaclass-based system to automatically discover and manage field descriptors in a specific processing order.

Related documents: how processors are run and targets are found ([mapping_processor_factory.md](mapping_processor_factory.md)), linking existing objects ([relation_processing.md](relation_processing.md)), running an import ([import_orchestrator.md](import_orchestrator.md)), deactivating objects that are no longer delivered ([reconciliation.md](reconciliation.md)), chunk mode ([performance.md](performance.md)).

## 1. Declarative Field Mapping
The `MappingProcessor` uses declarative field descriptors to define how source fields map to target fields. You define fields as class attributes, and the metaclass automatically collects and orders them.

```python
class ExampleProcessor(MappingProcessor):
    pk = PlainField(source_field="ID", match_key=True)
    name = PlainField(source_field="NAME")
    status = StaticField(value="ACTIVE")
    
    class Meta:
        target_bo_name = "ExampleBO"
```
> **Note:** The variable name assigned to the fields, such as `pk`, `name`, and `status`, determines the target attribute name where the value is written.

## 2. Class Meta
The purpose of class Meta is to provide a place to store configuration or metadata about the processor. This metadata is used to configure the processor's behavior.
Currently the following options are supported:
- **`include_inactive`**: A boolean flag indicating whether to include inactive records in the processing. Defaults to `False`
- **`collect_bos`**: A boolean flag indicating whether to collect business objects seen during processing. This is required to be `True` if you want to use the reconsiliation functionality. You can set this to `False` in order to reduce memory usage if reconsiliation is not required. Defaults to `True`
- **`target_bo_name`**: The name of the target BOType. New targets are created in this type and existing ones are searched there. Always define it here and not on the factory: the factory arguments `target_bo_name`, `source_key` and `target_key` are deprecated.

> **Note:** A subclass that defines its own `class Meta` does **not** inherit any option of the parent's `Meta`. Repeat `target_bo_name` (and every other option you need). A subclass without `class Meta` gets a copy of the parent's.

```python
class ServerProcessor(MappingProcessor):
    code = PlainField(source_field="CODE", match_key=True)

    class Meta:
        target_bo_name = "Server"

class RetiredServerProcessor(ServerProcessor):
    class Meta:
        target_bo_name = "Server"   # must be repeated
        include_inactive = True
```

## 3. Processing Order Control
The `__processing_order__` attribute allows you to explicitly control the order in which fields are processed. This is essential when later fields depend on values of earlier fields.

```python
class OrderedProcessor(MappingProcessor):
    pk = PlainField(source_field="ID", match_key=True)
    status = StaticField(value="ACTIVE")
    name = PlainField(source_field="NAME")
    
    __processing_order__ = ("pk", "status", "name")
    
    class Meta:
        target_bo_name = "TargetBO"
```

**Without `__processing_order__`**, fields are processed in the order they were declared in the class (based on creation counter).

> **Note:** With `__processing_order__` **only the listed fields are mapped**. A field that is defined but missing from the tuple (also an inherited one) is silently ignored. A listed name without a field raises a `TypeError` when the class is defined.

## 4. Value transformation
You can apply transformations to values using the processor_func parameter in a field. This function is expected to have the following signature:
```python
def my_processing_func(context, value):
    ...
    return transformed_value
```
`contex` is an instance of `ProcessingContext` and `value` is what is extracted form the source. The return value will be written to the target field.

The special value `undefined` can be returned to indicate that the field should not be written to the target.
This is useful when you want to skip writing a field under certain conditions e.g. only write on create.

The special exception `ValidationError` can be raised to indicate that the value is invalid and processing of the current record should be aborted.

What happens if a function raises:

| Exception | Effect |
|---|---|
| `ValidationError` | The record fails. Nothing of the mapping is written; a target created for this record is removed again. The import continues with the next record. |
| any other exception | Only this field is skipped (warning and stack trace in the log). The other fields are written and the record counts as processed. |

```python
def check_serial(context, value):
    if not value:
        raise ValidationError("Serial number missing")
    return value.strip()
```

## 5. `ProcessingContext`

During field mapping, the `ProcessingContext` object provides access to runtime information and the current runtime state.

**Example:**

```python
def processor_func(context, source_value):
    source_bo = context.source # The stage record where information is extracted from
    target_bo = context.target # The target record where information is mapped to
    transaction = context.transaction # The transaction object
    
    target_is_created = context.is_create # True if the target record is being created
    target_is_updated = context.is_update # True if the target record is being updated
    
    # Since during the mapping phase the extracted values are not written directly to the target object,
    # but are stored internally. You can access allready processed field values with the `get_pending_value` method.
    pending_value = context.get_pending_value("other_field")
    
    # If you create or update objects here that is not handled by the mapping processor otherwise, you need to add them to the
    # context in order to be accounted for by the `Reconciler` in the reconciliation phase.
    context.add_touched_object(related_bo)
    ...
    # Do some processing
    return processed_value
```

### `LookupContext`: functions that run before the mapping
Some functions are called before there is a processor, to look something up:

* the `processor_func` of the **match key**: always, because its result is needed to find the target;
* a `lookup_value_func` of a `RelationField` with `prefetch=True`, in chunk mode (see `RelationField`).

They get a `LookupContext` instead of a `ProcessingContext`. It offers the same attributes, but:

* `context.processor` is `None` – use this to tell that the function runs ahead of the mapping;
* `context.target` is `None` if the target is not known yet (always for the match key);
* `context.is_create` is always `False`;
* `context.get_pending_value()` always returns `undefined`; `context.add_touched_object()` does nothing.

These functions are called a second time while mapping, so they must not have side effects (no counters, no changes to objects).

```python
def detail_hash(context, value):
    if value is None or context.target is None:
        return undefined
    return make_hash(value, context.target.getBOField("id").getValue())
```
## 6. Field Types
There are various field types that can be used to map fields from source to target.
### `PlainField`
Maps a simple field value from source to target with optional processing.

**Arguments:** 
* **`source_field`** (*str*): The name of the source field.
* **`processor_func`** (*callable*): A function for value transformation.
* **`match_key`** (*bool*): If True, this field is used to identify the target object. Processing in `processor_func()` is taken into account.
* **`prefetch`** (*bool*, only with `match_key=True`): In chunk mode the targets of a chunk are loaded with one `in()` query instead of one `find` per record. Default `None`: only without `processor_func`. `True`: also with a `processor_func`; it then runs twice per record (once ahead of the mapping with a `LookupContext`) and must be free of side effects. `False`: never.

**Example:**
```python
# Reads from source field "NAME", transforms it, and writes to target field `name`.
# Uses the transformed value for matching target object. If no match is found, a new object is created.
name = PlainField(
    source_field="NAME",
    processor_func=lambda ctx, val: val.upper(),
    match_key=True,
    prefetch=True,   # upper() has no side effects: load the targets per chunk
)
```

### `StaticField`
Sets a predefined static value on the target field.

**Arguments:**
* **`value`** (*any*): The value to be set to the target.
* **`processor_func`** (*callable*): A function for value transformation. (Why would one need this in a `StaticField`? Answer: e.g. for only_on_create logic.)

**Example:**
```python
status = StaticField(
    value="ACTIVE",
    processor_func=lambda c, v: v if c.is_create else undefined
    )
```

### `RelationField`
Maps to a related business object, with find-or-create capability.

**Arguments:**
* **`source_field`** (*str*): The source field to read from. Its value is the *lookup value*.
* **`target_bo_name`** (*str*): The name of the target BOType.
* **`target_lookup_field`** (*str*): The field to use for lookup in the target BOType (`target_lookup_field == lookup value`).
* **`lookup_value_func`** (*callable*): `lookup_value_func(context, lookup_value)` computes the value that is compared with `target_lookup_field` instead of the raw lookup value, e.g. a hash. Requires `target_lookup_field`. It is called for every record, also for an empty lookup value. Return `undefined` to leave the target field untouched; an empty result (`None`, `""`) is treated like an empty lookup value (an ObjectLink is cleared).
* **`target_lookup_func`** (*callable*): `target_lookup_func(context, lookup_value)` returns an arbitrary lookup condition (or `undefined`). Not combinable with `target_lookup_field`.
* **`processor_func`** (*callable*): `processor_func(context, lookup_value)` returns the related BO itself. Replaces the lookup.
* **`on_not_found_create`** (*dict or callable*): Creates the related BO if the lookup finds nothing and the lookup value is not empty. A dict maps attributes of the new BO to `ValueSource`s; a callable is called as `on_not_found_create(context, lookup_value)` with the raw lookup value and returns the new BO. This is a simplyfied version for creating related objects. For fully featured approach use the `ChainedRelationField`.
* **`prefetch`** (*bool*): Whether chunk mode loads the lookups of this field for the whole chunk ahead of the mapping. Default `None`: yes for a plain `target_lookup_field`, no with a `lookup_value_func`. `True`: also with a `lookup_value_func` (see below). `False`: never. `prefetch=True` is rejected for `target_lookup_func` and `processor_func`, which cannot be prefetched.

* **`**kwargs`**: Attribute values for the link object of an N:M CollectionLink (plain values or `ValueSource`s, see below).

**ObjectLink or CollectionLink:** the type of the target attribute decides what happens.

| Target attribute | Related BO found or created | Lookup value empty / nothing found |
|---|---|---|
| ObjectLink | the link is set | the link is cleared |
| CollectionLink | the BO is added to the collection, if not already contained; for N:M the `**kwargs` are written to the link object | nothing happens |

> **Note:** A `RelationField` never removes an object from a collection. Use a `Reconciler` or `post_process()` for that.

If the lookup finds more than one object, the field is skipped (warning `MultipleRecordsFoundError` in the log); the rest of the record is still mapped.

```python
# N:M with an attribute on the link object
services = RelationField(
    source_field="SERVICE",
    target_bo_name="Service",
    target_lookup_field="name",
    role=FromSource("SERVICE_ROLE"),
)
```

**Performance in chunk mode** (`chunk_size`, see [performance.md](performance.md)): the way the related BO is looked up decides what it costs.

| Lookup | Cost per chunk |
|---|---|
| `target_lookup_field` | one `in()` query per field, for all records of the chunk |
| `target_lookup_field` + `lookup_value_func` | one `find` per distinct value; one `in()` query with `prefetch=True` on the field |
| `target_lookup_func` | one `find` per distinct condition |
| `processor_func` | whatever the function does; nothing is cached |

With `prefetch=True` the `lookup_value_func` runs twice per record: once ahead of the mapping (with a `LookupContext`: `context.processor` is `None`, `context.target` is the existing target or `None` for a new one) and once while mapping. It must be free of side effects. If it raises ahead of the mapping, that lookup simply uses `find`.

```python
def detail_hash(context, value):
    if value is None:
        return undefined
    return make_hash(value, context.target.getBOField("id").getValue())

details = RelationField(
    source_field="text",
    target_bo_name="Detail",
    target_lookup_field="hash",
    lookup_value_func=detail_hash,
    on_not_found_create=create_detail,   # gets the raw text
    prefetch=True,                       # detail_hash has no side effects
)
```

The factory attributes `prefetch_processed_match_keys` and `prefetch_processed_lookups` are deprecated. They still switch the prefetch on for all fields that leave `prefetch` at `None` and log a warning once per factory. Set `prefetch=True` on the fields instead: whether a function may run twice depends on the function, not on the factory, and with rules each processor decides for its own fields.
```python
create_dict = {
    "typeName": FromSource("dbType"),
    "description": Static("Created by mapping"),
    "typeClass": FromAnywhere(lambda c, _: get_type_class(c))
}
# create
type = RelationField(
    source_field="dbType",
    target_bo_name="Type",
    target_lookup_field="typeName",
    on_not_found_create=create_dict,
)
```

### Value sources for `on_not_found_create`
If `on_not_found_create` is a dict, each value says where the attribute value of the new BO comes from. A value that is `None` is not written.

* **`Static(value, processor_func=None)`**: a fixed value; `processor_func(context, value)` may transform it.
* **`FromSource(source_field, processor_func=None)`**: the value of a field of the staging record; `processor_func(context, value)` may transform it.
* **`FromAnywhere(func)`**: the result of `func(context, None)`. The function has the same signature as a `processor_func`; the second argument is always `None`.

Instead of a dict you can pass a function `on_not_found_create(context, lookup_value)` that creates and returns the new BO itself, e.g. to revive an expired object instead of creating a duplicate. It gets the raw lookup value (not the result of `lookup_value_func`).

In chunk mode a newly created related BO is remembered for the rest of the chunk: a later record with the same lookup value links the same object and does not create a second one.

### `StaticRelationField`
Links every record to the same related BO, given by a fixed lookup value.

**Arguments:**
* **`target_bo_name`** (*str*): The name of the related BOType.
* **`target_lookup_field`** (*str*): The attribute compared with `lookup_value`.
* **`lookup_value`** (*any*): The fixed lookup value.
* **`on_not_found_create`**, **`**kwargs`**: as for `RelationField`.

The object is looked up for the first record that needs it and then reused for all further records, without any further lookup.

```python
# Every imported server belongs to the same source system
source_system = StaticRelationField("SourceSystem", "name", u"Scanner")
```

### `ChainedRelationField`
Resolves the related BO with a complete processor of its own: find-or-create by its match key, all its fields, `pre_process()`/`post_process()`. Use it when a related object needs more than `on_not_found_create` can do.

**Arguments:**
* **`source_field`** (*str*): Only decides whether the relation is mapped at all: if its value is empty, an ObjectLink is cleared and the chained processor is not run.
* **`processor_or_factory`**: A `MappingProcessor` subclass, or a factory built with `MappingProcessorFactory.as_chained(default_processor_class=..., rules=...)` if the related object needs rules.
* **`**kwargs`**: as for `RelationField`.

The chained processor reads from the **same staging record** as the parent processor; its own match key and fields name the staging fields that describe the related object. Objects touched by the chained processor count as active for reconciliation. A `ValidationError` in the chained processor fails the parent record; any other error only skips the field.

```python
class CategoryProcessor(MappingProcessor):
    code = PlainField(source_field="CATEGORY_ID", match_key=True)
    name = PlainField(source_field="CATEGORY_NAME")

    class Meta:
        target_bo_name = "Category"

class ProductProcessor(MappingProcessor):
    number = PlainField(source_field="PRODUCT_NO", match_key=True)
    category = ChainedRelationField(
        source_field="CATEGORY_ID",
        processor_or_factory=CategoryProcessor
    )

    class Meta:
        target_bo_name = "Product"
```

## 7. `MappingProcessor` Class Main Methods

### `process()`
The primary method that executes all field mappings in order. It is nor recommended to overwrite this method in subclasses. Use `pre_process()` and `post_process()` instead. 
It performs a two-phase approach:
1. **Map Phase**: Calls `map_value()` on each field descriptor in order, storing results in a temporary queue
2. **Set Phase**: Calls `set_target_value()` on each queued field in order, applying values to the target BO

**Behavior:**
- Catches exceptions and logs errors during mapping and continues processing
- Re-raises `ValidationError` exceptions immediately and theby skips processing of current record

The complete lifecycle of a record is: `pre_process()` → `process()` (map phase, then set phase) → `post_process()`. The target already exists in `pre_process()` (found or just created), but none of the mapped values is written yet.

### `get_field(field_name)` [Class Method]
Retrieves a field descriptor by its target field name.

**Returns:**
- The `AbstractField` instance if found, `None` otherwise

**Example:**
```python
field = MyProcessor.get_field("pk")
```

### `get_pending_value(field_name)`
Retrieves a value that has already been processed and stored on the internal queue. This is useful when a field mapping depends on the processed value of an earlier field.

**Parameters:**
- `field_name` (str): The name of the field to retrieve

**Returns:**
- The processed value, or `undefined` if not yet processed

Only fields that come **earlier** in the processing order are available, and only if their mapping did not fail. Define `__processing_order__` when you rely on this.

**Example:**
```python
def processor_func(context, value):
    # Get value from earlier field
    earlier_value = context.get_pending_value("status")
    if earlier_value == "ACT":
        return "OK"
    else:
        return "UN"
```

### `generate_key()` [Class Method]
Determines whether business keys should be auto-generated for the target BO type.

**Returns:**
- `True` if the target type has a business key attribute, `False` otherwise

To decide yourself, set the class attribute `_generate_key`:

```python
class ImportedKeyProcessor(MappingProcessor):
    _generate_key = False   # the key is mapped from the source
```

### `pre_process()` and `post_process()`
Lifecycle hooks for custom logic before and after field mapping.

**Default Implementation:**
- Both are empty (no-op) in the base class
- Override in subclasses for custom logic

**Available in both:** `self.source`, `self.target`, `self.transaction`, `self.is_create`, `self.is_update`. A `ValidationError` raised here fails the record like one raised in a field function. Objects you change or create here and that a `Reconciler` checks must be registered with `self.add_touched_object(bo)`.

**Example:**
```python
class CustomProcessor(MappingProcessor):
    # ... field definitions ...
    
    def pre_process(self):
        # Validate source data
        if not self.source.getBOField("ID").getValue():
            raise ValidationError("ID is required")
    
    def post_process(self):
        # Perform post-mapping calculations
        total = self.target.getBOField("amount").getValue()
        self.target.getBOField("tax").setValue(total * 0.1)
```

# Complete Example

```python
from stage_importer_framework import (
    MappingProcessor,
    PlainField,
    StaticField,
    RelationField,
    ValidationError,
    FromSource,
    undefined,
    
)

# Used to create a new coutry record if the one we are looking for doesn't exist.
create_country_dict = {
    "code": FromSource("countryCode"),
    "name": FromSource("countryName"),
}

def only_on_create(context, value):
    if context.is_create:
        return value
    else:
        return undefined

class CompanyProcessor(MappingProcessor):
    # Match key for finding existing records
    company_id = PlainField(
        source_field="companyId",
        match_key=True
    )
    
    # Simple field mapping with transformation
    name = PlainField(
        source_field="companyName",
        processor_func=lambda ctx, val: val.strip().upper()
    )
    
    # Static value
    status = StaticField(value="ACTIVE", processor_func=only_on_create)
    
    # Related object mapping
    country = RelationField(
        source_field="countryCode",
        target_bo_name="CountryBO",
        target_lookup_field="code",
        on_not_found_create=create_country_dict,
    )
    
    # Explicit processing order (optional)
    __processing_order__ = ("company_id", "name", "status", "country")
    
    class Meta:
        target_bo_name = "CompanyBO"
    
    def pre_process(self):
        """Validate source data before mapping"""
        if not self.source.getBOField("companyId").getValue():
            raise ValidationError("companyId is required")
    
    def post_process(self):
        """Custom logic after all fields are mapped"""
        # Set created date if this is a new record
        if self.is_create:
            import datetime
            self.target.getBOField("createdDate").setValue(
                datetime.datetime.now()
            )
```

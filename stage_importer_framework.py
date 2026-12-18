# -*- coding: utf-8 -*-
"""
A library for building staging-to-production import scripts.

This module provides a highly modular, enterprise-grade framework for creating
scripts that process data from a staging table into a target business object
structure. It is built on several core principles:

- **Separation of Concerns**: Each component has a single, well-defined responsibility.
- **Declarative and Ordered Mapping**: Business logic for field-to-field mapping is
  declared declaratively. The processing order can be explicitly guaranteed.
- **Lifecycle Hooks**: Provides `pre_process` and `post_process` hooks for custom logic.
- **Dynamic Processor Selection**: A rule-based system dynamically selects the correct
  processing logic for each record.
- **Batch Commits**: Large datasets are handled efficiently using the API's
  built-in `committedAfter()` functionality.
- **Mark and Sweep Reconciliation**: An optional step can deactivate target
  records that are no longer present in the source data.
"""
from abc import ABCMeta, abstractmethod, abstractproperty
import copy
from de.usu.s3.api import Application, ApiBObject, ApiTransaction, ApiBOType # type: ignore
from vm.core.api import From, Import
S3ConversionException = From("de.usu.s3.exception").Import ("S3ConversionException")
try:
    from vm.core.api import getVM as _get_vm, getTransaction as _get_transaction
except ImportError:
    # ANNAHME: vm.core.api provides getVM/getTransaction (USM 5.3 reference).
    # Without them the VM/transaction proxies are used, which is slower but correct.
    _get_vm = _get_transaction = None
from typing import Any, List, Tuple, Callable
import sys
import threading
import traceback

# needed for deepcopy on meta in meta class
ApiBOType.__deepcopy__ = lambda self, memo: self

# needed for IDEs not to show warnings
if "VM" not in globals():
    global VM

__LOG_DOMAIN__ = "Importer"
_LOG_LEVEL = None
undefined = object()
CLEAR_LINK = object()
# ==============================================================================
# 0. CUSTOM EXCEPTIONS
# ==============================================================================

class AmbiguousProcessorError(Exception):
    """
    Raised by a ProcessorProvider when more than one processor rule matches a
    given staging record, creating ambiguity.
    """
    def __init__(self, message, matching_processors=None):
        super(AmbiguousProcessorError, self).__init__(message)
        self.matching_processors = matching_processors or []

class MultipleRecordsFoundError(Exception):
    """
    Raised when a query that is expected to return a single record returns
    multiple records, indicating a data integrity issue.
    """
    def __init__(self, message):
        super(MultipleRecordsFoundError, self).__init__(message)
        self.message = message

class ValidationError(Exception):
    def __init__(self, message):
        super(ValidationError, self).__init__(message)
        self.message = message

class ProgrammingError(Exception):
    pass
# ==============================================================================
# 1. HELPER FUNCTIONS
# ==============================================================================

# Constants of de.usu.s3.api.Application (``public static final``). Inside a USM
# library ``VM`` is a proxy (vm.core.upperframe) that walks the whole Python
# stack on every ``VM.x`` access; reading the constants from the Java class
# avoids that.
LOG_EXCEPTION = Application.LOG_EXCEPTION
LOG_ERROR = Application.LOG_ERROR
LOG_WARN = Application.LOG_WARN
LOG_INFO = Application.LOG_INFO
LOG_CONFIG = Application.LOG_CONFIG
LOG_DEBUG = Application.LOG_DEBUG
LOG_FINE = Application.LOG_FINE
LOG_FINER = Application.LOG_FINER
LOG_FINEST = Application.LOG_FINEST
TRL_CURRENT = Application.TRL_CURRENT
TRL_HISTORIC = Application.TRL_HISTORIC
TRL_ALL = Application.TRL_ALL

_LEVEL_NAMES = {LOG_INFO: "INFO", LOG_WARN: "WARNING", LOG_ERROR: "ERROR", LOG_DEBUG: "DEBUG",
                LOG_EXCEPTION: "EXCEPTION", LOG_FINER: "DEBUG_DETAIL", LOG_FINEST: "TRACE"}
_CONSOLE_LEVELS = frozenset([LOG_INFO, LOG_WARN, LOG_ERROR, LOG_EXCEPTION])

_bound = threading.local()


def _resolve_vm():
    """The real Application object behind the ``VM`` builtin (one stack walk)."""
    if _get_vm is not None:
        try:
            return _get_vm()
        except NameError:
            pass
    return VM


def _resolve_transaction():
    """The real transaction behind the ``transaction`` builtin (one stack walk)."""
    if _get_transaction is not None:
        try:
            return _get_transaction()
        except NameError:
            pass
    return transaction  # type: ignore


def _vm():
    """``VM`` for framework code: the object bound by :class:`bound_vm`, or the
    ``VM`` builtin (slow proxy inside a USM library) if nothing is bound."""
    vm = getattr(_bound, "vm", None)
    return vm if vm is not None else VM


class bound_vm(object):
    """
    Resolves ``VM`` once and binds it to the current thread while the block
    runs, so framework code does not walk the Python stack on every ``VM``
    access::

        with bound_vm():
            ...

    :meth:`AbstractFactory.process_all`, :meth:`Reconciler.run` and
    :meth:`ImportOrchestrator.run` bind it themselves. Nested blocks keep the
    outer binding. The binding is per thread because the library module is
    shared by all sessions of the server.
    """

    def __init__(self):
        #: The binding before ``__enter__``, restored by ``__exit__``.
        self._previous = None

    def __enter__(self):
        self._previous = getattr(_bound, "vm", None)
        if self._previous is None:
            _bound.vm = _resolve_vm()
        return _bound.vm

    def __exit__(self, exc_type, exc_value, exc_tb):
        _bound.vm = self._previous
        return False


def set_log_domain(log_domain):
    global __LOG_DOMAIN__
    __LOG_DOMAIN__ = log_domain

def set_log_level(level):
    """
    Framework-side log threshold: messages less important than ``level``
    (e.g. ``LOG_INFO``) are dropped before they reach USM. ``None`` (the
    default) passes everything on; the persistent log setting of USM decides.

    Like :func:`set_log_domain` this is a module setting, shared by all
    sessions of the server.
    """
    global _LOG_LEVEL
    _LOG_LEVEL = level


def log_(message, level, bo=None):
    # type: (str, int, ApiBObject) -> None
    """
    A centralized logging function that prints to the console for high-level
    messages and writes to the persistent log for all levels.

    Levels follow USM: a smaller number is more important (LOG_EXCEPTION = 0
    ... LOG_FINEST = 7); see :func:`set_log_level`.
    """
    if _LOG_LEVEL is not None and level > _LOG_LEVEL:
        return

    if level in _CONSOLE_LEVELS:
        print "%s: %s" % (_LEVEL_NAMES.get(level, "LOG"), message) # type: ignore

    _vm().persistentLogMessage(__LOG_DOMAIN__, message, None, None, bo, level, False)


def get_bo(tr, bo_type, condition, trl_type=TRL_CURRENT, strict=False, cache=None):
    # type: (ApiTransaction, ApiBOType, str, int, bool, LookupCache) -> ApiBObject
    """
    Finds a business object by type and condition, returning the first match.
    If strict is True, raises :class:`MultipleRecordsFoundError` if the
    database holds more than one match.

    Lookup order:

    1. The :class:`LookupCache`, if one is given (chunk mode): a known object
       (found before, prefetched or created by the framework) is returned
       directly.
    2. ``find`` in the database.
    3. Only if nothing was found: the objects newly created in the transaction
       (``createFilterForNewObjects``), because ``find`` does not see objects
       that are not committed yet. Without this step two records that need
       the same new object within one commit window would create it twice.

    ``createFilterForNewObjects`` gets slow in large transactions (thread
    dumps: it walks a map of the transaction on every call), so it is only
    asked when it can change the result. Like BOA's ``findFirst`` it comes
    after ``find``: if an object exists both in the database and as a new
    object, the one from the database is returned.
    """
    if cache is not None:
        entry = cache.get(bo_type, condition, trl_type)
        if entry is not None:
            result, is_more = entry
            if is_more:
                if strict:
                    raise MultipleRecordsFoundError("Found multiple %s objects for condition '%s'."
                                                    % (bo_type.getName(), condition))
                # The cache does not keep a representative for ambiguous results.
                return bo_type.find(tr, condition, trl_type).getBObject()
            if result is not None:
                return result
            # Cached "not found": the object may have been created since.
            result = _find_new_bo(tr, bo_type, condition, cache)
            if result is not None:
                cache.put(bo_type, condition, trl_type, result)
            return result

    find_result = bo_type.find(tr, condition, trl_type)
    is_more = find_result.isMore()
    result = find_result.getBObject()
    if result is None and not is_more:
        result = _find_new_bo(tr, bo_type, condition, cache)
    if cache is not None:
        cache.record_find(bo_type, condition, trl_type, None if is_more else result, is_more)
    if strict and is_more:
        raise MultipleRecordsFoundError("Found multiple %s objects for condition '%s'."
                                        % (bo_type.getName(), condition))
    return result


def _find_new_bo(tr, bo_type, condition, cache=None):
    """First object newly created in the transaction that matches ``condition``, or None."""
    if cache is not None:
        cache.new_object_checks += 1
    bos = bo_type.createFilterForNewObjects(tr, condition)
    return None if bos.isEmpty() else bos.get(0)


def _is_bo(value):
    """True for a business object, False for None and the markers ``undefined``/``CLEAR_LINK``."""
    return value is not None and value is not undefined and value is not CLEAR_LINK


def _get_bo_strict(tr, bo_type, condition, cache=None, **kwargs):
    """``get_bo(..., strict=True)`` that passes ``cache`` only when one is active."""
    if cache is not None:
        kwargs["cache"] = cache
    return get_bo(tr, bo_type, condition, strict=True, **kwargs)


def query_literal(value, function_provider=None):
    # type: (Any, Any) -> str
    """
    Python/Java value -> OQL literal, produced by USM itself via
    ``ApiFunctionProvider.getAsQueryLiteral`` (escapes ``'`` and ``\\``).

    The literal follows the type of the *value*, not of the attribute:
    strings are quoted, numbers/booleans/dates are not. To compare against a
    string attribute regardless of the value's type, pass ``unicode(value)``
    (see :func:`string_literal`).

    ``function_provider`` may be passed in to avoid fetching it repeatedly.
    """
    provider = function_provider if function_provider is not None else _vm().getFunctionProvider()
    return provider.getAsQueryLiteral(value)


def string_literal(value, function_provider=None):
    # type: (Any, Any) -> str
    """
    Quoted OQL string literal for ``unicode(value)``.

    Keeps the previous ``"attr == '%s'"`` semantics (the value is always
    compared as a string, ``None`` becomes ``'None'``) but escapes the value
    correctly.
    """
    if not isinstance(value, basestring):
        value = unicode(value)
    return query_literal(value, function_provider)


def equals_condition(attr_name, value):
    # type: (str, Any) -> str
    """``attr_name == '<value>'`` with the value escaped as a string literal."""
    return "%s == %s" % (attr_name, string_literal(value))


def chunked(iterator, chunk_size):
    """
    Yields lists of up to ``chunk_size`` records from ``iterator``.

    If the iterator is an ApiBOIterator, its read increment is aligned to the
    chunk size so that one chunk is read with as few database reads as possible.
    """
    if hasattr(iterator, "readIncrement"):
        iterator.readIncrement(chunk_size)
    chunk = []
    for record in iterator:
        chunk.append(record)
        if len(chunk) >= chunk_size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


class LookupCache(object):
    """
    Per-chunk cache for single-object lookups done via :func:`get_bo`.

    Entries are keyed by ``(BO type name, condition string, TRL type)`` and hold
    a tuple ``(bo_or_None, is_more)``. They come from

    * ``find`` (every lookup that was not cached yet),
    * :meth:`prefetch_equal`, which :meth:`MappingProcessorFactory.prefetch`
      uses to load the targets and the ``RelationField`` lookups of a whole
      chunk with ``in()`` queries, and
    * :meth:`add_created`: objects the framework creates (new targets,
      ``on_not_found_create``) are registered under the condition they were
      looked up with, so the next record that needs the same new object gets
      it from the cache.

    Because the key is the exact condition string, an entry is only ever used
    for the very lookup it was made for.

    A cached "not found" may be outdated by an object created elsewhere in the
    same chunk; :func:`get_bo` therefore still checks the new objects of the
    transaction for it.

    The cache must be cleared after every commit (see
    :meth:`AbstractFactory._process_in_chunks`).
    """

    #: Maximum number of values in one ``in()`` prefetch query.
    #: ANNAHME: no documented limit for USM; kept below Oracle's 1000.
    IN_BATCH_SIZE = 500

    def __init__(self):
        self._entries = {}
        self.hits = 0
        self.finds = 0
        self.new_object_checks = 0
        self.created = 0
        self.prefetch_queries = 0
        self.prefetched = 0

    @staticmethod
    def _key(bo_type, condition, trl_type):
        return (bo_type.getName(), condition, trl_type)

    def get(self, bo_type, condition, trl_type):
        """Returns ``(bo_or_None, is_more)`` or ``None`` if nothing is cached."""
        entry = self._entries.get(self._key(bo_type, condition, trl_type))
        if entry is not None:
            self.hits += 1
        return entry

    def peek(self, bo_type, condition, trl_type):
        """Like :meth:`get`, but not counted as a cache hit (for the
        framework's own bookkeeping, e.g. during prefetch)."""
        return self._entries.get(self._key(bo_type, condition, trl_type))

    def put(self, bo_type, condition, trl_type, bo, is_more=False):
        self._entries[self._key(bo_type, condition, trl_type)] = (bo, is_more)

    def record_find(self, bo_type, condition, trl_type, bo, is_more):
        """Stores the result of a database ``find`` done by :func:`get_bo`."""
        self.finds += 1
        self.put(bo_type, condition, trl_type, bo, is_more)

    def add_created(self, bo_type, condition, trl_type, bo):
        """Registers an object the framework just created for ``condition``."""
        self.created += 1
        self.put(bo_type, condition, trl_type, bo)

    def discard(self, bo):
        """Forgets every entry that resolves to ``bo`` (e.g. after ``bo.remove()``)."""
        for key, (cached, _is_more) in list(self._entries.items()):
            if cached is not None and cached == bo:
                del self._entries[key]

    def contains(self, bo_type, condition, trl_type):
        return self._key(bo_type, condition, trl_type) in self._entries

    def clear(self):
        self._entries.clear()

    def prefetch_equal(self, tr, bo_type, attr_name, values, trl_type, condition_builder):
        # type: (ApiTransaction, ApiBOType, str, list, int, Callable) -> None
        """
        Loads the objects for many ``attr_name == value`` lookups with ``in()``
        queries and stores the results under the exact condition string that
        ``condition_builder(attr_name, value)`` produces, so later
        :func:`get_bo` calls with that condition are cache hits.

        The database may compare more loosely than Python (case, trailing
        blanks, collation). Results are therefore only stored when they are
        unambiguous on the Python side:

        * a value is stored as found only if every returned row that folds to
          the same lower-cased/stripped key matches it exactly;
        * a value is stored as "not found" only if no returned row folds to
          the same key (e.g. ``'a'`` requested, ``'A'`` found) and every
          returned row folds to the key of some requested value. A row that
          does not (the database matched more loosely than assumed) prevents
          all "not found" entries of its batch.

        ANNAHME: The database is at most as loose as lower-casing and stripping
        (e.g. no accent-insensitive collation).

        Everything else is left to the regular ``find`` in :func:`get_bo`.

        The ``in()`` query compares the values as strings (like
        :func:`equals_condition`), so ``condition_builder`` must build string
        comparisons as well.
        """
        pending = {}
        for value in values:
            if value is None or value is undefined:
                continue
            text = unicode(value)
            if not text:
                continue
            condition = condition_builder(attr_name, value)
            if self.contains(bo_type, condition, trl_type):
                continue
            pending[text] = condition

        texts = sorted(pending.keys())
        provider = _vm().getFunctionProvider() if texts else None
        for start in range(0, len(texts), self.IN_BATCH_SIZE):
            part = texts[start:start + self.IN_BATCH_SIZE]
            requested = set(part)
            requested_folded = set([t.strip().lower() for t in part])
            query = "in(%s, %s)" % (attr_name, ", ".join([string_literal(t, provider) for t in part]))

            found = {}
            folded_counts = {}
            unexplained = False
            iterator = bo_type.createIterator(tr, query)
            iterator.limitedTo(trl_type)
            iterator.readIncrement(self.IN_BATCH_SIZE)
            self.prefetch_queries += 1
            while iterator.hasNext():
                bo = iterator.next()
                raw = bo.getBOField(attr_name).getValue()
                text = unicode(raw) if raw is not None else u""
                folded = text.strip().lower()
                folded_counts[folded] = folded_counts.get(folded, 0) + 1
                if text in requested:
                    found.setdefault(text, []).append(bo)
                elif folded not in requested_folded:
                    # Not even a case/blank variant of a requested value: the
                    # database compares more loosely than assumed, so no value
                    # of this batch can be concluded as "not found".
                    unexplained = True

            for text in part:
                condition = pending[text]
                bos = found.get(text)
                folded_count = folded_counts.get(text.strip().lower(), 0)
                if bos:
                    if folded_count != len(bos):
                        continue  # looser DB match possible -> let find() decide
                    is_more = len(bos) > 1
                    self.put(bo_type, condition, trl_type, None if is_more else bos[0], is_more)
                    self.prefetched += 1
                elif not unexplained and folded_count == 0:
                    self.put(bo_type, condition, trl_type, None, False)
                    self.prefetched += 1

    def get_summary(self):
        return ("cache hits: %d, finds: %d, new-object checks: %d, registered new objects: %d, "
                "prefetch queries: %d, prefetched lookups: %d"
                % (self.hits, self.finds, self.new_object_checks, self.created,
                   self.prefetch_queries, self.prefetched))

def link_nm(source, target, rel_name, **kwargs):
    # type: (ApiBObject, ApiBObject, str, **Any) -> ApiBObject
    """We had strage issues with the ApiGOField.linkObject() method in some cases.
    This is a helper method that reliably creates links between two business objects.
    Creates a link between two business objects in a collection relationship.
    If the target is not already linked, it adds it to the collection.
    Returns the link object.
    """
    assert source is not None
    assert target is not None
    f_coll = source.getBOField(rel_name)
    coll = f_coll.getCollection()
    i = coll.indexOf(target)
    if i < 0:
        coll.add(target)
    if f_coll.isNtoMAssociation():
        link = coll.linkItem(coll.indexOf(target))
        if kwargs:
            for key, value in kwargs.items():
                link.getBOField(key).setValue(value)

        return link


def assert_cached_bo(cache_holder, tr, attr_name, bot, create_attrs, condition):
    # type: (Any, ApiTransaction, str, ApiBOType, dict, str) -> ApiBObject
    """
    Helper method for creating properties of cached business objects.
    Asserts that a cached business object exists, or creates it if not under the given class attribute name.

    Attributes:
        cache_holder (Any): The object that holds the chache. Typically a class.
        tr (ApiTransaction): The transaction context.
        attr_name (str): The name of the class attribute to store the cached BO.
        bot (ApiBOType): The business object type to create or retrieve.
        create_attrs (dict): Attributes to use when creating a new BO if it does not exist.
        condition (str): Condition to find the BO in the transaction.
    """
    bo = getattr(cache_holder, attr_name)
    if not bo:
        bo = get_bo(tr, bot, condition)
        if not bo:
            generate_key = True if bot.getBusinessKeyAttrName() else False
            bo = bot.createBO(tr, generate_key)
            for att_name, value in create_attrs.items():
                bo.getBOField(att_name).setValue(value)

        setattr(cache_holder, attr_name, bo)

    if not tr.containsBO(bo):
        bo = tr.get(bo)

    return bo

# ==============================================================================
# 2. CORE LIBRARY ABSTRACT CLASSES
# ==============================================================================

class AbstractField(object):
    """
    Abstract base class for a declarative mapping field.
   """
    __metaclass__ = ABCMeta
    _creation_counter = 0

    def __init__(self, source_field=None, processor_func=None, match_key=False, prefetch=None):
        # type: (str, callable, bool, bool) -> None
        """
        Initializes the field descriptor.
        Arguments:
            source_field (str): The name of the field on the source business object.
            processor_func (callable): An optional function that processes the value
                before setting it on the target business object. The signature should be:
                `processor_func(context: ProcessingContext, source_value: Any) -> Any`
            match_key (bool): Whether this field is a match key for identifying existing target records.
            prefetch (bool): Whether chunk mode may load the lookup this field
                drives for the whole chunk ahead of the mapping (see
                :meth:`can_prefetch`). ``None`` (default): only if no own
                function computes the lookup value.
        """
        self.source_field = source_field
        self.target_field = None
        self.processor_func = processor_func
        self.match_key = match_key
        self.prefetch = prefetch
        self._creation_counter = AbstractField._creation_counter
        AbstractField._creation_counter += 1

    def set_target_field(self, name):
        self.target_field = name

    def can_prefetch(self):
        """
        Whether :meth:`MappingProcessorFactory.prefetch` may compute the
        lookup value of this field ahead of the mapping and load the looked-up
        objects of a whole chunk with one ``in()`` query. Here: the target
        lookup of a match key.

        * ``prefetch`` set on the field: that decides.
        * ``prefetch=None``: yes without a ``processor_func``, because the
          function would run twice per record.
        """
        if self.prefetch is not None:
            return self.prefetch
        return not self.processor_func

    def set_target_value(self, context):
        """
        Sets the target field value directly.
        This is used for static values or when the processor function is not needed.
        """
        value = context.get_value(self)
        if not value is undefined:
            target_bo = context.get_target()
            target_bo.getBOField(self.target_field).setValue(value)
        else:
            log_("Value for field '%s' on source BO '%s' is undefined. Skipping mapping."
                  % (self.source_field, context.source.getMoniker()), LOG_FINER)

    @abstractmethod
    def get_processed_value(self, context):
        # type: (ProcessingContext) -> Any
        """
        Gets the processed value without setting it on the target.
        This is useful for lookups where we need the transformed value
        but don't have a target object yet.

        Arguments:
            context (ProcessingContext): The context containing the source business object.

        Returns:
            The processed value that would be set on the target field.
        """
        pass

    @abstractmethod
    def map_value(self, context):
        # type: (ProcessingContext) -> None
        """
        Maps the value from the source to the target field.

        Arguments:
            context (ProcessingContext): The context containing the source and target business objects.
        """
        pass

    @classmethod
    def _assert_cached_bo(cls, tr, attr_name, bot, create_attrs, condition):
        return assert_cached_bo(cls, tr, attr_name, bot, create_attrs, condition)

class AbstractProcessorMetaclass(ABCMeta):
    """Handles core Meta object extraction and defaults for all processors."""

    def __new__(mcs, name, bases, attrs):
        if "meta" not in attrs:
            attrs["meta"] = mcs._extract_meta(bases, attrs)

        meta = attrs["meta"]

        if not hasattr(meta, "collect_bos"):
            meta.collect_bos = True

        if not hasattr(meta, "include_inactive"):
            meta.include_inactive = False
        meta.trl_type = TRL_ALL if meta.include_inactive else TRL_CURRENT

        if not hasattr(meta, "target_type"):
            # MappingProcessorMetaclass sets it from ``target_bo_name``. None:
            # the processor has no own target type, the factory's is used.
            meta.target_type = None

        return super(AbstractProcessorMetaclass, mcs).__new__(mcs, name, bases, attrs)

    @classmethod
    def _extract_meta(mcs, bases, attrs):
        class_meta = attrs.pop("Meta", None)
        if class_meta is not None:
            return class_meta()

        for base in bases:
            if hasattr(base, "meta"):
                return copy.deepcopy(getattr(base, "meta"))

        return type("Meta", (), {})()

class MappingProcessorMetaclass(AbstractProcessorMetaclass):
    """Metaclass for MappingProcessor"""
    def __new__(mcs, name, bases, attrs):
        if "meta" not in attrs:
            attrs["meta"] = mcs._extract_meta(bases, attrs)

        meta = attrs["meta"]

        descr_dict = {}
        for base in bases:
            if hasattr(base, "meta") and hasattr(base.meta, "fields"):
                for field in base.meta.fields:
                    descr_dict[field.target_field] = field

        for attr_name, attr_value in attrs.items():
            if isinstance(attr_value, AbstractField):
                descr_dict[attr_name] = attr_value

        if '__processing_order__' in attrs:
            ordered_descriptors = mcs._process_explicit_order(name, attrs['__processing_order__'], descr_dict)
        else:
            ordered_descriptors = mcs._process_declared_order(descr_dict)

        # Remove field descriptors from class scope
        for attr_name in list(attrs.keys()):
            if isinstance(attrs[attr_name], AbstractField):
                del attrs[attr_name]

        meta.fields = ordered_descriptors

        target_bo_name = getattr(meta, "target_bo_name", None)
        if target_bo_name:
            meta.target_type = _vm().getBOType(target_bo_name)

        return super(MappingProcessorMetaclass, mcs).__new__(mcs, name, bases, attrs)

    @staticmethod
    def _process_explicit_order(class_name, processing_order, descr_dict):
        ordered = []
        for field_name in processing_order:
            if field_name not in descr_dict:
                raise TypeError("Field '%s' in `__processing_order__` not found in %s." % (field_name, class_name))
            descriptor = descr_dict[field_name]
            if not isinstance(descriptor, AbstractField):
                raise TypeError("Field '%s' is not a valid FieldDescriptor in %s." % (field_name, class_name))
            descriptor.target_field = field_name
            ordered.append(descriptor)
        return ordered

    @staticmethod
    def _process_declared_order(descr_dict):
        discovered = []
        for field_name, descriptor in descr_dict.items():
            descriptor.set_target_field(field_name)
            discovered.append(descriptor)
        return sorted(discovered, key=lambda x: x._creation_counter)

class RelationshipProcessorMetaclass(AbstractProcessorMetaclass):
    """Metaclass for RelationProcessor"""
    def __new__(mcs, name, bases, attrs):
        if "meta" not in attrs:
            attrs["meta"] = mcs._extract_meta(bases, attrs)

        meta = attrs["meta"]
        # No logic yet. Place for future enhancements

        return super(RelationshipProcessorMetaclass, mcs).__new__(mcs, name, bases, attrs)

class AbstractProcessor(object):
    """Base class for processing a single record and tracking touched objects."""
    __metaclass__ = AbstractProcessorMetaclass

    def __init__(self, tr, source_bo, target_bo, **kwargs):
        self.transaction = tr
        self.source = source_bo
        self.target = target_bo
        self._touched_objects = set()
        self.message = ""
        #: The factory's :class:`LookupCache` in chunk mode, otherwise ``None``.
        #: Set by the factory after :meth:`AbstractFactory.build_processor`,
        #: so an overridden ``build_processor`` need not pass it on.
        self.lookup_cache = None

    @abstractmethod
    def process(self):
        """
        Applys the processing logic and returns the processing target.
        """
        raise NotImplementedError("Subclasses must implement a method of the processing logic")

    @abstractmethod
    def pre_process(self):
        """Hook for pre processing logic"""
        raise NotImplementedError("Subclasses must implement pre_process()")

    @abstractmethod
    def post_process(self):
        """Hook for post processing logic"""
        raise NotImplementedError("Subclasses must implement post_process()")

    @abstractmethod
    def add_touched_object(self, bo):
        """
        Adds a touched business object to the processor's internal set.
        This is used to track which objects were modified or created during processing."""
        cls = type(self)
        if bo and cls.meta.collect_bos:
            self._touched_objects.add(bo)

    @abstractmethod
    def get_active_keys(self):
        """Returns a set of active keys for the touched objects."""
        keys = set()
        for bo in self._touched_objects:
            keys.add(bo.getMoniker())
        log_("Processor %s collected %d active keys." % (self.__class__.__name__, len(keys)), LOG_DEBUG, self.source)
        return keys

    @classmethod
    def _assert_cached_bo(cls, tr, attr_name, bot, create_attrs, condition):
        return assert_cached_bo(cls, tr, attr_name, bot, create_attrs, condition)


class AbstractRepository(object):
    """Abstract base class for a repository that provides records to be processed."""
    __metaclass__ = ABCMeta

    @abstractmethod
    def get_unprocessed_records(self, tr):
        """
        Returns an iterator over all unprocessed records in the repository.
        The iterator should yield ApiBObject instances.
        """
        # type: (tr: ApiTransaction) -> Iterator[ApiBObject]
        raise NotImplementedError("Subclasses must implement get_unprocessed_records()")

class RowResult(object):
    """
    Outcome of :meth:`AbstractFactory.process_row` for one record.

    A row is either *processed* (with the resulting target BO) or *skipped*
    (with a reason). Failures are not a result: :meth:`process_row` raises an
    exception, which the factory's error boundary handles.
    """
    PROCESSED = "PROCESSED"
    SKIPPED = "SKIPPED"

    def __init__(self, status, target=None, created=False, reason=None):
        self.status = status
        self.target = target
        self.created = created
        self.reason = reason

    @classmethod
    def processed(cls, target, created=False):
        # type: (ApiBObject, bool) -> RowResult
        return cls(cls.PROCESSED, target=target, created=created)

    @classmethod
    def skipped(cls, reason):
        # type: (str) -> RowResult
        return cls(cls.SKIPPED, reason=reason)

    @property
    def is_processed(self):
        return self.status == RowResult.PROCESSED

    def __repr__(self):
        if self.is_processed:
            return "RowResult(PROCESSED, target=%r, created=%r)" % (self.target, self.created)
        return "RowResult(SKIPPED, reason=%r)" % self.reason


class AbstractFactory(object):
    """
    Abstract base class for a factory that processes records from a repository.
    The factory handles one or more processor classes that do the actual processing.

    Processing is organized in layers. Each layer has one responsibility, and
    the table says what you take on when you override it:

    =====================  ==========================================  ==========================
    Layer                  Methods                                     Override?
    =====================  ==========================================  ==========================
    Loop                   :meth:`process_all`                         No. Iteration, chunks,
                                                                       commits.
    Error boundary         :meth:`_handle_record`                      No. Use the ``on_record_*``
                                                                       hooks instead.
    Row pipeline           :meth:`process_row` -> :class:`RowResult`   Yes, to define your own
                                                                       pipeline. Reuse the steps.
    Steps                  ``resolve_source``, ``select_processor``,   Yes, one step at a time;
                           ``resolve_target``, ``run_processor``       call ``super()`` to extend.
    Hooks                  ``prepare_source_record``,                  Yes, preferred. The
                           ``should_process``, ``build_processor``,    pipeline, error handling
                           ``on_target_*``, ``on_record_*``            and caching stay intact.
    =====================  ==========================================  ==========================

    Error handling: :meth:`process_row` returns a :class:`RowResult` for
    processed and skipped rows and raises for failed rows.

    * Field level (:class:`MappingProcessor`): an unknown error skips the
      field, the row is still saved; a :class:`ValidationError` fails the row.
    * Row level (:meth:`_handle_record`): the failure is counted and logged,
      :meth:`on_record_failed` is called and processing continues with the
      next record. To abort the whole import instead, re-raise the exception
      from :meth:`on_record_failed`. On a :class:`ValidationError` a newly
      created target is removed again; field values are only written after
      all fields were computed, so an existing target stays untouched if the
      error comes from a field.

    Arguments:
        source_repository (AbstractRepository): An object that provides the records to be processed.
        default_processor_class (AbstractProcessor): The default processor class to use for processing source records.
    """
    __metaclass__ = ABCMeta

    def __init__(self, source_repository, default_processor_class=None, rules=None):
        # type: (AbstractRepository, AbstractProcessor, List[Callable]) -> None
        self._check_constructor_args(source_repository=source_repository, default_processor_class=default_processor_class, rules=rules)
        self._init_state(source_repository, default_processor_class, rules, is_chained=False)

    def _init_state(self, source_repository, default_processor_class, rules, is_chained):
        # type: (AbstractRepository, AbstractProcessor, List[Callable], bool) -> None
        """
        Sets the complete instance state of the factory. Called by
        ``__init__`` and by alternative constructors that bypass it
        (:meth:`MappingProcessorFactory.as_chained`), so every factory starts
        with the same attributes.

        Subclasses that add state which must also exist on chained factories
        extend this method (and call ``super()``) instead of ``__init__``.
        """
        self.repository = source_repository
        self.is_chained = is_chained
        self.default_processor_class = default_processor_class
        self.rules = rules if rules else []
        self.processed_count = 0
        self.skipped_count = 0
        self.failed_count = 0
        self.active_target_keys = set()
        #: The :class:`LookupCache` while :meth:`process_all` runs in chunk
        #: mode (a chained factory borrows its parent's), otherwise ``None``.
        self.lookup_cache = None

    @staticmethod
    def _check_constructor_args(source_repository=None, default_processor_class=None, rules=None):
        if source_repository:
            assert isinstance(source_repository, AbstractRepository), "source_repository must be an instance of AbstractRepository"
        assert default_processor_class or rules, "Either default_processor_class or rules must be given"
        if default_processor_class:
            assert issubclass(default_processor_class, AbstractProcessor), "default_processor_class must be a subclass of AbstractProcessor"

        if rules:
            for func, cls in rules:
                assert callable(func), "Matcher must be a callable function."
                assert isinstance(cls, type), "Processor must be a class, not an object!"
                assert issubclass(cls, AbstractProcessor), "Processor class %s must be a subclass of AbstractProcessor" % cls.__name__

    # --------------------------------------------------------------------------
    # Loop and error boundary (framework internals, not meant to be overridden)
    # --------------------------------------------------------------------------

    def process_all(self, tr, commit_batch_size=None, chunk_size=None):
        # type: (ApiTransaction, int, int) -> None
        """
        Main loop: iterates over all records of the repository and hands each
        one to the error boundary (:meth:`_handle_record`), which calls
        :meth:`process_row`.

        Without ``chunk_size`` the records are processed one by one and the
        iterator commits every ``commit_batch_size`` records (``commitedAfter``).

        With ``chunk_size`` the records are processed chunk-wise (see
        :meth:`_process_in_chunks`); ``commit_batch_size`` is ignored then.

        ``VM`` is resolved once for the whole run (see :class:`bound_vm`).
        """
        with bound_vm():
            log_("--- Starting %s ---" % type(self).__name__, LOG_INFO)
            iterator = self.repository.get_unprocessed_records(tr)
            if chunk_size:
                if commit_batch_size:
                    log_("commit_batch_size=%s is ignored, committing after each chunk of %s records."
                         % (commit_batch_size, chunk_size), LOG_INFO)
                self._process_in_chunks(tr, iterator, chunk_size, self._handle_record)
                return

            if commit_batch_size:
                iterator.commitedAfter(commit_batch_size)

            for record in iterator:
                self._handle_record(tr, record)

    def _handle_record(self, tr, record):
        # type: (ApiTransaction, ApiBObject) -> None
        """
        Error boundary for one record: calls :meth:`process_row`, keeps the
        counters and calls the ``on_record_*`` hooks.

        Not meant to be overridden.

        Error policy per record: every exception raised by :meth:`process_row`
        is counted and logged, :meth:`on_record_failed` is called and the
        import continues with the next record. An exception raised by
        :meth:`on_record_failed` aborts the import.

        What a failed row leaves behind is decided by the pipeline, not here:
        on a :class:`ValidationError` the mapping factory removes a newly
        created target (see :meth:`MappingProcessorFactory.run_processor`).
        Unknown errors inside a single field do not reach this method at all:
        the :class:`MappingProcessor` skips the field and keeps the row.

        There is deliberately no ``tr.doRollBack(sync_point)`` per row: after a
        rollback the USM transaction is not usable any more.
        """
        try:
            result = self.process_row(tr, record)
        except:
            # Exception and Java throwables that are not Python exceptions.
            self._record_failure(tr, record, sys.exc_info()[1], traceback.format_exc())
            return

        if result is None or not result.is_processed:
            reason = result.reason if result is not None else "process_row returned no result"
            self.skipped_count += 1
            log_("Skipping record '%s': %s" % (record.getMoniker(), reason), LOG_DEBUG, record)
            self.on_record_skipped(tr, record, result)
        else:
            self.processed_count += 1
            self.on_record_processed(tr, record, result)

    def _record_failure(self, tr, record, exc, stack_trace):
        self.failed_count += 1
        if isinstance(exc, AmbiguousProcessorError):
            message = "%s: %s Conflicting processors: %s" % (type(exc).__name__, exc.message, exc.matching_processors)
        elif isinstance(exc, ValidationError):
            message = "%s: %s" % (type(exc).__name__, exc.message)
        else:
            message = "Failed to process '%s': %s: %s" % (record.getMoniker(), type(exc).__name__, exc)
            log_(stack_trace, LOG_EXCEPTION, record)
        log_(message, LOG_ERROR, record)
        self.on_record_failed(tr, record, exc)

    def prefetch(self, tr, chunk):
        # type: (ApiTransaction, list) -> None
        """
        Hook called once per chunk before its records are processed. Override
        to load the objects the chunk will look up into ``self.lookup_cache``.

        The base implementation does nothing: lookups are then only cached
        after their first ``find`` within the chunk.
        """
        pass

    def _process_in_chunks(self, tr, iterator, chunk_size, process_one):
        # type: (ApiTransaction, Any, int, Callable) -> None
        """
        Chunk-oriented main loop: read ``chunk_size`` records, prefetch,
        process every record with ``process_one(tr, record)``, commit, clear
        the lookup cache.

        The transaction is committed after every chunk with
        ``tr.doCommitResume()``; ``commitedAfter`` is not used in this mode.
        """
        self.lookup_cache = LookupCache()
        exhausted = False
        try:
            for chunk in chunked(iterator, chunk_size):
                try:
                    self.prefetch(tr, chunk)
                except Exception as e:
                    # Prefetching is an optimization only; fall back to find().
                    log_("Prefetch failed for chunk, falling back to single lookups: %s" % e, LOG_WARN)
                    log_(traceback.format_exc(), LOG_EXCEPTION)
                for record in chunk:
                    process_one(tr, record)
                tr.doCommitResume()
                self.lookup_cache.clear()
                log_("Chunk of %d records committed." % len(chunk), LOG_DEBUG)
            exhausted = True
        finally:
            if not exhausted and hasattr(iterator, "abort"):
                try:
                    iterator.abort()
                except:
                    log_(traceback.format_exc(), LOG_EXCEPTION)
            log_("%s lookup statistics: %s" % (type(self).__name__, self.lookup_cache.get_summary()), LOG_INFO)
            self.lookup_cache = None

    # --------------------------------------------------------------------------
    # Row pipeline
    # --------------------------------------------------------------------------

    @abstractmethod
    def process_row(self, tr, record):
        # type: (ApiTransaction, ApiBObject) -> RowResult
        """
        The pipeline for one record. Returns ``RowResult.processed(target,
        created)`` or ``RowResult.skipped(reason)``; raises if the record fails.

        Override to define your own pipeline. The concrete factories compose
        it from public steps (``resolve_source``, ``select_processor``,
        ``resolve_target``, ``run_processor``) that you can call from your
        override. Counting, logging, commits and chunking stay with the
        framework. For most customizations the hooks are preferable.
        """
        raise NotImplementedError("Subclasses must implement process_row()")

    @abstractmethod
    def get_source_bo(self, tr, row_bo):
        # type: (ApiTransaction, ApiBObject) -> ApiBObject
        """
        Find and return the source business object.
        """
        raise NotImplementedError("Subclasses must implement get_source_bo()")

    @abstractmethod
    def get_target_bo(self, tr, row_bo):
        # type: (ApiTransaction, ApiBObject) -> ApiBObject
        """
        Find and return the target business object.
        """
        raise NotImplementedError("Subclasses must implement get_target_bo()")

    # --------------------------------------------------------------------------
    # Customization hooks
    #
    # These hooks are the intended extension points of a factory. Subclasses can
    # override them to mangle/enrich the data provided by the repository or to
    # customize how processors are instantiated, without having to re-implement
    # the whole `process_all` loop. All base implementations preserve the
    # default behaviour, so overriding is entirely optional.
    # --------------------------------------------------------------------------

    def prepare_source_record(self, tr, row_bo):
        # type: (ApiTransaction, ApiBObject) -> ApiBObject
        """
        Hook to normalize or enrich a raw staging record before it is used.

        Called once per record (after :meth:`get_source_bo`) before the target
        BO is resolved and before mapping happens. Override this to mangle the
        data provided by the repository, e.g. to trim/upcase key fields, derive
        additional values, or look up reference data.

        Returning ``None`` (or :data:`undefined`) signals that the record should
        be skipped.

        The base implementation returns the record unchanged.
        """
        return row_bo

    def should_process(self, tr, source_record):
        # type: (ApiTransaction, ApiBObject) -> bool
        """
        Hook to decide whether a (prepared) source record should be processed.

        Override to implement a per-record filter. Returning ``False`` skips the
        record entirely (no target is resolved and no processor is built).

        The base implementation processes every record.
        """
        return True

    def build_processor(self, tr, processor_class, source_bo, target_bo, **kwargs):
        # type: (ApiTransaction, type, ApiBObject, ApiBObject, **Any) -> AbstractProcessor
        """
        Hook that is the single place where processors are instantiated.

        Override this to customize processor construction, e.g. to pass extra
        constructor arguments, inject shared services/caches, or wrap the
        processor instance. All factory code routes processor creation through
        this method.

        The base implementation simply constructs ``processor_class`` with the
        given arguments.
        """
        return processor_class(tr, source_bo, target_bo, **kwargs)

    def on_target_created(self, tr, target_bo, source_record):
        # type: (ApiTransaction, ApiBObject, ApiBObject, **Any) -> None
        """
        Hook invoked when a brand new target BO has been created for a record.

        Override for cross-cutting logic on creation (e.g. stamping audit
        fields). The base implementation does nothing.
        """
        pass

    def on_target_found(self, tr, target_bo, source_record):
        # type: (ApiTransaction, ApiBObject, ApiBObject) -> None
        """
        Hook invoked when an existing target BO has been matched for a record.

        Override for cross-cutting logic on update. The base implementation does
        nothing.
        """
        pass

    def on_record_processed(self, tr, record, result):
        # type: (ApiTransaction, ApiBObject, RowResult) -> None
        """
        Hook invoked after a record has been processed successfully.

        Override e.g. to mark the staging record as processed. ``result``
        carries the target BO and whether it was created. The base
        implementation does nothing.
        """
        pass

    def on_record_skipped(self, tr, record, result):
        # type: (ApiTransaction, ApiBObject, RowResult) -> None
        """
        Hook invoked when a record was skipped; ``result.reason`` says why.
        The base implementation does nothing.
        """
        pass

    def on_record_failed(self, tr, row_bo, exc):
        # type: (ApiTransaction, ApiBObject, Exception) -> None
        """
        Hook invoked when processing a record raised an exception.

        Called after the framework has accounted for the failure (counters,
        logging). Override for custom error handling, such as writing the error
        back to the staging record.

        Re-raising ``exc`` (or raising another exception) aborts the whole
        import; in chunk mode the iterator is aborted cleanly. The base
        implementation does nothing, so processing continues.
        """
        pass

    def get_summary(self):
        return "Successfully processed: %d\nSkipped: %d\nFailed: %d" % (
            self.processed_count, self.skipped_count, self.failed_count)

class AbstractReconciler(object):
    """Abstract base class for deactivating obsolete target records."""
    __metaclass__ = ABCMeta

    def __init__(self, reconciliation_baseline):
        assert isinstance(reconciliation_baseline, AbstractReconciliationBaseline)
        self.reconciliation_baseline = reconciliation_baseline
        self.deactivated_count = 0

    @abstractmethod
    def run(self, tr, active_keys):
        # type: (ApiTransaction, set) -> None
        """
        Runs the reconciliation process, deactivating target records that are
        no longer present in the source data.
        Args:
            tr: The transaction context for the reconciliation.
            active_keys: A set of keys that are still active in the source data.
                The keys are monikers gathered during the import phase.
        """
        raise NotImplementedError("Subclasses must implement this method")

    @abstractmethod
    def deactivate_record(self, tr, bo):
        # type: (ApiTransaction, ApiBObject) -> None
        """
        Deactivate or delete the given record.
        """
        raise NotImplementedError("Subclasses must implement this method")

class AbstractReconciliationBaseline(object):
    """
    Abstract base class for fetching all active target records for reconciliation.
    This class is used to define the baseline for reconciliation, such as
    which target records are considered active and should be checked against
    the source data.

    Arguments:
        target_bo_name (str): The name of the target business object type.
        active_condition (str): A condition to filter active records, e.g. "status == 'ACTIVE'".
    """
    __metaclass__ = ABCMeta

    def __init__(self, target_bo_name, active_condition="status == 'ACTIVE'"):
        self.target_bo_name = target_bo_name
        self.active_condition = active_condition

    @abstractmethod
    def get_all_active_records(self, tr):
        raise NotImplementedError("Subclasses must implement get_all_active_records()")

# ==============================================================================
# 3. ATTRIBUTE MAPPING FRAMEWORK
# ==============================================================================

class ProcessingContext(object):
    """Provides a controlled context to a custom processor function."""
    def __init__(self, processor, source_field_name, target_field_name, collect_bos=True):
        self.processor = processor
        self.source_field_name = source_field_name
        self.target_field_name = target_field_name
        self._value_store = {}
        self.collect_bos = collect_bos # Hook for mem optimization

    def store_value(self, field, value):
        # type: (AbstractField, Any) -> None
        field_name = field.target_field
        self._value_store[field_name] = value

    def get_value(self, field):
        # type: (AbstractField) -> Any
        field_name = field.target_field
        return self._value_store.get(field_name, undefined)

    def get_source(self):
        return self.processor.source
    source = property(get_source)

    def get_target(self):
        return self.processor.target
    target = property(get_target)

    def add_touched_object(self, bo):
        if bo and self.collect_bos:
            self.processor.add_touched_object(bo)

    def get_transaction(self):
        return self.processor.transaction
    transaction = property(get_transaction)

    @property
    def lookup_cache(self):
        """The factory's :class:`LookupCache` in chunk mode, otherwise ``None``."""
        return self.processor.lookup_cache

    @property
    def is_create(self):
        return self.processor.is_create

    @property
    def is_update(self):
        return self.processor.is_update

    def get_pending_value(self, field_name):
        # type: (str) -> Any
        """
        During mapping values are not directly set on the target object but
        stored in a temporary dictionary. This method allows to retrieve allready
        extracted an processed values for a given field name.
        Arguments:
            field_name (str): The name of the mapped field.
        Returns:
            The processed value of the field or `undefined` if no value was
            processed yet.
        """
        return self.processor.get_pending_value(field_name)


class LookupContext(object):
    """
    The context user functions get when a value is computed *before* a record
    is mapped, i.e. while there is no processor yet:

    * a match key's ``processor_func``, which the factory calls to find the
      target (:meth:`MappingProcessorFactory.get_target_bo`, prefetch);
    * a ``RelationField``'s ``lookup_value_func`` while
      :meth:`MappingProcessorFactory.prefetch` loads the related objects of a
      chunk (only for fields with ``prefetch=True``).

    It offers the read side of :class:`ProcessingContext` (``source``,
    ``target``, ``transaction``, ``lookup_cache``, ``is_create``,
    ``is_update``) with these differences, which such a function may have to
    handle:

    * ``processor`` is ``None``; a function can use this to tell that it runs
      ahead of the mapping.
    * ``target`` is the target BO if it is already known (during the prefetch
      of relations: the target found in the database), otherwise ``None``
      (new target, or the target was not prefetched).
    * ``is_create`` is always ``False``; ``is_update`` is ``True`` only if
      ``target`` is known.
    * Nothing has been mapped yet: :meth:`get_pending_value` returns
      ``undefined``.
    * :meth:`add_touched_object` does nothing.
    """

    processor = None

    def __init__(self, transaction, source, source_field_name=None, target_field_name=None,
                 target=None, lookup_cache=None):
        self.transaction = transaction
        self.source = source
        self.target = target
        self.source_field_name = source_field_name
        self.target_field_name = target_field_name
        self.lookup_cache = lookup_cache
        self.is_create = False
        self.is_update = target is not None

    def get_source(self):
        return self.source

    def get_target(self):
        return self.target

    def get_transaction(self):
        return self.transaction

    def add_touched_object(self, bo):
        pass

    def get_pending_value(self, field_name):
        return undefined


class MappingProcessor(AbstractProcessor):
    """Default implementation of a Processor"""
    __metaclass__ = MappingProcessorMetaclass

    _generate_key = None

    def __init__(self, tr, source_bo, target_bo, is_create=False):
        super(MappingProcessor, self).__init__(tr, source_bo, target_bo)
        self.add_touched_object(target_bo)
        self.is_create = is_create
        self.is_update = not is_create
        self._queue = []

    @classmethod
    def get_match_key(cls):
        result = None
        for field in getattr(cls.meta, "fields", []):
            if field.match_key:
                result = field
        return result

    def process(self):
        """
        Maps all fields in two phases (compute all values, then write them).

        Error policy per field:

        * :class:`ValidationError` -> re-raised; the row fails. Values are only
          written after all fields were computed, so a validation error from
          ``map_value`` leaves the target untouched; the factory removes a
          newly created target.
        * any other error -> logged, the field is skipped, the row continues.
        """
        log_("Applying declarative mappings using %s..." % self.__class__.__name__, LOG_FINER, self.source)
        if not hasattr(self, '__processing_order__'):
            log_("`__processing_order__` not defined for %s. Field processing order is not guaranteed." % self.__class__.__name__, LOG_FINER, self.source)

        queue = self._queue
        for descriptor in self.meta.fields:
            try:
                context = ProcessingContext(self, descriptor.source_field, descriptor.target_field, collect_bos=type(self).meta.collect_bos)
                descriptor.map_value(context)
            except ValidationError as e:
                raise
            except Exception as e:
                log_("Could not map field '%s' to target '%s': %s" % (descriptor.source_field, descriptor.target_field, e), LOG_WARN, self.source)
                stack_trace = traceback.format_exc()
                log_(stack_trace, LOG_EXCEPTION, self.source)
            except:
                stack_trace = traceback.format_exc()
                log_(stack_trace, LOG_EXCEPTION, self.source)
            else:
                queue.append((descriptor, context))

        for descriptor, context in queue:
            try:
                descriptor.set_target_value(context)
            except ValidationError:
                # A validation error rejects the whole row instead of being swallowed.
                raise
            except (Exception, S3ConversionException) as e:
                value = context.get_value(descriptor)
                log_("Could not save value '%s' form '%s' to target '%s': %s" % (value, descriptor.source_field, descriptor.target_field, e), LOG_WARN, self.source)
                stack_trace = traceback.format_exc()
                log_(stack_trace, LOG_EXCEPTION, self.source)
            except:
                stack_trace = traceback.format_exc()
                log_(stack_trace, LOG_EXCEPTION, self.source)

    @classmethod
    def get_field(cls, field_name):
        for field in cls.meta.fields:
            if field.target_field == field_name:
                return field

    @classmethod
    def generate_key(cls):
        """
        Whether a new target BO gets a generated business key
        (``createBO(tr, generate_key)``): ``_generate_key`` if a subclass sets
        it, otherwise ``True`` if the target type has a business key
        attribute. ``None`` if neither is known (no own target type).
        """
        if cls._generate_key is not None:
            return cls._generate_key
        target_type = cls.meta.target_type
        if target_type:
            return True if target_type.getBusinessKeyAttrName() else False
        return None

    def get_pending_value(self, field_name):
        # type: (str) -> Any
        """
        During mapping values are not directly set on the target object but
        stored in a temporary dictionary. This method allows to retrieve allready
        extracted an processed values for a given field name.
        Arguments:
            field_name (str): The name of the mapped field.
        Returns:
            The processed value of the field or `undefined` if no value was
            processed yet.
        """
        cls = type(self)
        this_field = cls.get_field(field_name)
        for field, context in self._queue:
            if this_field == field:
                return context.get_value(field)
        else:
            return undefined

    def pre_process(self): pass

    def post_process(self): pass

    def add_touched_object(self, bo):
        super(MappingProcessor, self).add_touched_object(bo)

    def get_active_keys(self):
        return super(MappingProcessor, self).get_active_keys()

# ==============================================================================
# 3.1 Descriptor Fields
# ==============================================================================

class PlainField(AbstractField):
    """A descriptor for mapping simple, direct field-to-field values."""

    def __init__(self, source_field, processor_func=None, match_key=False, prefetch=None, **kwargs):
        # type: (str, callable, bool, bool, **Any) -> None
        """
        Initializes the field descriptor.
        Arguments:
            source_field (str): The name of the field on the source business object.
            processor_func (callable): An optional function that processes the value
                before setting it on the target business object. The signature should be:
                `processor_func(context: ProcessingContext, source_value: Any) -> Any`
            match_key (bool): The field identifies the target object.
            prefetch (bool): Only for a match key. In chunk mode the targets of
                a chunk are loaded with one ``in()`` query instead of one
                ``find`` each. ``None`` (default): only without a
                ``processor_func``. ``True``: also with one; the function then
                runs twice per record (once ahead of the mapping with a
                :class:`LookupContext`) and must be free of side effects.
                ``False``: never.
        """
        if prefetch is not None and not match_key:
            raise AssertionError("'prefetch' only applies to a match key (match_key=True).")
        super(PlainField, self).__init__(source_field=source_field, processor_func=processor_func,
                                         match_key=match_key, prefetch=prefetch, **kwargs)

    def get_processed_value(self, context):
        source_bo = context.get_source()
        source_value = source_bo.getBOField(self.source_field).getValue()
        if self.processor_func:
            return self.processor_func(context, source_value)
        else:
            return source_value

    def map_value(self, context):
        final_value = self.get_processed_value(context)
        context.store_value(self, final_value)

class StaticField(AbstractField):
    """A descriptor for setting a static, predefined value on a target field."""
    def __init__(self, value=undefined, processor_func=None, **kwargs):
        if value is undefined:
            assert processor_func, "StaticField must have a value or a processor function defined."
        super(StaticField, self).__init__(processor_func=processor_func, **kwargs)
        self.value = value

    def get_processed_value(self, context):
        if self.processor_func:
            return self.processor_func(context, self.value)
        else:
            return self.value

    def map_value(self, context):
        final_value = self.get_processed_value(context)
        context.store_value(self, final_value)


class RelationField(AbstractField):
    """
    Maps a related business object onto an ObjectLink or CollectionLink of the
    target, with optional find-or-create.

    The value of ``source_field`` is the *lookup value*. How the related object
    is determined from it (one way per field), from fastest to most flexible:

    1. ``target_lookup_field``: the object whose ``target_lookup_field`` equals
       the lookup value. With ``lookup_value_func`` the compared value is
       computed first (e.g. a hash over several fields). In chunk mode these
       lookups are loaded for the whole chunk with ``in()`` queries (see
       :meth:`MappingProcessorFactory.prefetch`; with ``lookup_value_func``
       only if the field sets ``prefetch=True``).
    2. ``target_lookup_func``: a function builds an arbitrary condition. Costs
       one ``find`` per distinct condition (per chunk in chunk mode); cannot
       be prefetched.
    3. ``processor_func``: a function returns the related object itself. The
       framework neither caches nor prefetches anything for it.

    If 1. or 2. finds nothing and the lookup value is not empty,
    ``on_not_found_create`` creates the related object; in chunk mode the new
    object is registered in the lookup cache, so later records of the chunk
    that need it do not create it again.
    """
    def __init__(self, source_field, target_bo_name, target_lookup_field=None, on_not_found_create=None,
                 processor_func=None, target_lookup_func=None, lookup_value_func=None, prefetch=None, **kwargs):
        """
        Args:
            source_field (str): Field of the source record that holds the
                lookup value.
            target_bo_name (str): BO type of the related object.
            target_lookup_field (str): Attribute of the related object that is
                compared (``==``) with the lookup value, or with the result of
                ``lookup_value_func``.
            on_not_found_create (dict or callable): Creates the related object
                if the lookup finds nothing and the lookup value is not empty.
                A dict maps attribute names of the new object to
                :class:`ValueSource` instances. A callable is called as
                ``on_not_found_create(context, lookup_value)`` with the *raw*
                lookup value (also with a ``lookup_value_func``) and returns
                the related object or ``None``.
            processor_func (callable): ``processor_func(context, lookup_value)``
                returns the related object itself, or ``undefined`` to leave
                the target field untouched. Replaces the lookup.
            target_lookup_func (callable):
                ``target_lookup_func(context, lookup_value)`` returns the
                condition for the lookup, or ``undefined`` to leave the target
                field untouched. Not combinable with ``target_lookup_field``.
            lookup_value_func (callable):
                ``lookup_value_func(context, lookup_value)`` returns the value
                that is compared with ``target_lookup_field`` instead of the
                raw lookup value, e.g. a hash. Needs ``target_lookup_field``;
                has no effect together with ``processor_func`` and is
                therefore rejected there. It is called for every record, also
                for an empty lookup value, and may return:

                * a value: the lookup is ``target_lookup_field == value``;
                * ``undefined``: the target field is left untouched;
                * ``None`` or another empty value: treated like an empty
                  lookup value (an ObjectLink is cleared).

                Unlike ``target_lookup_func`` the lookup stays an equality on
                one attribute, so chunk mode can prefetch it (``prefetch``).
            prefetch (bool): Whether chunk mode loads the lookups of this field
                for the whole chunk with ``in()`` queries ahead of the mapping
                (see :meth:`MappingProcessorFactory.prefetch`):

                * ``None`` (default): yes for a plain ``target_lookup_field``,
                  no with a ``lookup_value_func``.
                * ``True``: also with a ``lookup_value_func``. The function
                  then runs twice per record, once ahead of the mapping with
                  a :class:`LookupContext`, and must be free of side effects.
                * ``False``: never; every distinct value costs one ``find``
                  per chunk.

                Lookups via ``target_lookup_func`` or ``processor_func`` cannot
                be prefetched; ``prefetch=True`` is rejected there.
            **kwargs: Attribute values for the link object of an N:M
                CollectionLink (plain values or :class:`ValueSource`).
        """
        super(RelationField, self).__init__(source_field, processor_func, prefetch=prefetch)
        if target_lookup_field and target_lookup_func:
            raise AssertionError("Either define 'target_lookup_field' or 'target_lookup_func', never both!")
        if prefetch and (not target_lookup_field or processor_func or target_lookup_func):
            raise AssertionError("'prefetch=True' needs a lookup by 'target_lookup_field'; lookups via "
                                 "'processor_func' or 'target_lookup_func' cannot be prefetched.")
        if lookup_value_func and not target_lookup_field:
            raise AssertionError("'lookup_value_func' needs 'target_lookup_field': its result is compared with that attribute.")
        if lookup_value_func and processor_func:
            raise AssertionError("'lookup_value_func' has no effect together with 'processor_func', "
                                 "which returns the related object itself.")
        self.target_bo_name = target_bo_name
        self.target_type = _vm().getBOType(target_bo_name)
        self.target_lookup_field = target_lookup_field
        self.on_not_found_create = on_not_found_create
        self.generate_key = True if self.target_type.getBusinessKeyAttrName() else False
        self.target_lookup_func = target_lookup_func
        self.lookup_value_func = lookup_value_func
        self.kwargs = kwargs

    def _create_related_bo(self, context, lookup_value):
        """Creates a new related BO based on the on_not_found_create config."""
        source_bo = context.get_source()
        log_("Creating new related object for '%s' in BO '%s'" % (lookup_value, self.target_bo_name), LOG_DEBUG, source_bo)
        if callable(self.on_not_found_create):
            return self.on_not_found_create(context, lookup_value)

        attribute_dict = {}
        for field, value_source in self.on_not_found_create.items():
            if not isinstance(value_source, ValueSource):
                raise TypeError("Value for 'on_not_found_create' must be an instance of a ValueSource class (Static, FromSource, etc.)")

            value = value_source.get_value(context)
            if value is None:
                continue
            attribute_dict[field] = value

        tr = context.get_transaction()
        new_bo = self.target_type.createBO(tr, self.generate_key)

        for field, value in attribute_dict.items():
            bo_field = new_bo.getBOField(field)
            if bo_field.isCollectionLink():
                rel_bo = link_nm(new_bo, value, field)
                if rel_bo:
                    context.add_touched_object(rel_bo)
            elif bo_field.isObjectLink():
                bo_field.setObject(value)
            else:
                bo_field.setValue(value)

        return new_bo

    def get_lookup_value(self, context):
        """The raw lookup value: the value of ``source_field`` on the source record."""
        source_bo = context.get_source()
        return source_bo.getBOField(self.source_field).getValue()

    def get_target_lookup_value(self, context, lookup_value):
        """
        The value compared with ``target_lookup_field``: the result of
        ``lookup_value_func(context, lookup_value)`` if one is configured,
        otherwise ``lookup_value`` unchanged.

        Used by :meth:`get_processed_value` and, ahead of the mapping, by
        :meth:`MappingProcessorFactory.prefetch` (then with a
        :class:`LookupContext`).
        """
        if self.lookup_value_func:
            return self.lookup_value_func(context, lookup_value)
        return lookup_value

    def can_prefetch(self):
        """
        Whether :meth:`MappingProcessorFactory.prefetch` loads the lookups of
        this field for a whole chunk. They must be an equality on
        ``target_lookup_field``; lookups via ``processor_func`` or
        ``target_lookup_func`` never are. Otherwise:

        * ``prefetch`` set on the field: that decides.
        * ``prefetch=None``: yes without a ``lookup_value_func``.
        """
        if not self.target_lookup_field or self.processor_func or self.target_lookup_func:
            return False
        if self.prefetch is not None:
            return self.prefetch
        return not self.lookup_value_func

    def map_value(self, context):
        """Resolve the related BO for this mapping and store it on the context.

        Reads the lookup value from the source BO and determines the related
        target BO using one of the configured resolution strategies (in order
        of precedence):

        1. ``processor_func`` — custom callable that returns the related BO,
           ``undefined`` to skip the mapping, or a falsy value if no result.
        2. ``target_lookup_field`` — an equality condition on that attribute
           with the lookup value, or with the result of ``lookup_value_func``
           (see :meth:`get_target_lookup_value`).
        3. ``target_lookup_func`` — custom callable that builds the query
           condition dynamically.

        If no BO is found via strategies 2 or 3 and ``on_not_found_create`` is
        enabled, a new related BO is created via ``_create_related_bo``.

        The value stored on the context is one of:

        * ``CLEAR_LINK`` — no related BO could be resolved: the lookup value is
          empty and no ``target_lookup_func`` is configured; the target ObjectLink should
          be cleared.
        * A related BO instance — resolved successfully; should be applied to
          the target field.
        * ``undefined`` — nothing actionable (processor skipped, lookup
          failed, or no strategy applied); the target field should be left
          untouched.

        A DEBUG message is logged when a lookup strategy fails to find or
        create a related BO despite a non-empty lookup value.

        Note:
            This method only resolves and stores the related BO. Applying it
            to the target field is the responsibility of
            :meth:`set_target_value`.

        Args:
            context: The mapping context providing access to the source BO,
                target BO, transaction, and value storage.
        """

        result = self.get_processed_value(context)
        context.store_value(self, result)

    def get_processed_value(self, context):
        """Resolve the related BO for this mapping without storing it.

        Applies the same resolution strategies as :meth:`map_value` (processor
        function, ``target_lookup_field`` or ``target_lookup_func``, optionally
        followed by find-or-create) and returns the resolved value. This is the
        value :meth:`map_value` stores on the context and is also used when a
        ``RelationField`` acts as a match key (see
        ``MappingProcessorFactory.get_target_bo``).

        Returns one of:

        * ``CLEAR_LINK`` — the lookup value (with ``lookup_value_func``: its
          result) is empty and no ``target_lookup_func`` is configured, or the
          lookup found nothing and nothing is created.
        * A related BO instance — resolved successfully.
        * ``undefined`` — nothing actionable (``target_lookup_func``,
          ``lookup_value_func`` or ``processor_func`` returned ``undefined``).

        Args:
            context: The mapping context providing access to the source BO,
                target BO, transaction, and value storage.
        """
        lookup_value = self.get_lookup_value(context)
        if self.processor_func:
            return self.processor_func(context, lookup_value)

        if self.target_lookup_field:
            target_lookup_value = self.get_target_lookup_value(context, lookup_value)
            if target_lookup_value is undefined:
                return undefined
            if not target_lookup_value:
                return CLEAR_LINK
            # MappingProcessorFactory.prefetch stores its results under exactly this string.
            condition = equals_condition(self.target_lookup_field, target_lookup_value)
        elif self.target_lookup_func:
            condition = self.target_lookup_func(context, lookup_value)
        elif not lookup_value:
            return CLEAR_LINK
        else:
            # This should never happen since __init__ validates the configuration.
            raise ProgrammingError("No mapping strategy configured for '%s (%s)'" % (type(self).__name__, self.target_field))

        if condition is undefined:
            return undefined

        return self.get_or_create_related_bo(context, condition, lookup_value)

    def get_or_create_related_bo(self, context, condition, lookup_value):
        tr = context.transaction
        trl_type = type(context.processor).meta.trl_type
        cache = context.lookup_cache

        related_bo = _get_bo_strict(tr, self.target_type, condition, cache, trl_type=trl_type)

        if not related_bo and lookup_value and  self.on_not_found_create:
            related_bo = self._create_related_bo(context, lookup_value)
            if cache is not None and _is_bo(related_bo):
                # The next record of the chunk that needs the same new object
                # gets it from the cache (no find, no createFilterForNewObjects).
                cache.add_created(self.target_type, condition, trl_type, related_bo)

        if related_bo:
            return related_bo

        if lookup_value:
            log_("Could not find or create a related object for '%s' in BO '%s'"
                 % (lookup_value, self.target_bo_name), LOG_DEBUG, context.source)

        return CLEAR_LINK

    def set_target_value(self, context):
        """Apply the previously resolved related BO to the target field.

        Consumes the value stored on the context by :meth:`map_value` and
        updates the target BO accordingly:

        * ``undefined`` — the mapping is skipped (a FINER log entry is
          emitted) and the target field is left untouched.
        * ``CLEAR_LINK`` — if the target field is an ObjectLink, it is
          cleared via ``setObject(None)``.
        * A related BO — applied to the target field based on its type:

            - **CollectionLink**: a link BO is created via ``link_nm``, any
              configured ``kwargs`` (including ``ValueSource`` values
              resolved against the context) are written to it, and the link
              BO is registered as touched on the context.
            - **ObjectLink**: the related BO is assigned via
              ``setObject(related_bo)``.

          The related BO itself is also registered as touched on the
          context.

        Note:
            :meth:`map_value` must have been called on the same context
            beforehand to populate the stored value.

        Args:
            context: The mapping context providing access to the target BO
                and the previously stored related BO.
        """
        related_bo = context.get_value(self)

        if related_bo is undefined:
            log_("Processor function returned undefined for '%s'. Skipping mapping."
                 % self.source_field, LOG_FINER, context.get_source())
            return

        target_bo = context.get_target()
        target_field = target_bo.getBOField(self.target_field)

        if related_bo is CLEAR_LINK:
            if target_field.isObjectLink() and not target_field.isCollectionLink():
                target_field.setObject(None)
            return

        if target_field.isCollectionLink() and target_bo and related_bo:
            link_bo = link_nm(target_bo, related_bo, self.target_field)
            if link_bo:
                for f, v in self.kwargs.items():
                    val = v.get_value(context) if isinstance(v, ValueSource) else v
                    link_bo.getBOField(f).setValue(val)
                context.add_touched_object(link_bo)
        elif target_field.isObjectLink():
            target_field.setObject(related_bo)

        context.add_touched_object(related_bo)

class StaticRelationField(RelationField):
    def __init__(self, target_bo_name, target_lookup_field, lookup_value, on_not_found_create=None, **kwargs):
        self._lookup_value = lookup_value
        self._related_bo = None
        super(StaticRelationField, self).__init__(None, target_bo_name, target_lookup_field, on_not_found_create, **kwargs)

    def get_lookup_value(self, context):
        return self._lookup_value

    def can_prefetch(self):
        """Never: the related object is looked up once and then kept on the field."""
        return False

    def get_processed_value(self, context):
        if not self._related_bo:
            self._related_bo = super(StaticRelationField, self).get_processed_value(context)
        return self._related_bo

class ChainedRelationField(RelationField):
    """
    A specialized RelationField that uses an internal factory to resolve the related BO.
    This is useful for handling more complex relationships that require multiple fields
    or custom logic to resolve.
    """
    def __init__(self, source_field, processor_or_factory, **kwargs):
        if isinstance(processor_or_factory, AbstractFactory):
            self.factory = processor_or_factory
            assert self.factory.is_chained, \
                "The factory passed to ChainedRelationField must be built via as_chained()."
        elif isinstance(processor_or_factory, type) and issubclass(processor_or_factory, AbstractProcessor):
            self.factory = MappingProcessorFactory.as_chained(default_processor_class=processor_or_factory)
        else:
            raise TypeError(
                "processor_or_factory must be a chained AbstractFactory or an "
                "AbstractProcessor subclass, got %r" % (processor_or_factory,))

        # The target BO type is dictated by the chained factory's processor mapping.
        target_type = self.factory.target_type
        assert target_type is not None, \
            "Could not determine the target BO type for the chained factory."
        target_bo_name = target_type.getName()

        super(ChainedRelationField, self).__init__(
            source_field, target_bo_name, **kwargs)

    def can_prefetch(self):
        """Never: the chained factory resolves the related object."""
        return False

    def map_value(self, context):
        lookup_value = self.get_lookup_value(context)

        if not lookup_value:
            result = CLEAR_LINK
        else:
            result = self.factory.process_chained(context)

        if result is not undefined:
            context.store_value(self, result)


# ==============================================================================
# 3.2 Helper Classes for RelationField processing
# ==============================================================================

class ValueSource(object):
    """Abstract base class for instructions on how to get a value."""
    __metaclass__ = ABCMeta

    @abstractmethod
    def get_value(self, context):
        pass

class Static(ValueSource):
    """An instruction to use a static, predefined value."""
    def __init__(self, value, processor_func=None):
        self.value = value
        self.processor_func = processor_func

    def get_value(self, context):
        if self.processor_func:
            return self.processor_func(context, self.value)
        else:
            return self.value

class FromSource(ValueSource):
    """An instruction to get a value from a field on the source record."""
    def __init__(self, source_field, processor_func=None):
        self.source_field = source_field
        self.processor_func = processor_func

    def get_value(self, context):
        source_bo = context.get_source()
        value = source_bo.getBOField(self.source_field).getValue()
        if self.processor_func:
            value = self.processor_func(context, value)

        return value

class FromAnywhere(ValueSource):
    """
    An instruction to get a value by executing a custom function.
    The signature of the function should be:
        `callable_func(context: ProcessingContext) -> Any`
    """
    def __init__(self, processor_func):
        self.processor_func = processor_func

    def get_value(self, context):
        return self.processor_func(context, None)



# ==============================================================================
# 4. RELATIONSHIP PROCESSING FRAMEWORK
# ==============================================================================

class RelationshipProcessor(AbstractProcessor):
    """
    Base class for a processor that creates a single relationship
    between two business objects.

        It must be subclassed!

    """
    __metaclass__ = RelationshipProcessorMetaclass
    # Subclasses must define this attribute
    rel_attr_name = None  # The name of the relationship attribute on the source BO.

    def process(self):
        rel_bo = None
        rel_attr_name = type(self).rel_attr_name
        source_bo = self.source
        target_bo = self.target
        rel_field = source_bo.getBOField(rel_attr_name)
        if rel_field.isCollectionLink():
            if target_bo:
                rel_bo = link_nm(source_bo, target_bo, rel_attr_name)
                if rel_bo:
                    self.add_touched_object(rel_bo)
        else:
            rel_field.setObject(target_bo)

        return rel_bo

    def pre_process(self): pass

    def post_process(self): pass

    def add_touched_object(self, bo):
        super(RelationshipProcessor, self).add_touched_object(bo)

    def get_active_keys(self):
        return super(RelationshipProcessor, self).get_active_keys()

    # Let abc take care of checking subclasses define this property as documented above.
    @abstractproperty
    def rel_attr_name(cls): pass

class _RulesMixin(object):
    def _get_processor_class(self, tr, staging_record, log=True):
        matching_classes = [p_class for matcher, p_class in self.rules if matcher(staging_record)]

        if len(matching_classes) > 1:
            raise AmbiguousProcessorError(
                "More than one processor rule matched for record.",
                matching_processors=[cls.__name__ for cls in matching_classes]
            )

        processor_class = matching_classes[0] if matching_classes else self.default_processor_class

        if processor_class and log:
            log_("Selected processor '%s' for record." % processor_class.__name__, LOG_FINE, staging_record)

        return processor_class

    def select_processor(self, tr, source_record):
        # type: (ApiTransaction, ApiBObject) -> type
        """
        Pipeline step: selects the processor class for a (prepared) record via
        the rules, falling back to the default processor class. Returns
        ``None`` if nothing matches; raises :class:`AmbiguousProcessorError` if
        more than one rule matches.

        Rules are ``(matcher, processor_class)`` tuples, ``matcher(record)``
        returns ``True`` if the processor is responsible for the record. In
        chunk mode the matchers also run during
        :meth:`MappingProcessorFactory.prefetch`, so they must be free of side
        effects.
        """
        return self._get_processor_class(tr, source_record)

class RelationProcessorFactoryBase(_RulesMixin, AbstractFactory):
    """
    This is a base class for a relationship processor factory that MUST be subclassed.
    It handles relationships between business objects.
    This factory processes records from a repository and creates relationships
    between source and target business objects based on the defined rules.

    Arguments:
        source_repository (AbstractRepository): An object that provides the relationship data rows.
        default_processor_class (AbstractProcessor): A processor that creates the relation betwee given
        source and target bos.
        rules (list of tuples): A list of tuples where each tuple contains a matcher function and
            a processor class. The matcher function should take a staging record and return True if it matches
            the rule. The processor class should be a subclass of AbstractProcessor that will handle the matched
            records. If no rules are provided, the default_processor_class will be used for all records.
            The signature of the matcher function should be:
            `matcher(staging_record: Any) -> bool`
    """
    ###########################################
    # Subclasses must define these attributes #
    source_bo_name = None
    source_bo_key_attribute = None
    stage_bo_source_attribute = None

    target_bo_name = None
    target_bo_key_attribute = None
    stage_bo_target_attribute = None
    ###########################################

    def __init__(self, source_repository, default_processor_class=None, rules=None):
        # type: (AbstractRepository, AbstractProcessor, List[Tuple]) -> None
        super(RelationProcessorFactoryBase, self).__init__(source_repository, default_processor_class, rules)
        cls = type(self)
        self.source_bo_type = _vm().getBOType(cls.source_bo_name)
        self.target_bo_type = _vm().getBOType(cls.target_bo_name)

        self.rules = rules if rules else []
        for func, cls in self.rules:
            assert callable(func), "Matcher must be a callable function."
            assert issubclass(cls, AbstractProcessor), "Processor class must be a subclass of AbstractProcessor"


    def get_source_condition(self, tr, row_bo):
        cls = type(self)
        source_condition = equals_condition(
            cls.source_bo_key_attribute,
            row_bo.getBOField(cls.stage_bo_source_attribute).getValue()
        )
        return source_condition

    def get_target_condition(self, tr, row_bo):
        cls = type(self)
        target_condition = equals_condition(
            cls.target_bo_key_attribute,
            row_bo.getBOField(cls.stage_bo_target_attribute).getValue()
        )
        return target_condition

    def get_source_bo(self, tr, row_bo):
        source_condition = self.get_source_condition(tr, row_bo)
        source_bo = _get_bo_strict(tr, self.source_bo_type, source_condition, self.lookup_cache)

        return source_bo

    def get_target_bo(self, tr, row_bo):
        target_condition = self.get_target_condition(tr, row_bo)
        target_bo = _get_bo_strict(tr, self.target_bo_type, target_condition, self.lookup_cache)

        return target_bo

    def process_row(self, tr, record):
        # type: (ApiTransaction, ApiBObject) -> RowResult
        """
        Pipeline for one relationship row: prepare the row, filter it, resolve
        the source and target BOs, select the processor and let it create the
        relationship.

        Returns ``RowResult.processed(target_bo)`` or
        ``RowResult.skipped(reason)``; raises if the row fails. See
        :class:`AbstractFactory` for what overriding this or one of its steps
        means.
        """
        row_bo = self.resolve_source(tr, record)
        if row_bo is None:
            return RowResult.skipped("prepare_source_record returned no record")
        if not self.should_process(tr, row_bo):
            return RowResult.skipped("should_process returned False")
        source_bo, target_bo = self.resolve_endpoints(tr, row_bo)
        if not source_bo or not target_bo:
            return RowResult.skipped("source or target BO not found")
        processor_class = self.select_processor(tr, row_bo)
        if not processor_class:
            return RowResult.skipped("no processor class matched")
        self.run_processor(tr, processor_class, source_bo, target_bo, row_bo)
        return RowResult.processed(target_bo)

    def resolve_source(self, tr, record):
        # type: (ApiTransaction, ApiBObject) -> ApiBObject
        """
        Pipeline step: applies the :meth:`prepare_source_record` hook to the
        raw row. Returns ``None`` if the row should be skipped.
        """
        row_bo = self.prepare_source_record(tr, record)
        return None if row_bo is undefined else row_bo

    def resolve_endpoints(self, tr, row_bo):
        # type: (ApiTransaction, ApiBObject) -> tuple
        """
        Pipeline step: returns ``(source_bo, target_bo)`` for the row, using
        :meth:`get_source_bo` and :meth:`get_target_bo` (cached in chunk mode).
        """
        return self.get_source_bo(tr, row_bo), self.get_target_bo(tr, row_bo)

    def run_processor(self, tr, processor_class, source_bo, target_bo, row_bo):
        # type: (ApiTransaction, type, ApiBObject, ApiBObject, ApiBObject) -> AbstractProcessor
        """
        Pipeline step: builds the processor (:meth:`build_processor` hook), runs
        its lifecycle (``pre_process``, ``process``, ``post_process``) and
        records the active keys for reconciliation, also if the processor
        fails. Returns the processor.
        """
        processor = self.build_processor(tr, processor_class, source_bo, target_bo, row_bo=row_bo)
        if self.lookup_cache is not None:
            processor.lookup_cache = self.lookup_cache
        try:
            processor.pre_process()
            processor.process()
            processor.post_process()
        finally:
            self.active_target_keys.add(source_bo.getMoniker())
            self.active_target_keys.add(target_bo.getMoniker())
            self.active_target_keys.update(processor.get_active_keys())
        return processor

    def get_summary(self):
        return "Processed relationship links: %d\nSkipped rows: %d\nFailed rows: %d" % (
            self.processed_count, self.skipped_count, self.failed_count)

    # Let abc take care of checking subclasses define these properties as documented above.
    @abstractproperty
    def source_bo_name(cls): pass
    @abstractproperty
    def source_bo_key_attribute(cls): pass
    @abstractproperty
    def stage_bo_source_attribute(cls): pass
    @abstractproperty
    def target_bo_name(cls): pass
    @abstractproperty
    def target_bo_key_attribute(cls): pass
    @abstractproperty
    def stage_bo_target_attribute(cls): pass

# ==============================================================================
# 5. CONCRETE FACTORY AND REPOSITORY IMPLEMENTATIONS
# ==============================================================================

class MappingProcessorFactory(_RulesMixin, AbstractFactory):
    """A factory that processes records from a repository and applies
    mapping rules to create or update target business objects.
    This factory uses a rule-based system to select the appropriate processor
    for each record based on the defined rules.
    Arguments:
        repository (AbstractRepository): An object that provides the records to be processed.
        default_processor_class (AbstractProcessor): The default processor class to use for processing source records.
        target_bo_name (str): Deprecated: define ``Meta.target_bo_name`` in the processor.
        source_key (str): Deprecated: mark the key field of the processor with ``match_key=True``.
        target_key (str): Deprecated: mark the key field of the processor with ``match_key=True``.
        rules (list of tuples): A list of tuples where each tuple contains a matcher function and
            a processor class. The matcher function should take a staging record and return True if it matches
            the rule. The processor class should be a subclass of AbstractProcessor that will handle the matched
            records. If no rules are provided, the default_processor_class will be used for all records.
            The signature of the matcher function should be:
            `matcher(staging_record: Any) -> bool`
    """
    def __init__(self, repository, default_processor_class=None, target_bo_name=None, source_key=None, target_key=None, rules=None):
        # type: (AbstractRepository, AbstractProcessor, str, str, str, List[Tuple]) -> None
        super(MappingProcessorFactory, self).__init__(repository, default_processor_class=default_processor_class, rules=rules)
        self._setup_mapping(target_bo_name=target_bo_name, source_key=source_key, target_key=target_key)

    def _init_state(self, source_repository, default_processor_class, rules, is_chained):
        super(MappingProcessorFactory, self)._init_state(source_repository, default_processor_class, rules, is_chained)
        #: ``(target_type, condition, trl_type)`` of the last :meth:`get_target_bo`
        #: call; lets :meth:`resolve_target` register a new target in the cache.
        self._last_target_lookup = None

    @classmethod
    def as_chained(cls, default_processor_class=None, rules=None):
        # type: (AbstractProcessor, List[Callable]) -> AbstractFactory
        """
        Alternative constructor!
        This is used when you need a full blown MappingProcessor for ChainedRelationField().
        The main difference here is that the factory is not fed by its own StageRepository. In
        fact this nested factory has no own repository but gets fed the records from the superior
        repository.

        It bypasses ``__init__``: the instance state comes from
        :meth:`_init_state`, which ``__init__`` calls as well, the mapping
        configuration from :meth:`_setup_mapping`. Subclasses that need
        additional state on chained factories extend :meth:`_init_state`
        rather than re-implementing ``as_chained``.
        """
        inst = cls.__new__(cls)
        inst._check_constructor_args(default_processor_class=default_processor_class, rules=rules)
        inst._init_state(None, default_processor_class, rules, is_chained=True)
        inst._setup_mapping()
        return inst

    def _setup_mapping(self, target_bo_name=None, source_key=None, target_key=None):
        self.generate_key = None
        self.target_type = None
        if self.default_processor_class:
            self.target_type = self.default_processor_class.meta.target_type

        if not self.target_type and target_bo_name:
            self.target_type = _vm().getBOType(target_bo_name)

        self.source_key = source_key
        self.target_key = target_key
        self.match_key_field = None
        processor_classes = [c for f, c in self.rules]
        if self.default_processor_class:
            processor_classes.append(self.default_processor_class)

        for cls in processor_classes:
            rules_target_type = cls.meta.target_type
            assert rules_target_type or self.target_type, \
                "No target_bo_name in Meta of processor class %s." % cls.__name__
            field = cls.get_match_key()
            if not field:
                assert self.source_key and self.target_key, \
                    "No field with match_key=True in processor class %s." % cls.__name__

        self._warn_deprecated_mapping(processor_classes, target_bo_name, source_key, target_key)

    def _warn_deprecated_mapping(self, processor_classes, target_bo_name, source_key, target_key):
        """
        Logs a warning for the deprecated target configuration on the factory:
        the arguments ``target_bo_name``, ``source_key`` and ``target_key``,
        and processors without ``Meta.target_bo_name`` or without a match key,
        which take the target type or key from the factory (or the target type
        from the default processor).
        """
        args = [name for name, value in (("target_bo_name", target_bo_name), ("source_key", source_key),
                                         ("target_key", target_key)) if value]
        if args:
            log_("%s: the arguments %s are deprecated. Define Meta.target_bo_name in the processor "
                 "and mark its key field with match_key=True." % (type(self).__name__, ", ".join(args)), LOG_WARN)
        for cls in sorted(set(processor_classes), key=lambda c: c.__name__):
            missing = []
            if not cls.meta.target_type:
                missing.append("Meta.target_bo_name")
            if not cls.get_match_key():
                missing.append("match key")
            if missing:
                log_("%s: processor %s has no %s and takes it from the factory. This is deprecated: define "
                     "Meta.target_bo_name and a field with match_key=True in the processor."
                     % (type(self).__name__, cls.__name__, " and no ".join(missing)), LOG_WARN)

    def get_source_bo(self, tr, row_bo):
        return row_bo

    def _get_match_spec(self, processor_class):
        """Returns ``(match_key_field, source_key, target_key, target_type)`` for a processor class."""
        match_key_field = processor_class.get_match_key() or self.match_key_field
        source_key = match_key_field.source_field if match_key_field else self.source_key
        target_key = match_key_field.target_field if match_key_field else self.target_key
        target_type = processor_class.meta.target_type or self.target_type
        return match_key_field, source_key, target_key, target_type

    @staticmethod
    def _match_condition(target_key, key_value):
        """The condition used to find the target BO. Prefetching relies on the exact same string."""
        return equals_condition(target_key, key_value)

    def get_target_bo(self, tr, row_bo, processor_class):
        match_key_field, source_key, target_key, target_type = self._get_match_spec(processor_class)
        key_value = self._get_match_key_value(tr, row_bo, match_key_field, source_key, target_key)
        assert key_value, "Data source contains invalid key value '%s' in '%s'." % (key_value, source_key)
        condition = self._match_condition(target_key, key_value)
        trl_type = processor_class.meta.trl_type
        # Remembered for resolve_target(), which registers a new target under it.
        self._last_target_lookup = (target_type, condition, trl_type)
        target_bo = _get_bo_strict(tr, target_type, condition, self.lookup_cache, trl_type=trl_type)

        return target_bo

    def prefetch(self, tr, chunk):
        # type: (ApiTransaction, list) -> None
        """
        Loads the objects the records of ``chunk`` will look up, before they
        are processed, so that their lookups are answered from the lookup cache
        instead of one ``find`` each. Two stages, each with ``in()`` queries of
        up to 500 values:

        1. **Targets:** the match key values of all records; one query per
           target type, key attribute and TRL.
        2. **Related objects:** the lookup values of every ``RelationField``
           that looks up by ``target_lookup_field`` (see
           :meth:`RelationField.can_prefetch`); one query per BO type,
           attribute and TRL. For reference data such as types or classes
           this is one query per chunk and field instead of one ``find`` per
           distinct value.

        Prefetching never changes which object a lookup finds. Results are
        stored under the exact condition the lookup uses later (see
        :meth:`LookupCache.prefetch_equal` for what is left to ``find``). A
        value computed here that differs from the one computed while mapping
        is simply not used; that lookup falls back to ``find``. The same holds
        for values of records that :meth:`prepare_source_record` changes,
        because the prefetch reads the raw record (:meth:`get_source_bo`).

        Each record is prefetched for the processor the rules select for it
        (:meth:`_get_processor_class`), so a factory with rules prefetches
        the targets and relations of every processor and target type in the
        chunk. The rule matchers therefore always run here once more per
        record and must be free of side effects. A matcher that decides
        differently here than in :meth:`select_processor` (e.g. because
        :meth:`prepare_source_record` changes the record) only costs a
        ``find``.

        Other user functions run here a second time per record only if
        their field opts in with ``prefetch=True`` (see
        :meth:`AbstractField.can_prefetch`, :meth:`RelationField.can_prefetch`):

        * a match key's ``processor_func``;
        * a ``RelationField``'s ``lookup_value_func``. It gets a
          :class:`LookupContext` whose ``target`` is the target found in
          stage 1, or ``None`` for a new target. If it raises, that lookup is
          left to ``find``.
        """
        cache = self.lookup_cache
        if cache is None:
            return
        records = self._prefetch_targets(tr, chunk, cache)
        self._prefetch_related(tr, records, cache)

    def _prefetch_targets(self, tr, chunk, cache):
        # type: (ApiTransaction, list, LookupCache) -> list
        """
        Stage 1 of :meth:`prefetch`. Returns ``(source_record,
        processor_class, target_bo)`` for every record that has a processor;
        ``target_bo`` is the prefetched target, or ``None`` if it does not
        exist yet or was not prefetched.
        """
        records = []
        groups = {}
        for record in chunk:
            try:
                source_record = self.get_source_bo(tr, record)
                processor_class = self._get_processor_class(tr, source_record, log=False)
            except Exception as e:
                # The record will fail (or succeed) again in process_row(); not our business here.
                log_("Prefetch skipped record: %s" % e, LOG_FINER, record)
                continue
            if not processor_class:
                continue
            try:
                target_lookup = self._get_prefetch_target_lookup(tr, source_record, processor_class)
            except Exception as e:
                log_("Prefetch skipped target of record: %s" % e, LOG_FINER, record)
                target_lookup = None
            records.append((source_record, processor_class, target_lookup))
            if target_lookup is not None:
                target_type, condition, trl_type, target_key, key_value = target_lookup
                group_key = (target_type.getName(), target_key, trl_type)
                if group_key not in groups:
                    groups[group_key] = (target_type, [])
                groups[group_key][1].append(key_value)

        for (_name, target_key, trl_type), (target_type, values) in groups.items():
            cache.prefetch_equal(tr, target_type, target_key, values, trl_type, self._match_condition)

        result = []
        for source_record, processor_class, target_lookup in records:
            target_bo = None
            if target_lookup is not None:
                target_type, condition, trl_type, _key, _value = target_lookup
                entry = cache.peek(target_type, condition, trl_type)
                if entry is not None and not entry[1]:
                    target_bo = entry[0]
            result.append((source_record, processor_class, target_bo))
        return result

    def _get_prefetch_target_lookup(self, tr, source_record, processor_class):
        # type: (ApiTransaction, ApiBObject, type) -> tuple
        """
        ``(target_type, condition, trl_type, target_key, key_value)`` of the
        target lookup of a record, or ``None`` if it is not prefetched (empty
        key, or the match key does not allow it, see
        :meth:`AbstractField.can_prefetch`).
        """
        match_key_field, source_key, target_key, target_type = self._get_match_spec(processor_class)
        if match_key_field and not match_key_field.can_prefetch():
            return None
        key_value = self._get_match_key_value(tr, source_record, match_key_field, source_key, target_key)
        if not key_value:
            return None
        trl_type = processor_class.meta.trl_type
        return target_type, self._match_condition(target_key, key_value), trl_type, target_key, key_value

    def _prefetch_related(self, tr, records, cache):
        # type: (ApiTransaction, list, LookupCache) -> None
        """
        Stage 2 of :meth:`prefetch`: computes the lookup values of the
        prefetchable ``RelationField``s for ``records`` (as returned by
        :meth:`_prefetch_targets`) and loads the related objects.
        """
        groups = {}
        for source_record, processor_class, target_bo in records:
            trl_type = processor_class.meta.trl_type
            for field in getattr(processor_class.meta, "fields", ()):
                if not isinstance(field, RelationField) or not field.can_prefetch():
                    continue
                context = LookupContext(tr, source_record, field.source_field, field.target_field,
                                        target=target_bo, lookup_cache=cache)
                try:
                    value = field.get_target_lookup_value(context, field.get_lookup_value(context))
                except Exception as e:
                    # The lookup is done (and fails or succeeds) again while mapping.
                    log_("Prefetch skipped lookup for '%s': %s" % (field.target_field, e), LOG_FINER, source_record)
                    continue
                if value is undefined or not value:
                    continue
                group_key = (field.target_type.getName(), field.target_lookup_field, trl_type)
                if group_key not in groups:
                    groups[group_key] = (field.target_type, [])
                groups[group_key][1].append(value)

        for (_name, attr_name, trl_type), (bo_type, values) in groups.items():
            # equals_condition: the condition RelationField.get_processed_value looks up with.
            cache.prefetch_equal(tr, bo_type, attr_name, values, trl_type, equals_condition)

    def _get_match_key_value(self, tr, row_bo, match_key_field, source_key, target_key):
        """Reads the match key value from the record, applying the match key's processor_func."""
        key_value = row_bo.getBOField(source_key).getValue()

        # Apply field processing if the match_key field has a processor_func
        if match_key_field and match_key_field.processor_func:
            # No target yet: the function gets a LookupContext with target None.
            context = LookupContext(tr, row_bo, source_key, target_key, lookup_cache=self.lookup_cache)
            # Use the field's get_processed_value method instead of calling processor_func directly
            key_value = match_key_field.get_processed_value(context)
        return key_value

    def resolve_target(self, tr, source_record, processor_class):
        # type: (ApiTransaction, ApiBObject, type) -> tuple
        """
        Pipeline step: find-or-create. Returns ``(target_bo, created)``; looks
        the target up via :meth:`get_target_bo` (cached/prefetched in chunk
        mode) and creates a new one if nothing is found.

        In chunk mode a new target is registered in the lookup cache under the
        condition it was looked up with, so a later record of the chunk with
        the same match key finds it there.
        """
        self._last_target_lookup = None
        target_bo = self.get_target_bo(tr, source_record, processor_class)
        if target_bo:
            return target_bo, False
        # KNOWN ERROR: if the target type is only defined on the factory
        # (target_bo_name) and not in the processor's Meta, generate_key() is
        # None and createBO() gets None. Not fixed on purpose: target
        # information on the factory is to be deprecated (TODO.md).
        generate_key = self.generate_key if self.generate_key is not None else processor_class.generate_key()
        target_type = processor_class.meta.target_type or self.target_type
        target_bo = target_type.createBO(tr, generate_key)
        lookup = self._last_target_lookup
        if lookup is not None and self.lookup_cache is not None:
            lookup_type, condition, trl_type = lookup
            self.lookup_cache.add_created(lookup_type, condition, trl_type, target_bo)
        return target_bo, True

    def process_row(self, tr, record):
        # type: (ApiTransaction, ApiBObject) -> RowResult
        """
        Pipeline for one staging record: prepare and filter the record, select
        the processor, find or create the target BO and run the processor on it.

        Returns ``RowResult.processed(target_bo, created)`` or
        ``RowResult.skipped(reason)``; raises if the record fails. Also used by
        :meth:`process_chained`. See :class:`AbstractFactory` for what
        overriding this or one of its steps means.
        """
        source_record = self.resolve_source(tr, record)
        if source_record is None:
            return RowResult.skipped("prepare_source_record returned no record")

        if not self.should_process(tr, source_record):
            return RowResult.skipped("should_process returned False")

        processor_class = self.select_processor(tr, source_record)
        if not processor_class:
            log_("No processor class matched for record '%s'." % source_record.getMoniker(), LOG_WARN, source_record)
            return RowResult.skipped("no processor class matched")

        target_bo, created = self.resolve_target(tr, source_record, processor_class)
        if created:
            log_("Created new target object '%s' for record." % target_bo.getMoniker(), LOG_DEBUG, record)
            self.on_target_created(tr, target_bo, source_record)
        elif self._skip_update(target_bo):
            return RowResult.skipped("update of '%s' not allowed (ifUpdate)" % target_bo.getMoniker())
        else:
            self.on_target_found(tr, target_bo, source_record)

        self.run_processor(tr, processor_class, source_record, target_bo, created)
        return RowResult.processed(target_bo, created)

    def resolve_source(self, tr, record):
        # type: (ApiTransaction, ApiBObject) -> ApiBObject
        """
        Pipeline step: :meth:`get_source_bo` followed by the
        :meth:`prepare_source_record` hook. Returns ``None`` if the record
        should be skipped.
        """
        source_record = self.prepare_source_record(tr, self.get_source_bo(tr, record))
        return None if source_record is undefined else source_record

    def run_processor(self, tr, processor_class, source_record, target_bo, created):
        # type: (ApiTransaction, type, ApiBObject, ApiBObject, bool) -> AbstractProcessor
        """
        Pipeline step: builds the processor (:meth:`build_processor` hook), runs
        its lifecycle (``pre_process``, ``process``, ``post_process``) and
        records the active keys for reconciliation. Returns the processor.

        On a :class:`ValidationError` a newly created target BO is removed again
        (its keys are not recorded); for an existing target the keys are
        recorded so the reconciler does not deactivate it. The error is
        re-raised; the error boundary counts and logs it.
        """
        processor = self.build_processor(tr, processor_class, source_record, target_bo, is_create=created)
        if self.lookup_cache is not None:
            processor.lookup_cache = self.lookup_cache
        try:
            processor.pre_process()
            processor.process()
            processor.post_process()
        except ValidationError:
            if created:
                target_bo.remove()
                if self.lookup_cache is not None:
                    self.lookup_cache.discard(target_bo)
            else:
                self.active_target_keys.update(processor.get_active_keys())
            raise
        except:
            self.active_target_keys.update(processor.get_active_keys())
            raise
        self.active_target_keys.update(processor.get_active_keys())
        return processor

    def process_chained(self, context):
        # type: (ProcessingContext) -> ApiBObject
        """
        Resolve (find-or-create) and map a single related target BO for a chained
        relationship, driven by the parent's source record.

        Unlike :meth:`process_all`, this does not iterate a repository. It runs
        :meth:`process_row` with the source BO provided by ``context`` (the parent
        processor's source record) as the staging record and returns the
        resolved target BO. Exceptions propagate to the parent processor.

        Any objects touched while mapping the related BO are registered on the parent
        ``context`` so that reconciliation correctly treats them as active.

        Returns:
            The resolved related target BO, or ``undefined`` if the record was
            skipped.
        """
        assert self.is_chained, "process_chained() may only be called on a factory built via as_chained()."

        tr = context.get_transaction()
        # The chained factory borrows the parent's lookup cache (chunk mode), so
        # its lookups are cached and cleared together with the parent's.
        previous_cache = self.lookup_cache
        self.lookup_cache = context.lookup_cache
        try:
            result = self.process_row(tr, context.get_source())
        finally:
            self.lookup_cache = previous_cache
        if not result.is_processed:
            log_("Chained record skipped: %s" % result.reason, LOG_DEBUG, context.get_source())
            return undefined

        # Propagate touched objects up to the parent context so the related BO (and
        # anything it touched) is counted as active during reconciliation. The keys
        # were already collected onto self.active_target_keys by run_processor().
        context.add_touched_object(result.target)

        return result.target

    def _skip_update(self, target_bo):
        if target_bo.getBOFields().contains("ifUpdate"):
            return False if target_bo.getBOField("ifUpdate").getValue() else True
        else:
            return False

class StagingRepository(AbstractRepository):
    """
    A repository that reads staging data from a remote system's BOType.
    """
    def __init__(self, staging_bo_name, condition=""):
        self.staging_bo_name = staging_bo_name
        self.condition = condition

    def get_unprocessed_records(self, tr):
        """
        Yields each BO from the staging BOType that matches the condition.
        """
        log_("Fetching staging data from '%s' with condition: '%s'" %(self.staging_bo_name, self.condition), level = LOG_INFO)
        bo_type = _vm().getBOType(self.staging_bo_name)
        return bo_type.createIterator(tr, self.condition)

# ==============================================================================
# 6. RECONCILIATION
# ==============================================================================

class ReconciliationBaseline(AbstractReconciliationBaseline):
    def __init__(self, target_bo_name, active_condition="status == 'ACTIVE'"):
        self.target_bo_name = target_bo_name
        self.active_condition = active_condition

    def get_all_active_records(self, tr):
        return _vm().getBOType(self.target_bo_name).createIterator(tr, self.active_condition)

class Reconciler(AbstractReconciler):
    """
    Deactivates the target records of the baseline that were not touched by
    the import (mark and sweep).

    How an object is deactivated (``validto``, a status, ...) depends on the
    project, so a subclass must override :meth:`deactivate_record`. Without
    the override the constructor raises ``NotImplementedError``, before the
    import runs.
    """
    def __init__(self, reconciliation_baseline):
        if type(self).deactivate_record.__func__ is Reconciler.deactivate_record.__func__:
            raise NotImplementedError(
                "%s must override deactivate_record(tr, bo): how objects are deactivated "
                "is project specific." % type(self).__name__)
        super(Reconciler, self).__init__(reconciliation_baseline)

    def run(self, tr, active_keys):
        with bound_vm():
            log_("--- Starting Reconciliation Process ---", LOG_INFO)
            all_active_targets = self.reconciliation_baseline.get_all_active_records(tr)

            baseline_keys = [bo.getMoniker() for bo in all_active_targets]
            log_("Found %d active target records to check for reconciliation." % len(baseline_keys), LOG_DEBUG)

            for baseline_key in baseline_keys:
                if baseline_key not in active_keys:
                    try:
                        self.deactivate_record(tr, _vm().findBObjectMoniker(baseline_key, tr))
                        self.deactivated_count += 1
                        log_("Deactivated obsolete record: %s" % baseline_key, LOG_INFO)
                    except Exception as e:
                        log_("Failed to deactivate record %s: %s" % (baseline_key, e), LOG_ERROR)
                        raise
            log_("--- Reconciliation Finished ---", LOG_INFO)

    def deactivate_record(self, tr, bo):
        """Deactivates ``bo``. Must be overridden, see the class docstring."""
        raise NotImplementedError("%s must override deactivate_record(tr, bo)." % type(self).__name__)

# ==============================================================================
# 7. MAIN IMPORT ORCHESTRATOR
# ==============================================================================

class ImportOrchestrator(object):
    def __init__(self, factories, reconcilers=None, tr=None):
        self.factories = factories
        self.reconcilers = reconcilers or []
        for f in self.factories:
            assert isinstance(f, AbstractFactory)
        for r in self.reconcilers:
            assert isinstance(r, AbstractReconciler)
        # The real transaction, not the ``transaction`` proxy of USM libraries
        # (which walks the Python stack on every access).
        self.transaction = tr if tr is not None else _resolve_transaction()

    def run(self, commit_batch_size=None, chunk_size=None):
        """
        Runs the import process using the provided factories and reconciles
        the target records if any reconcilers are defined.

        With ``chunk_size`` the factories process their records chunk-wise
        (prefetch, per-record logic, one commit per chunk).
        """
        with bound_vm():
            log_("--- Starting Import Orchestrator ---", LOG_INFO)
            active_target_keys = set()
            tr = self.transaction

            try:
                for factory in self.factories:
                    if chunk_size:
                        factory.process_all(tr, commit_batch_size, chunk_size=chunk_size)
                    else:
                        factory.process_all(tr, commit_batch_size)
                    active_target_keys.update(factory.active_target_keys)
                tr.doCommitResume()
            except:
                log_("A critical error occurred during the main import phase.", LOG_ERROR)
                log_(traceback.format_exc(), LOG_EXCEPTION)
                raise

            try:
                for reconciler in self.reconcilers:
                    reconciler.run(tr, active_target_keys)
                tr.doCommitResume()
            except:
                log_("A critical error occurred during the reconciliation phase.", LOG_ERROR)
                log_(traceback.format_exc(), LOG_EXCEPTION)
                raise
            log_("--- Import Orchestrator Finished ---", LOG_INFO)

# -*- coding: utf-8 -*-
"""Tests for RelationField lookups by ``target_lookup_field``: the computed
lookup value (``lookup_value_func``) and the prefetch of relation lookups per
chunk (``MappingProcessorFactory.prefetch``, stage 2), switched per field with
``prefetch``."""
import collections
import unittest
from mock import patch

from tests.lib import test_support, fake_bo

VM = test_support.bootstrap()
# Before the processor classes below bind their types.
VM.configure_type("RlTarget", object_link_fields=["kind"], collection_fields=["details"])

from stage_importer_framework import (  # noqa: E402
    AbstractRepository,
    MappingProcessor,
    MappingProcessorFactory,
    PlainField,
    RelationField,
    StaticRelationField,
    undefined,
)

#: (runs ahead of the mapping?, target, raw value) of every detail_hash call.
HASH_CALLS = []
#: Raw values on_not_found_create was called with.
CREATED_WITH = []


def detail_hash(context, value):
    """Like the PASS import: the hash depends on the text and on the target."""
    HASH_CALLS.append((context.processor is None, context.target, value))
    if value is None:
        return undefined
    return u"%s|%s" % (value, context.target.getBOField("code").getValue())


def create_detail(context, value):
    CREATED_WITH.append(value)
    detail = VM.getBOType("RlDetail").createBO(context.transaction)
    detail.getBOField("text").setValue(value)
    detail.getBOField("hash").setValue(u"%s|%s" % (value, context.target.getBOField("code").getValue()))
    return detail


def normalized_kind(context, value):
    """undefined for a missing value, None (clear the link) for '-', else upper case."""
    if value is None:
        return undefined
    if value == "-":
        return None
    return value.upper()


def decoy_ahead_of_mapping(context, value):
    """Returns another value during the prefetch than while mapping."""
    return u"decoy" if context.processor is None else value


class KindProcessor(MappingProcessor):
    __processing_order__ = ("code", "kind")
    code = PlainField(source_field="CODE", match_key=True)
    kind = RelationField("KIND", target_bo_name="RlKind", target_lookup_field="name")

    class Meta:
        target_bo_name = "RlTarget"


class AllKindsProcessor(MappingProcessor):
    __processing_order__ = ("code", "kind")
    code = PlainField(source_field="CODE", match_key=True)
    kind = RelationField("KIND", target_bo_name="RlKind", target_lookup_field="name")

    class Meta:
        target_bo_name = "RlTarget"
        include_inactive = True


class NormalizedKindProcessor(MappingProcessor):
    __processing_order__ = ("code", "kind")
    code = PlainField(source_field="CODE", match_key=True)
    kind = RelationField("KIND", target_bo_name="RlKind", target_lookup_field="name",
                         lookup_value_func=normalized_kind)

    class Meta:
        target_bo_name = "RlTarget"


class UnprefetchedKindProcessor(MappingProcessor):
    __processing_order__ = ("code", "kind")
    code = PlainField(source_field="CODE", match_key=True)
    kind = RelationField("KIND", target_bo_name="RlKind", target_lookup_field="name", prefetch=False)

    class Meta:
        target_bo_name = "RlTarget"


class DecoyKindProcessor(MappingProcessor):
    __processing_order__ = ("code", "kind")
    code = PlainField(source_field="CODE", match_key=True)
    kind = RelationField("KIND", target_bo_name="RlKind", target_lookup_field="name",
                         lookup_value_func=decoy_ahead_of_mapping, prefetch=True)

    class Meta:
        target_bo_name = "RlTarget"


class DetailProcessor(MappingProcessor):
    __processing_order__ = ("code", "details")
    code = PlainField(source_field="CODE", match_key=True)
    details = RelationField("TEXT", target_bo_name="RlDetail", target_lookup_field="hash",
                            lookup_value_func=detail_hash, on_not_found_create=create_detail)

    class Meta:
        target_bo_name = "RlTarget"


class PrefetchedDetailProcessor(MappingProcessor):
    __processing_order__ = ("code", "details")
    code = PlainField(source_field="CODE", match_key=True)
    details = RelationField("TEXT", target_bo_name="RlDetail", target_lookup_field="hash",
                            lookup_value_func=detail_hash, on_not_found_create=create_detail,
                            prefetch=True)

    class Meta:
        target_bo_name = "RlTarget"


class MemoryRepository(AbstractRepository):
    def __init__(self, records):
        self.records = list(records)

    def get_unprocessed_records(self, tr):
        return fake_bo.FakeIterator(self.records)


class RelationLookupTestCase(unittest.TestCase):

    def setUp(self):
        self.tr = test_support.reset_environment(VM)
        del HASH_CALLS[:]
        del CREATED_WITH[:]

    def tearDown(self):
        VM.reset()

    # --- data -----------------------------------------------------------------
    def _create(self, type_name, **values):
        bo = VM.getBOType(type_name).createBO(self.tr)
        for name, value in values.items():
            bo.getBOField(name).setValue(value)
        return bo

    def _kind(self, name):
        return self._create("RlKind", name=name)

    def _target(self, code, kind=None):
        target = self._create("RlTarget", code=code)
        if kind is not None:
            target.getBOField("kind").setObject(kind)
        return target

    def _rows(self, *specs):
        """Staging rows from ``(CODE, KIND or TEXT)`` tuples."""
        return [self._create("RlStaging", CODE=code, KIND=value, TEXT=value) for code, value in specs]

    def _warnings(self, text):
        return [m for _d, m, _l in VM.log_messages if text in m]

    def _live(self, type_name):
        return [bo for bo in VM.get_store(type_name) if not bo._removed]

    def _by_code(self):
        return dict((bo.getBOField("code").getValue(), bo) for bo in self._live("RlTarget"))

    def _kind_of(self, code):
        return self._by_code()[code].getBOField("kind").getObject()

    def _details_of(self, code):
        return self._by_code()[code].getBOField("details").getCollection().items()

    # --- run ------------------------------------------------------------------
    def _run(self, processor, rows, factory_attrs=None, **kwargs):
        """Runs a factory (with ``factory_attrs`` set on it) and returns it.
        Records ``self.finds`` and ``self.prefetches`` (``in()`` queries) per
        BO type name and the ``in()`` iterators in ``self.in_queries``."""
        factory = MappingProcessorFactory(MemoryRepository(rows), default_processor_class=processor)
        for name, value in (factory_attrs or {}).items():
            setattr(factory, name, value)
        finds, iterators = [], []
        orig_find = fake_bo.FakeBOType.find
        orig_iter = fake_bo.FakeBOType.createIterator

        def find(bo_type, tr, condition, trl_type=None):
            finds.append(bo_type.getName())
            return orig_find(bo_type, tr, condition, trl_type)

        def create_iterator(bo_type, tr, condition=""):
            iterator = orig_iter(bo_type, tr, condition)
            iterators.append((bo_type.getName(), iterator))
            return iterator

        with patch.object(fake_bo.FakeBOType, "find", find), \
                patch.object(fake_bo.FakeBOType, "createIterator", create_iterator):
            factory.process_all(self.tr, **kwargs)
        self.finds = collections.Counter(finds)
        self.in_queries = [(name, it) for name, it in iterators if it.condition.startswith("in(")]
        self.prefetches = collections.Counter(name for name, _it in self.in_queries)
        return factory


# ==============================================================================
# lookup_value_func
# ==============================================================================

class TestLookupValueFunc(RelationLookupTestCase):

    def test_computed_value_is_compared_with_target_lookup_field(self):
        self._target("T1")
        detail = self._create("RlDetail", hash=u"x|T1", text=u"x")
        self._run(DetailProcessor, self._rows(("T1", u"x")), chunk_size=10)
        self.assertEqual(self._details_of("T1"), [detail])
        self.assertEqual(self._live("RlDetail"), [detail])
        self.assertEqual(CREATED_WITH, [])

    def test_computed_value_without_chunks(self):
        k1 = self._kind(u"K1")
        self._target("T1")
        self._run(NormalizedKindProcessor, self._rows(("T1", u"k1")), commit_batch_size=10)
        self.assertIs(self._kind_of("T1"), k1)

    def test_undefined_leaves_the_link_untouched(self):
        k1 = self._kind(u"K1")
        self._target("T1", kind=k1)
        self._run(NormalizedKindProcessor, self._rows(("T1", None)), chunk_size=10)
        self.assertIs(self._kind_of("T1"), k1)

    def test_empty_result_clears_the_object_link(self):
        self._target("T1", kind=self._kind(u"K1"))
        self._run(NormalizedKindProcessor, self._rows(("T1", u"-")), chunk_size=10)
        self.assertIsNone(self._kind_of("T1"))

    def test_empty_source_value_without_func_clears_the_object_link(self):
        # The plain target_lookup_field keeps its behaviour.
        self._target("T1", kind=self._kind(u"K1"))
        self._run(KindProcessor, self._rows(("T1", None)), chunk_size=10)
        self.assertIsNone(self._kind_of("T1"))

    def test_on_not_found_create_gets_the_raw_value_and_is_called_once_per_chunk(self):
        self._target("T1")
        self._run(DetailProcessor, self._rows(("T1", u"new"), ("T1", u"new")), chunk_size=10)
        details = self._live("RlDetail")
        self.assertEqual(CREATED_WITH, [u"new"])
        self.assertEqual([d.getBOField("hash").getValue() for d in details], [u"new|T1"])
        self.assertEqual(self._details_of("T1"), details)

    def test_invalid_configurations_are_rejected(self):
        with self.assertRaises(AssertionError):
            RelationField("KIND", "RlKind", lookup_value_func=normalized_kind)
        with self.assertRaises(AssertionError):
            RelationField("KIND", "RlKind", target_lookup_func=lambda c, v: v, lookup_value_func=normalized_kind)
        with self.assertRaises(AssertionError):
            RelationField("KIND", "RlKind", target_lookup_field="name", lookup_value_func=normalized_kind,
                          processor_func=lambda c, v: None)

    def test_quotes_in_the_lookup_value_are_escaped(self):
        kind = self._kind(u"O'Neil")
        self._target("T1")
        self._run(KindProcessor, self._rows(("T1", u"O'Neil")), commit_batch_size=10)
        self.assertIs(self._kind_of("T1"), kind)


# ==============================================================================
# Prefetch of relation lookups
# ==============================================================================

class TestRelationPrefetch(RelationLookupTestCase):

    def test_plain_relation_lookups_are_loaded_once_per_chunk(self):
        k1, k2 = self._kind(u"K1"), self._kind(u"K2")
        self._target("T1")
        rows = self._rows(("T1", u"K1"), ("N2", u"K2"), ("N3", u"K1"), ("N4", u"K9"))
        factory = self._run(KindProcessor, rows, chunk_size=10)
        self.assertEqual(factory.processed_count, 4)
        self.assertEqual(self.finds, {})
        self.assertEqual(self.prefetches, {"RlTarget": 1, "RlKind": 1})
        self.assertIs(self._kind_of("T1"), k1)
        self.assertIs(self._kind_of("N2"), k2)
        self.assertIs(self._kind_of("N3"), k1)
        self.assertIsNone(self._kind_of("N4"))

    def test_every_chunk_prefetches_its_relation_lookups(self):
        self._kind(u"K1")
        self._run(KindProcessor, self._rows(("N1", u"K1"), ("N2", u"K1"), ("N3", u"K1")), chunk_size=2)
        self.assertEqual(self.finds, {})
        self.assertEqual(self.prefetches["RlKind"], 2)

    def test_prefetch_uses_the_trl_of_the_processor(self):
        k1 = self._kind(u"K1")
        self._run(AllKindsProcessor, self._rows(("N1", u"K1")), chunk_size=10)
        # No find: the prefetched entry has the TRL the lookup asks with.
        self.assertEqual(self.finds, {})
        self.assertEqual([it.trl_type for name, it in self.in_queries if name == "RlKind"], [VM.TRL_ALL])
        self.assertIs(self._kind_of("N1"), k1)

    def test_lookup_value_func_is_not_prefetched_by_default(self):
        self._target("T1")
        self._target("T2")
        d1 = self._create("RlDetail", hash=u"x|T1")
        self._create("RlDetail", hash=u"y|T2")
        self._run(DetailProcessor, self._rows(("T1", u"x"), ("T2", u"y")), chunk_size=10)
        self.assertEqual(self.finds["RlDetail"], 2)
        self.assertEqual(self.prefetches["RlDetail"], 0)
        self.assertEqual([ahead for ahead, _target, _value in HASH_CALLS], [False, False])
        self.assertEqual(self._details_of("T1"), [d1])

    def test_lookup_value_func_is_prefetched_with_field_opt_in_and_sees_the_target(self):
        t1, t2 = self._target("T1"), self._target("T2")
        d1 = self._create("RlDetail", hash=u"x|T1")
        d2 = self._create("RlDetail", hash=u"y|T2")
        self._run(PrefetchedDetailProcessor, self._rows(("T1", u"x"), ("T2", u"y")), chunk_size=10)
        self.assertEqual(self.finds["RlDetail"], 0)
        self.assertEqual(self.prefetches["RlDetail"], 1)
        ahead = [(target, value) for is_ahead, target, value in HASH_CALLS if is_ahead]
        self.assertEqual(ahead, [(t1, u"x"), (t2, u"y")])
        self.assertEqual(self._details_of("T1"), [d1])
        self.assertEqual(self._details_of("T2"), [d2])
        self.assertEqual(self._warnings("deprecated"), [])

    def test_deprecated_factory_switch_still_prefetches_and_warns_once(self):
        self._target("T1")
        self._target("T2")
        d1 = self._create("RlDetail", hash=u"x|T1")
        self._create("RlDetail", hash=u"y|T2")
        self._run(DetailProcessor, self._rows(("T1", u"x"), ("T2", u"y")),
                  factory_attrs={"prefetch_processed_lookups": True}, chunk_size=1)
        self.assertEqual(self.finds["RlDetail"], 0)
        self.assertEqual(self.prefetches["RlDetail"], 2)
        self.assertEqual(self._details_of("T1"), [d1])
        warnings = self._warnings("deprecated")
        self.assertEqual(len(warnings), 1)
        self.assertIn("prefetch_processed_lookups", warnings[0])

    def test_field_opt_out_wins_over_the_factory_switch(self):
        k1 = self._kind(u"K1")
        self._run(UnprefetchedKindProcessor, self._rows(("N1", u"K1"), ("N2", u"K1")),
                  factory_attrs={"prefetch_processed_lookups": True}, chunk_size=10)
        self.assertEqual(self.prefetches["RlKind"], 0)
        self.assertEqual(self.finds["RlKind"], 1)
        self.assertIs(self._kind_of("N2"), k1)

    def test_failing_lookup_value_func_leaves_only_that_lookup_to_find(self):
        # N1 is new: detail_hash has no target during the prefetch and raises.
        self._target("T2")
        d2 = self._create("RlDetail", hash=u"y|T2")
        factory = self._run(PrefetchedDetailProcessor, self._rows(("N1", u"z"), ("T2", u"y")), chunk_size=10)
        self.assertEqual((factory.processed_count, factory.failed_count), (2, 0))
        self.assertEqual(self.finds["RlDetail"], 1)
        self.assertEqual(self._details_of("T2"), [d2])
        self.assertEqual([d.getBOField("hash").getValue() for d in self._details_of("N1")], [u"z|None"])
        self.assertFalse([m for _d, m, _l in VM.log_messages if "Prefetch failed" in m])

    def test_value_differing_from_the_prefetch_is_not_used(self):
        self._kind(u"decoy")
        k1 = self._kind(u"K1")
        self._target("T1")
        self._run(DecoyKindProcessor, self._rows(("T1", u"K1")), chunk_size=10)
        self.assertIs(self._kind_of("T1"), k1)
        self.assertEqual(self.finds["RlKind"], 1)

    def test_which_fields_can_be_prefetched(self):
        plain = RelationField("KIND", "RlKind", target_lookup_field="name")
        computed = RelationField("KIND", "RlKind", target_lookup_field="name", lookup_value_func=normalized_kind)
        by_condition = RelationField("KIND", "RlKind", target_lookup_func=lambda c, v: "name == 'x'")
        by_function = RelationField("KIND", "RlKind", target_lookup_field="name", processor_func=lambda c, v: None)
        static = StaticRelationField("RlKind", "name", u"K1")
        computed_on = RelationField("KIND", "RlKind", target_lookup_field="name",
                                    lookup_value_func=normalized_kind, prefetch=True)
        computed_off = RelationField("KIND", "RlKind", target_lookup_field="name",
                                     lookup_value_func=normalized_kind, prefetch=False)
        plain_off = RelationField("KIND", "RlKind", target_lookup_field="name", prefetch=False)
        self.assertTrue(plain.can_prefetch())
        self.assertFalse(computed.can_prefetch())
        self.assertTrue(computed.can_prefetch(factory_opt_in=True))
        self.assertTrue(computed_on.can_prefetch())
        self.assertFalse(computed_off.can_prefetch(factory_opt_in=True))
        self.assertFalse(plain_off.can_prefetch(factory_opt_in=True))
        self.assertFalse(by_condition.can_prefetch(True))
        self.assertFalse(by_function.can_prefetch(True))
        self.assertFalse(static.can_prefetch(True))
        # prefetch=False is allowed everywhere: it only confirms the default.
        RelationField("KIND", "RlKind", target_lookup_func=lambda c, v: "name == 'x'", prefetch=False)

    def test_prefetch_true_is_rejected_where_nothing_can_be_prefetched(self):
        with self.assertRaises(AssertionError):
            RelationField("KIND", "RlKind", target_lookup_func=lambda c, v: "name == 'x'", prefetch=True)
        with self.assertRaises(AssertionError):
            RelationField("KIND", "RlKind", target_lookup_field="name", processor_func=lambda c, v: None,
                          prefetch=True)
        with self.assertRaises(AssertionError):
            RelationField("KIND", "RlKind", processor_func=lambda c, v: None, prefetch=True)
        with self.assertRaises(AssertionError):
            PlainField(source_field="NAME", prefetch=True)
        with self.assertRaises(AssertionError):
            PlainField(source_field="NAME", prefetch=False)


if __name__ == "__main__":
    unittest.main()

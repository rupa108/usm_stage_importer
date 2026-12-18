# -*- coding: utf-8 -*-
"""Tests for chunk-oriented processing: query literals, chunked(), LookupCache,
get_bo() with a cache and MappingProcessorFactory.process_all(chunk_size=...)."""
import unittest
from mock import Mock, patch

from tests.lib import test_support, fake_bo

VM = test_support.bootstrap()
# Before the processor classes below bind their target type.
VM.configure_type("ChunkTarget", object_link_fields=["ref"])

import stage_importer_framework as sif  # noqa: E402
from stage_importer_framework import (  # noqa: E402
    AbstractRepository,
    FromSource,
    LookupCache,
    MappingProcessor,
    MappingProcessorFactory,
    MultipleRecordsFoundError,
    PlainField,
    RelationField,
    StaticField,
    ValidationError,
    chunked,
    equals_condition,
    get_bo,
    query_literal,
    string_literal,
)


class MemoryRepository(AbstractRepository):
    """Repository over a fixed list of records; keeps the iterator for inspection."""

    def __init__(self, records):
        self.records = list(records)
        self.iterator = None

    def get_unprocessed_records(self, tr):
        self.iterator = fake_bo.FakeIterator(self.records)
        return self.iterator


class ChunkProcessor(MappingProcessor):
    __processing_order__ = ("code", "name", "status")

    code = PlainField(source_field="CODE", match_key=True)
    name = PlainField(source_field="NAME")
    status = StaticField(value="ACTIVE")

    class Meta:
        target_bo_name = "ChunkTarget"


class CaseInsensitiveType(object):
    """BO type stub whose ``in()`` queries compare case-insensitively, like
    some database collations do. Records the queries it receives."""

    def __init__(self, rows, attr="code", fold=None):
        self.rows = rows
        self.attr = attr
        self.queries = []
        #: How the "database" compares; lower-casing unless given.
        self.fold = fold or (lambda v: v.lower())

    def getName(self):
        return "CaseInsensitive"

    def createIterator(self, tr, condition):
        self.queries.append(condition)
        field, values = fake_bo._parse_condition(condition)
        wanted = set(self.fold(v) for v in values if v is not None)
        return fake_bo.FakeIterator(
            [bo for bo in self.rows if self.fold(bo.getBOField(field).getValue()) in wanted])


def make_bo(type_name, **values):
    bo = fake_bo.FakeBo(type_name)
    for name, value in values.items():
        bo.getBOField(name).setValue(value)
    return bo


# ==============================================================================
# Query literals
# ==============================================================================

class TestQueryLiterals(unittest.TestCase):

    def test_query_literal_uses_function_provider(self):
        provider = Mock()
        provider.getAsQueryLiteral.return_value = "'x'"
        self.assertEqual(query_literal("x", provider), "'x'")
        provider.getAsQueryLiteral.assert_called_once_with("x")

    def test_query_literal_typed_values(self):
        self.assertEqual(query_literal(None), "null")
        self.assertEqual(query_literal(42), "42")
        self.assertEqual(query_literal(True), "true")

    def test_string_literal_escapes(self):
        self.assertEqual(string_literal(u"O'Brien"), u"'O\\'Brien'")
        self.assertEqual(string_literal(u"a\\b"), u"'a\\\\b'")

    def test_string_literal_quotes_non_strings_as_text(self):
        # Keeps the former "attr == '%s'" semantics.
        self.assertEqual(string_literal(42), u"'42'")
        self.assertEqual(string_literal(None), u"'None'")
        self.assertEqual(string_literal(True), u"'True'")

    def test_equals_condition(self):
        self.assertEqual(equals_condition("code", u"O'Brien"), u"code == 'O\\'Brien'")


# ==============================================================================
# chunked()
# ==============================================================================

class TestChunked(unittest.TestCase):

    def test_splits_into_chunks_and_sets_read_increment(self):
        iterator = fake_bo.FakeIterator(range(5))
        chunks = list(chunked(iterator, 2))
        self.assertEqual(chunks, [[0, 1], [2, 3], [4]])
        self.assertEqual(iterator.read_increment, 2)

    def test_plain_iterables_are_supported(self):
        self.assertEqual(list(chunked([1, 2, 3], 3)), [[1, 2, 3]])

    def test_empty_iterator_yields_nothing(self):
        self.assertEqual(list(chunked(fake_bo.FakeIterator([]), 10)), [])


# ==============================================================================
# LookupCache
# ==============================================================================

class TestLookupCache(unittest.TestCase):

    def setUp(self):
        self.cache = LookupCache()
        self.trl = VM.TRL_CURRENT

    def _prefetch(self, bo_type, values):
        self.cache.prefetch_equal(None, bo_type, "code", values, self.trl, equals_condition)

    def _get(self, bo_type, value):
        return self.cache.get(bo_type, equals_condition("code", value), self.trl)

    def test_exact_hits_and_missing_values_are_cached(self):
        a, b = make_bo("T", code=u"A"), make_bo("T", code=u"B")
        bo_type = CaseInsensitiveType([a, b])
        self._prefetch(bo_type, [u"A", u"B", u"Z"])
        self.assertEqual(self._get(bo_type, u"A"), (a, False))
        self.assertEqual(self._get(bo_type, u"B"), (b, False))
        self.assertEqual(self._get(bo_type, u"Z"), (None, False))
        self.assertEqual(len(bo_type.queries), 1)
        self.assertEqual(self.cache.prefetch_queries, 1)
        self.assertEqual(self.cache.prefetched, 3)

    def test_duplicates_are_cached_as_ambiguous(self):
        bo_type = CaseInsensitiveType([make_bo("T", code=u"C"), make_bo("T", code=u"C")])
        self._prefetch(bo_type, [u"C"])
        self.assertEqual(self._get(bo_type, u"C"), (None, True))

    def test_case_variant_is_left_to_find(self):
        # 'a' requested, only 'A' exists: a case-insensitive find('a') would
        # return 'A', so 'a' must neither be a hit nor "not found".
        a = make_bo("T", code=u"A")
        bo_type = CaseInsensitiveType([a])
        self._prefetch(bo_type, [u"A", u"a"])
        self.assertEqual(self._get(bo_type, u"A"), (a, False))
        self.assertIsNone(self._get(bo_type, u"a"))

    def test_folded_duplicates_are_left_to_find(self):
        # 'B' and 'b' both exist; find('B') could be ambiguous in the database.
        bo_type = CaseInsensitiveType([make_bo("T", code=u"B"), make_bo("T", code=u"b")])
        self._prefetch(bo_type, [u"B"])
        self.assertIsNone(self._get(bo_type, u"B"))

    def test_case_variant_does_not_prevent_other_not_found_entries(self):
        # Only 'x' exists. It is a case variant of the requested 'X', so only
        # 'X' is left to find(); 'Z' is still known to be missing and 'A' is
        # still a hit.
        a = make_bo("T", code=u"A")
        bo_type = CaseInsensitiveType([a, make_bo("T", code=u"x")])
        self._prefetch(bo_type, [u"A", u"X", u"Z"])
        self.assertEqual(self._get(bo_type, u"A"), (a, False))
        self.assertIsNone(self._get(bo_type, u"X"))
        self.assertEqual(self._get(bo_type, u"Z"), (None, False))

    def test_unexplained_rows_prevent_not_found_entries(self):
        # An accent-insensitive "database" returns u'caf\xe9' for 'cafe': the
        # row is not even a case/blank variant of a requested value, so the
        # database compares more loosely than assumed and "not found" cannot
        # be concluded for any value of the batch.
        def fold(v):
            return v.lower().replace(u"\xe9", u"e")
        bo_type = CaseInsensitiveType([make_bo("T", code=u"caf\xe9")], fold=fold)
        self._prefetch(bo_type, [u"cafe", u"Z"])
        self.assertIsNone(self._get(bo_type, u"cafe"))
        self.assertIsNone(self._get(bo_type, u"Z"))

    def test_values_with_quotes_are_prefetched(self):
        bo = make_bo("T", code=u"O'Brien")
        bo_type = CaseInsensitiveType([bo])
        self._prefetch(bo_type, [u"O'Brien"])
        self.assertEqual(self._get(bo_type, u"O'Brien"), (bo, False))
        self.assertIn(u"'O\\'Brien'", bo_type.queries[0])

    def test_values_are_split_into_batches(self):
        bo_type = CaseInsensitiveType([])
        with patch.object(LookupCache, "IN_BATCH_SIZE", 2):
            self._prefetch(bo_type, [u"A", u"B", u"C"])
        self.assertEqual(len(bo_type.queries), 2)

    def test_empty_duplicate_and_cached_values_cause_no_query(self):
        bo_type = CaseInsensitiveType([])
        self.cache.put(bo_type, equals_condition("code", u"A"), self.trl, None)
        self._prefetch(bo_type, [None, u"", sif.undefined, u"A", u"A"])
        self.assertEqual(bo_type.queries, [])

    def test_clear_removes_entries(self):
        bo_type = CaseInsensitiveType([])
        self.cache.put(bo_type, "c", self.trl, None)
        self.cache.clear()
        self.assertFalse(self.cache.contains(bo_type, "c", self.trl))


# ==============================================================================
# get_bo(): lookup order cache -> find -> new objects
# ==============================================================================

class TestGetBo(unittest.TestCase):

    def setUp(self):
        self.bo_type = Mock()
        self.bo_type.getName.return_value = "T"
        self.bo_type.find.return_value = fake_bo.FakeFindResult([])
        self.bo_type.createFilterForNewObjects.return_value = fake_bo.FakeFilter([])
        self.cache = LookupCache()
        self.trl = VM.TRL_CURRENT

    def _get(self, cache=None, strict=False):
        return get_bo(None, self.bo_type, "c", self.trl, strict=strict, cache=cache)

    def test_found_object_skips_new_object_check(self):
        bo = object()
        self.bo_type.find.return_value = fake_bo.FakeFindResult([bo])
        self.assertIs(self._get(), bo)
        self.bo_type.createFilterForNewObjects.assert_not_called()

    def test_new_objects_are_checked_when_find_finds_nothing(self):
        new_bo = object()
        self.bo_type.createFilterForNewObjects.return_value = fake_bo.FakeFilter([new_bo])
        self.assertIs(self._get(), new_bo)
        self.bo_type.find.assert_called_once_with(None, "c", self.trl)

    def test_database_object_wins_over_new_object(self):
        db_bo, new_bo = object(), object()
        self.bo_type.find.return_value = fake_bo.FakeFindResult([db_bo])
        self.bo_type.createFilterForNewObjects.return_value = fake_bo.FakeFilter([new_bo])
        self.assertIs(self._get(), db_bo)

    def test_strict_raises_for_ambiguous_database_result(self):
        self.bo_type.find.return_value = fake_bo.FakeFindResult([object(), object()])
        self.bo_type.createFilterForNewObjects.return_value = fake_bo.FakeFilter([object()])
        with self.assertRaises(MultipleRecordsFoundError):
            self._get(strict=True)

    def test_cache_hit_skips_find_and_new_object_check(self):
        bo = object()
        self.cache.put(self.bo_type, "c", self.trl, bo)
        self.assertIs(self._get(self.cache, strict=True), bo)
        self.bo_type.find.assert_not_called()
        self.bo_type.createFilterForNewObjects.assert_not_called()
        self.assertEqual(self.cache.hits, 1)

    def test_find_result_is_recorded(self):
        bo = object()
        self.bo_type.find.return_value = fake_bo.FakeFindResult([bo])
        self._get(self.cache)
        self._get(self.cache)
        self.assertEqual(self.bo_type.find.call_count, 1)
        self.assertEqual(self.cache.finds, 1)
        self.bo_type.createFilterForNewObjects.assert_not_called()

    def test_not_found_is_recorded_but_new_objects_are_checked_again(self):
        self.assertIsNone(self._get(self.cache))
        self.assertIsNone(self._get(self.cache))
        self.assertEqual(self.bo_type.find.call_count, 1)
        self.assertEqual(self.bo_type.createFilterForNewObjects.call_count, 2)
        self.assertEqual(self.cache.new_object_checks, 2)

    def test_new_object_after_cached_not_found_is_returned_and_cached(self):
        self.cache.put(self.bo_type, "c", self.trl, None)
        new_bo = object()
        self.bo_type.createFilterForNewObjects.return_value = fake_bo.FakeFilter([new_bo])
        self.assertIs(self._get(self.cache), new_bo)
        self.assertIs(self._get(self.cache), new_bo)
        self.bo_type.find.assert_not_called()
        self.assertEqual(self.bo_type.createFilterForNewObjects.call_count, 1)

    def test_new_object_found_after_find_is_cached(self):
        new_bo = object()
        self.bo_type.createFilterForNewObjects.return_value = fake_bo.FakeFilter([new_bo])
        self.assertIs(self._get(self.cache), new_bo)
        self.assertEqual(self.cache.get(self.bo_type, "c", self.trl), (new_bo, False))

    def test_cached_ambiguous_result_raises_when_strict(self):
        self.cache.put(self.bo_type, "c", self.trl, None, is_more=True)
        with self.assertRaises(MultipleRecordsFoundError):
            self._get(self.cache, strict=True)


class TestLookupCacheCreatedObjects(unittest.TestCase):

    def setUp(self):
        self.bo_type = Mock()
        self.bo_type.getName.return_value = "T"
        self.cache = LookupCache()

    def test_add_created_registers_a_hit(self):
        bo = make_bo("T", code=u"N")
        self.cache.put(self.bo_type, "c", VM.TRL_CURRENT, None)
        self.cache.add_created(self.bo_type, "c", VM.TRL_CURRENT, bo)
        self.assertEqual(self.cache.get(self.bo_type, "c", VM.TRL_CURRENT), (bo, False))
        self.assertEqual(self.cache.created, 1)

    def test_discard_forgets_all_entries_of_an_object(self):
        bo, other = make_bo("T", code=u"N"), make_bo("T", code=u"O")
        self.cache.add_created(self.bo_type, "c1", VM.TRL_CURRENT, bo)
        self.cache.put(self.bo_type, "c2", VM.TRL_CURRENT, bo)
        self.cache.put(self.bo_type, "c3", VM.TRL_CURRENT, other)
        self.cache.put(self.bo_type, "c4", VM.TRL_CURRENT, None)
        self.cache.discard(bo)
        self.assertFalse(self.cache.contains(self.bo_type, "c1", VM.TRL_CURRENT))
        self.assertFalse(self.cache.contains(self.bo_type, "c2", VM.TRL_CURRENT))
        self.assertTrue(self.cache.contains(self.bo_type, "c3", VM.TRL_CURRENT))
        self.assertTrue(self.cache.contains(self.bo_type, "c4", VM.TRL_CURRENT))


# ==============================================================================
# MappingProcessorFactory in chunk mode
# ==============================================================================

class TestChunkMode(unittest.TestCase):

    def setUp(self):
        self.vm = VM
        self.tr = test_support.reset_environment(self.vm)
        self.target_type = self.vm.getBOType("ChunkTarget")
        self.existing = {}
        for code in ("T1", "T2"):
            bo = self.target_type.createBO(self.tr)
            bo.getBOField("code").setValue(code)
            bo.getBOField("name").setValue("old")
            self.existing[code] = bo

    def tearDown(self):
        self.vm.reset()

    def _rows(self, *codes):
        staging = self.vm.getBOType("ChunkStaging")
        rows = []
        for code in codes:
            row = staging.createBO(self.tr)
            row.getBOField("CODE").setValue(code)
            row.getBOField("NAME").setValue("name-%s" % code)
            rows.append(row)
        return rows

    def _run(self, factory, **kwargs):
        orig_find = fake_bo.FakeBOType.find
        orig_iter = fake_bo.FakeBOType.createIterator
        with patch.object(fake_bo.FakeBOType, "find", autospec=True, side_effect=orig_find) as find, \
                patch.object(fake_bo.FakeBOType, "createIterator", autospec=True, side_effect=orig_iter) as create_iterator:
            factory.process_all(self.tr, **kwargs)
        prefetch_queries = [c for c in create_iterator.call_args_list if c[0][2].startswith("in(")]
        return find.call_count, len(prefetch_queries)

    def _factory(self, rows, processor=ChunkProcessor):
        self.repo = MemoryRepository(rows)
        return MappingProcessorFactory(self.repo, default_processor_class=processor)

    def _targets(self):
        return dict((bo.getBOField("code").getValue(), bo)
                    for bo in self.vm.get_store("ChunkTarget") if not bo._removed)

    def test_commits_per_chunk_and_answers_lookups_from_prefetch(self):
        factory = self._factory(self._rows("T1", "T2", "N3", "N4", "N5"))
        finds, prefetches = self._run(factory, chunk_size=2)

        self.assertEqual(self.tr.commit_count, 3)
        self.assertEqual(prefetches, 3)
        self.assertEqual(finds, 0)
        self.assertEqual((factory.processed_count, factory.skipped_count, factory.failed_count), (5, 0, 0))
        targets = self._targets()
        self.assertEqual(sorted(targets), ["N3", "N4", "N5", "T1", "T2"])
        self.assertIs(targets["T1"], self.existing["T1"])
        self.assertEqual(targets["T1"].getBOField("name").getValue(), "name-T1")
        self.assertEqual(self.repo.iterator.read_increment, 2)
        self.assertIsNone(factory.lookup_cache)

    def test_commit_batch_size_is_ignored_in_chunk_mode(self):
        factory = self._factory(self._rows("T1"))
        self._run(factory, commit_batch_size=50, chunk_size=10)
        self.assertIsNone(self.repo.iterator.commit_batch_size)
        self.assertEqual(self.tr.commit_count, 1)

    def test_without_chunk_size_every_lookup_uses_find(self):
        factory = self._factory(self._rows("T1", "N3"))
        finds, prefetches = self._run(factory, commit_batch_size=10)
        self.assertEqual(prefetches, 0)
        self.assertEqual(finds, 2)
        self.assertEqual(self.repo.iterator.commit_batch_size, 10)
        self.assertEqual(self.tr.commit_count, 0)

    def test_match_key_with_processor_func_is_not_prefetched_by_default(self):
        class FuncKeyProcessor(ChunkProcessor):
            code = PlainField(source_field="CODE", match_key=True, processor_func=lambda ctx, v: v.upper())

        factory = self._factory(self._rows("t1", "n3"), FuncKeyProcessor)
        finds, prefetches = self._run(factory, chunk_size=10)
        self.assertEqual(prefetches, 0)
        self.assertEqual(finds, 2)
        self.assertIs(self._targets()["T1"], self.existing["T1"])

    def test_match_key_with_processor_func_is_prefetched_when_the_field_opts_in(self):
        class FuncKeyProcessor(ChunkProcessor):
            code = PlainField(source_field="CODE", match_key=True, processor_func=lambda ctx, v: v.upper(),
                              prefetch=True)

        factory = self._factory(self._rows("t1", "n3"), FuncKeyProcessor)
        finds, prefetches = self._run(factory, chunk_size=10)
        self.assertEqual(prefetches, 1)
        self.assertEqual(finds, 0)
        self.assertIs(self._targets()["T1"], self.existing["T1"])

    def test_match_key_opt_out_is_looked_up_with_find(self):
        class NoPrefetchKeyProcessor(ChunkProcessor):
            code = PlainField(source_field="CODE", match_key=True, prefetch=False)

        factory = self._factory(self._rows("T1", "N3"), NoPrefetchKeyProcessor)
        finds, prefetches = self._run(factory, chunk_size=10)
        self.assertEqual(prefetches, 0)
        self.assertEqual(finds, 2)
        self.assertIs(self._targets()["T1"], self.existing["T1"])

    def test_failed_prefetch_falls_back_to_find(self):
        factory = self._factory(self._rows("T1", "N3"))
        factory.prefetch = Mock(side_effect=RuntimeError("prefetch broken"))
        finds, _ = self._run(factory, chunk_size=10)
        self.assertEqual(finds, 2)
        self.assertEqual(factory.processed_count, 2)

    def test_validation_error_in_chunk_mode(self):
        def check(ctx, value):
            if value == "name-BAD":
                raise ValidationError("bad name")
            return value

        class StrictProcessor(ChunkProcessor):
            name = PlainField(source_field="NAME", processor_func=check)

        factory = self._factory(self._rows("BAD", "N3"), StrictProcessor)
        self._run(factory, chunk_size=10)
        self.assertEqual((factory.processed_count, factory.failed_count), (1, 1))
        self.assertEqual(sorted(self._targets()), ["N3", "T1", "T2"])

    def test_reraise_in_on_record_failed_aborts_and_aborts_iterator(self):
        class BrokenProcessor(ChunkProcessor):
            def pre_process(self):
                raise RuntimeError("boom")

        factory = self._factory(self._rows("T1", "T2", "N3"), BrokenProcessor)

        def reraise(tr, record, exc):
            raise exc
        factory.on_record_failed = reraise

        with self.assertRaises(RuntimeError):
            factory.process_all(self.tr, chunk_size=2)
        self.assertTrue(self.repo.iterator.aborted)
        self.assertEqual(self.tr.commit_count, 0)
        self.assertIsNone(factory.lookup_cache)


# ==============================================================================
# Objects created within one commit window (NEW_OBJECTS pool: find does not
# see them before the commit, createFilterForNewObjects does)
# ==============================================================================

class RefProcessor(ChunkProcessor):
    __processing_order__ = ("code", "name", "status", "ref")

    ref = RelationField(
        source_field="REF",
        target_bo_name="ChunkRef",
        target_lookup_field="ref_code",
        on_not_found_create=dict(ref_code=FromSource(source_field="REF")),
    )


def _reject_bad_name(ctx, value):
    if value == "BAD":
        raise ValidationError("bad name")
    return value


class StrictRefProcessor(RefProcessor):
    name = PlainField(source_field="NAME", processor_func=_reject_bad_name)


class TestNewObjectsWithinCommitWindow(unittest.TestCase):

    def setUp(self):
        self.vm = VM
        self.tr = test_support.reset_environment(self.vm)
        fake_bo.NEW_OBJECTS.enabled = True

    def tearDown(self):
        self.vm.reset()

    def _rows(self, *specs):
        staging = self.vm.getBOType("ChunkStaging")
        rows = []
        for code, name, ref in specs:
            row = staging.createBO(self.tr)
            row.getBOField("CODE").setValue(code)
            row.getBOField("NAME").setValue(name)
            row.getBOField("REF").setValue(ref)
            rows.append(row)
        return rows

    def _run(self, rows, processor=RefProcessor, **kwargs):
        self.vm.log_messages[:] = []
        factory = MappingProcessorFactory(MemoryRepository(rows), default_processor_class=processor)
        factory.process_all(self.tr, **kwargs)
        return factory

    def _live(self, type_name, attr):
        return sorted(bo.getBOField(attr).getValue()
                      for bo in self.vm.get_store(type_name) if not bo._removed)

    def _stats(self):
        return [m for _d, m, _l in self.vm.log_messages if "lookup statistics" in m][0]

    def test_find_does_not_see_uncommitted_objects(self):
        # Guards the fake itself: without it the tests below prove nothing.
        bo = self.vm.getBOType("ChunkTarget").createBO(self.tr)
        bo.getBOField("code").setValue("X")
        target_type = self.vm.getBOType("ChunkTarget")
        self.assertIsNone(target_type.find(self.tr, "code == 'X'").getBObject())
        self.assertFalse(target_type.createFilterForNewObjects(self.tr, "code == 'X'").isEmpty())
        self.tr.doCommitResume()
        self.assertIs(target_type.find(self.tr, "code == 'X'").getBObject(), bo)

    def test_same_new_target_twice_in_a_chunk_is_created_once(self):
        factory = self._run(self._rows(("N1", "a", None), ("N1", "b", None)), chunk_size=10)
        self.assertEqual(self._live("ChunkTarget", "code"), ["N1"])
        self.assertEqual(factory.processed_count, 2)
        # Second record: cache hit for the registered new target, no new-object check.
        self.assertIn("new-object checks: 1, registered new objects: 1", self._stats())

    def test_same_new_related_object_twice_in_a_chunk_is_created_once(self):
        self._run(self._rows(("N1", "a", "R1"), ("N2", "b", "R1")), chunk_size=10)
        self.assertEqual(self._live("ChunkRef", "ref_code"), ["R1"])
        refs = [bo.getBOField("ref").getObject() for bo in self.vm.get_store("ChunkTarget")]
        self.assertIs(refs[0], refs[1])
        # Two new targets and one new ref checked; the second ref lookup is a cache hit.
        self.assertIn("new-object checks: 3, registered new objects: 3", self._stats())

    def test_without_chunks_new_objects_are_found_before_the_commit(self):
        self._run(self._rows(("N1", "a", "R1"), ("N1", "b", "R1")), commit_batch_size=10)
        self.assertEqual(self._live("ChunkTarget", "code"), ["N1"])
        self.assertEqual(self._live("ChunkRef", "ref_code"), ["R1"])

    def test_objects_committed_by_an_earlier_chunk_are_prefetched(self):
        self._run(self._rows(("N1", "a", "R1"), ("N1", "b", "R1")), chunk_size=1)
        self.assertEqual(self._live("ChunkTarget", "code"), ["N1"])
        self.assertEqual(self._live("ChunkRef", "ref_code"), ["R1"])
        self.assertEqual(self.tr.commit_count, 2)

    def test_target_removed_after_validation_error_is_not_reused(self):
        factory = self._run(self._rows(("N1", "BAD", None), ("N1", "ok", None)),
                            processor=StrictRefProcessor, chunk_size=10)
        self.assertEqual((factory.processed_count, factory.failed_count), (1, 1))
        live = [bo for bo in self.vm.get_store("ChunkTarget") if not bo._removed]
        self.assertEqual([bo.getBOField("name").getValue() for bo in live], ["ok"])


if __name__ == "__main__":
    unittest.main()

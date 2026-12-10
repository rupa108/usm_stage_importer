# -*- coding: utf-8 -*-
"""Tests for chunk-oriented processing: query literals, chunked(), LookupCache,
get_bo() with a cache and MappingProcessorFactory.process_all(chunk_size=...)."""
import unittest
from mock import Mock, patch

from tests.lib import test_support, fake_bo

VM = test_support.bootstrap()

import stage_importer_framework as sif  # noqa: E402
from stage_importer_framework import (  # noqa: E402
    AbstractRepository,
    LookupCache,
    MappingProcessor,
    MappingProcessorFactory,
    MultipleRecordsFoundError,
    PlainField,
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

    def __init__(self, rows, attr="code"):
        self.rows = rows
        self.attr = attr
        self.queries = []

    def getName(self):
        return "CaseInsensitive"

    def createIterator(self, tr, condition):
        self.queries.append(condition)
        field, values = fake_bo._parse_condition(condition)
        wanted = set(v.lower() for v in values if v is not None)
        return fake_bo.FakeIterator(
            [bo for bo in self.rows if bo.getBOField(field).getValue().lower() in wanted])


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

    def test_unexplained_rows_prevent_not_found_entries(self):
        # The database returned a row that matches no requested value exactly,
        # so "not found" cannot be concluded for the other values.
        bo_type = CaseInsensitiveType([make_bo("T", code=u"x")])
        self._prefetch(bo_type, [u"X", u"Z"])
        self.assertIsNone(self._get(bo_type, u"X"))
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
# get_bo() with a cache
# ==============================================================================

class TestGetBoWithCache(unittest.TestCase):

    def setUp(self):
        self.bo_type = Mock()
        self.bo_type.getName.return_value = "T"
        self.bo_type.createFilterForNewObjects.return_value = fake_bo.FakeFilter([])
        self.cache = LookupCache()

    def test_cache_hit_skips_find(self):
        bo = object()
        self.cache.put(self.bo_type, "c", VM.TRL_CURRENT, bo)
        self.assertIs(get_bo(None, self.bo_type, "c", VM.TRL_CURRENT, strict=True, cache=self.cache), bo)
        self.bo_type.find.assert_not_called()
        self.assertEqual(self.cache.hits, 1)

    def test_find_result_is_recorded(self):
        bo = object()
        self.bo_type.find.return_value = fake_bo.FakeFindResult([bo])
        get_bo(None, self.bo_type, "c", VM.TRL_CURRENT, cache=self.cache)
        get_bo(None, self.bo_type, "c", VM.TRL_CURRENT, cache=self.cache)
        self.assertEqual(self.bo_type.find.call_count, 1)
        self.assertEqual(self.cache.finds, 1)

    def test_not_found_is_recorded(self):
        self.bo_type.find.return_value = fake_bo.FakeFindResult([])
        self.assertIsNone(get_bo(None, self.bo_type, "c", VM.TRL_CURRENT, cache=self.cache))
        self.assertIsNone(get_bo(None, self.bo_type, "c", VM.TRL_CURRENT, cache=self.cache))
        self.assertEqual(self.bo_type.find.call_count, 1)

    def test_cached_ambiguous_result_raises_when_strict(self):
        self.cache.put(self.bo_type, "c", VM.TRL_CURRENT, None, is_more=True)
        with self.assertRaises(MultipleRecordsFoundError):
            get_bo(None, self.bo_type, "c", VM.TRL_CURRENT, strict=True, cache=self.cache)

    def test_new_objects_take_precedence_over_cache(self):
        new_bo = object()
        self.bo_type.createFilterForNewObjects.return_value = fake_bo.FakeFilter([new_bo])
        self.cache.put(self.bo_type, "c", VM.TRL_CURRENT, None)
        self.assertIs(get_bo(None, self.bo_type, "c", VM.TRL_CURRENT, cache=self.cache), new_bo)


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

    def test_match_key_with_processor_func_is_prefetched_when_enabled(self):
        class FuncKeyProcessor(ChunkProcessor):
            code = PlainField(source_field="CODE", match_key=True, processor_func=lambda ctx, v: v.upper())

        factory = self._factory(self._rows("t1", "n3"), FuncKeyProcessor)
        factory.prefetch_processed_match_keys = True
        finds, prefetches = self._run(factory, chunk_size=10)
        self.assertEqual(prefetches, 1)
        self.assertEqual(finds, 0)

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


if __name__ == "__main__":
    unittest.main()

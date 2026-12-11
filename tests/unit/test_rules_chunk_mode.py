# -*- coding: utf-8 -*-
"""Rules (one processor per record, selected by matchers) together with chunk
mode: prefetch per processor and target type, lookup cache, relation prefetch,
new objects within a chunk. The result must be the same as without chunks."""
import collections
import unittest
from mock import patch

from tests.lib import test_support, fake_bo

VM = test_support.bootstrap()
# Before the processor classes below bind their types.
VM.configure_type("RuServer", object_link_fields=["os"])
VM.configure_type("RuClient", object_link_fields=["model"])

from stage_importer_framework import (  # noqa: E402
    AbstractRepository,
    FromSource,
    MappingProcessor,
    MappingProcessorFactory,
    PlainField,
    RelationField,
)

#: Records each matcher was called for (matchers run in prefetch and processing).
MATCHER_CALLS = collections.Counter()


def _type_in(*types):
    def matcher(record):
        MATCHER_CALLS[record.getMoniker()] += 1
        return record.getBOField("TYPE").getValue() in types
    return matcher


def upper(context, value):
    return value.upper() if value else value


class ServerProcessor(MappingProcessor):
    __processing_order__ = ("code", "os")
    code = PlainField(source_field="CODE", match_key=True)
    os = RelationField("REF", target_bo_name="RuOs", target_lookup_field="name",
                       on_not_found_create=dict(name=FromSource("REF")))

    class Meta:
        target_bo_name = "RuServer"


class ClientProcessor(MappingProcessor):
    """Other target type with the same match key attribute; computed relation lookup."""
    __processing_order__ = ("code", "model")
    code = PlainField(source_field="CODE", match_key=True)
    model = RelationField("REF", target_bo_name="RuModel", target_lookup_field="name",
                          lookup_value_func=upper)

    class Meta:
        target_bo_name = "RuClient"


class InactiveServerProcessor(ServerProcessor):
    """Same target type and key as ServerProcessor, but looks up TRL_ALL."""

    class Meta:
        target_bo_name = "RuServer"
        include_inactive = True


RULES = [
    (_type_in("server", "both"), ServerProcessor),
    (_type_in("client", "both"), ClientProcessor),
    (_type_in("retired"), InactiveServerProcessor),
]


class MemoryRepository(AbstractRepository):
    def __init__(self, records):
        self.records = list(records)

    def get_unprocessed_records(self, tr):
        return fake_bo.FakeIterator(self.records)


class TestRulesInChunkMode(unittest.TestCase):

    def setUp(self):
        self.tr = test_support.reset_environment(VM)
        MATCHER_CALLS.clear()
        self.linux = self._create("RuOs", name=u"Linux")
        self.x1 = self._create("RuModel", name=u"X1")
        # The same key condition (code == 'S1') on both target types: lookups must not mix them.
        self.server_s1 = self._create("RuServer", code=u"S1")
        self.client_s1 = self._create("RuClient", code=u"S1")

    def tearDown(self):
        VM.reset()

    def _create(self, type_name, **values):
        bo = VM.getBOType(type_name).createBO(self.tr)
        for name, value in values.items():
            bo.getBOField(name).setValue(value)
        return bo

    def _rows(self):
        specs = [
            ("server", u"S1", u"Linux"),   # existing server
            ("client", u"S1", u"x1"),      # existing client with the same key value
            ("server", u"S2", u"Linux"),   # new server ...
            ("server", u"S2", u"BSD"),     # ... again in the same chunk; new OS
            ("server", u"S3", u"BSD"),     # the new OS again
            ("client", u"C2", u"x1"),      # new client
            ("both", u"B1", u"Linux"),     # two rules match -> fails
            ("other", u"O1", u"Linux"),    # no rule, no default -> skipped
            ("retired", u"S1", u"Linux"),  # other processor, same type and key, TRL_ALL
        ]
        return [self._create("RuStaging", TYPE=t, CODE=c, REF=r) for t, c, r in specs]

    def _run(self, **kwargs):
        factory = MappingProcessorFactory(MemoryRepository(self._rows()), rules=RULES)
        factory.prefetch_processed_lookups = True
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
        self.prefetches = collections.Counter((name, it.trl_type) for name, it in iterators
                                              if it.condition.startswith("in("))
        return factory

    def _live(self, type_name):
        return [bo for bo in VM.get_store(type_name) if not bo._removed]

    def _state(self):
        """Everything the import produced, independent of object identity."""
        def name(bo):
            return bo.getBOField("name").getValue() if bo is not None else None
        servers = sorted((bo.getBOField("code").getValue(), name(bo.getBOField("os").getObject()))
                         for bo in self._live("RuServer"))
        clients = sorted((bo.getBOField("code").getValue(), name(bo.getBOField("model").getObject()))
                         for bo in self._live("RuClient"))
        return servers, clients, sorted(name(bo) for bo in self._live("RuOs"))

    def _assert_result(self, factory):
        self.assertEqual((factory.processed_count, factory.skipped_count, factory.failed_count), (7, 1, 1))
        servers, clients, os_names = self._state()
        self.assertEqual(servers, [(u"S1", u"Linux"), (u"S2", u"BSD"), (u"S3", u"BSD")])
        self.assertEqual(clients, [(u"C2", u"X1"), (u"S1", u"X1")])
        self.assertEqual(os_names, [u"BSD", u"Linux"])
        # The existing objects were updated, not duplicated.
        self.assertIs(self.server_s1.getBOField("os").getObject(), self.linux)
        self.assertIs(self.client_s1.getBOField("model").getObject(), self.x1)
        by_code = dict((bo.getBOField("code").getValue(), bo) for bo in self._live("RuServer"))
        self.assertIs(by_code[u"S2"].getBOField("os").getObject(), by_code[u"S3"].getBOField("os").getObject())

    def test_chunk_mode_selects_processors_and_prefetches_per_target_type(self):
        factory = self._run(chunk_size=20)
        self._assert_result(factory)
        # Every lookup was answered by the prefetch or by an object created in the chunk.
        self.assertEqual(self.finds, {})
        self.assertEqual(self.prefetches, {
            ("RuServer", VM.TRL_CURRENT): 1,
            ("RuServer", VM.TRL_ALL): 1,
            ("RuClient", VM.TRL_CURRENT): 1,
            ("RuOs", VM.TRL_CURRENT): 1,
            ("RuOs", VM.TRL_ALL): 1,
            ("RuModel", VM.TRL_CURRENT): 1,
        })

    def test_same_result_without_chunks(self):
        self._assert_result(self._run(commit_batch_size=20))

    def test_same_result_with_small_chunks(self):
        # Records of one processor and type spread over several chunks.
        self._assert_result(self._run(chunk_size=2))

    def test_matchers_run_twice_per_record_in_chunk_mode(self):
        # Once to prefetch, once to process: matchers must be free of side effects.
        self._run(chunk_size=20)
        self.assertEqual(set(MATCHER_CALLS.values()), {2 * len(RULES)})


if __name__ == "__main__":
    unittest.main()

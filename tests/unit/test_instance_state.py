# -*- coding: utf-8 -*-
"""Tests for the instance state of factories and processors: every attribute
is set by the constructors (also for factories built via ``as_chained``), and
the defaults of ``meta`` and ``generate_key``."""
import unittest

from tests.lib import test_support, fake_bo

VM = test_support.bootstrap()
VM.configure_type("IsKeyed", business_key_attr="key")

from stage_importer_framework import (  # noqa: E402
    AbstractRepository,
    MappingProcessor,
    MappingProcessorFactory,
    PlainField,
    ProcessingContext,
)


class MemoryRepository(AbstractRepository):
    def __init__(self, records):
        self.records = list(records)

    def get_unprocessed_records(self, tr):
        return fake_bo.FakeIterator(self.records)


class TypedProcessor(MappingProcessor):
    code = PlainField(source_field="CODE", match_key=True)

    class Meta:
        target_bo_name = "IsTarget"


class UntypedProcessor(MappingProcessor):
    """No own target type: the factory's ``target_bo_name`` is used."""
    code = PlainField(source_field="CODE", match_key=True)


class KeyedProcessor(MappingProcessor):
    code = PlainField(source_field="CODE", match_key=True)

    class Meta:
        target_bo_name = "IsKeyed"


class NeverGenerateKeyProcessor(KeyedProcessor):
    _generate_key = False


class AlwaysGenerateKeyProcessor(TypedProcessor):
    _generate_key = True


class InstanceStateTestCase(unittest.TestCase):

    def setUp(self):
        self.tr = test_support.reset_environment(VM)

    def tearDown(self):
        VM.reset()


class TestFactoryState(InstanceStateTestCase):

    def test_chained_factory_has_the_same_attributes_as_a_regular_one(self):
        regular = MappingProcessorFactory(MemoryRepository([]), default_processor_class=TypedProcessor)
        chained = MappingProcessorFactory.as_chained(default_processor_class=TypedProcessor)
        self.assertEqual(sorted(vars(chained)), sorted(vars(regular)))
        self.assertTrue(chained.is_chained)
        self.assertFalse(regular.is_chained)
        self.assertIsNone(chained.repository)

    def test_summary_of_a_chained_factory(self):
        chained = MappingProcessorFactory.as_chained(default_processor_class=TypedProcessor)
        self.assertIn("Skipped: 0", chained.get_summary())

    def test_lookup_cache_exists_only_during_a_chunk_run(self):
        factory = MappingProcessorFactory(MemoryRepository([]), default_processor_class=TypedProcessor)
        self.assertIsNone(factory.lookup_cache)
        factory.process_all(self.tr, chunk_size=10)
        self.assertIsNone(factory.lookup_cache)

    def test_processor_outside_chunk_mode_has_no_lookup_cache(self):
        source, target = fake_bo.FakeBo("IsStaging"), fake_bo.FakeBo("IsTarget")
        processor = TypedProcessor(self.tr, source, target)
        self.assertIsNone(ProcessingContext(processor, "CODE", "code").lookup_cache)


class TestMetaTargetType(InstanceStateTestCase):

    def test_processor_without_target_bo_name_has_target_type_none(self):
        self.assertIsNone(UntypedProcessor.meta.target_type)
        self.assertEqual(TypedProcessor.meta.target_type.getName(), "IsTarget")

    def test_factory_target_type_is_used_for_a_processor_without_one(self):
        row = VM.getBOType("IsStaging").createBO(self.tr)
        row.getBOField("CODE").setValue("C1")
        factory = MappingProcessorFactory(MemoryRepository([row]), default_processor_class=UntypedProcessor,
                                          target_bo_name="IsFactoryTarget")
        factory.process_all(self.tr)
        self.assertEqual(factory.processed_count, 1)
        self.assertEqual([bo.getBOField("code").getValue() for bo in VM.get_store("IsFactoryTarget")], ["C1"])


class TestGenerateKey(unittest.TestCase):

    def test_derived_from_the_business_key_of_the_target_type(self):
        self.assertIs(KeyedProcessor.generate_key(), True)
        self.assertIs(TypedProcessor.generate_key(), False)

    def test_override_wins(self):
        self.assertIs(NeverGenerateKeyProcessor.generate_key(), False)
        self.assertIs(AlwaysGenerateKeyProcessor.generate_key(), True)

    def test_unknown_without_target_type(self):
        self.assertIsNone(UntypedProcessor.generate_key())


if __name__ == "__main__":
    unittest.main()

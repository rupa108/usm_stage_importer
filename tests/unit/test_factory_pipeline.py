# -*- coding: utf-8 -*-
"""Tests for the factory layers: RowResult, the error boundary (_handle_record),
the row pipeline of both factories and the error policy per field and row."""
import unittest
from mock import MagicMock, Mock

from tests.lib import test_support, fake_bo

VM = test_support.bootstrap()

import stage_importer_framework as sif  # noqa: E402
from stage_importer_framework import (  # noqa: E402
    AbstractRepository,
    MappingProcessor,
    MappingProcessorFactory,
    PlainField,
    RelationProcessorFactoryBase,
    RelationshipProcessor,
    RowResult,
    StaticField,
    ValidationError,
    undefined,
)


class MemoryRepository(AbstractRepository):
    def __init__(self, records):
        self.records = list(records)
        self.iterator = None

    def get_unprocessed_records(self, tr):
        self.iterator = fake_bo.FakeIterator(self.records)
        return self.iterator


class PipelineProcessor(MappingProcessor):
    __processing_order__ = ("code", "name", "status")

    code = PlainField(source_field="CODE", match_key=True)
    name = PlainField(source_field="NAME")
    status = StaticField(value="ACTIVE")

    class Meta:
        target_bo_name = "PipelineTarget"


class FailingSetField(PlainField):
    """A field whose write phase raises a ValidationError."""

    def set_target_value(self, context):
        raise ValidationError("rejected while writing")


class ParentRelationProcessor(RelationshipProcessor):
    rel_attr_name = "parent_system"


class ParentRelationFactory(RelationProcessorFactoryBase):
    source_bo_name = "System"
    source_bo_key_attribute = "systemname"
    stage_bo_source_attribute = "SRC"
    target_bo_name = "System"
    target_bo_key_attribute = "systemname"
    stage_bo_target_attribute = "TGT"


class TestRowResult(unittest.TestCase):

    def test_processed(self):
        target = object()
        result = RowResult.processed(target, created=True)
        self.assertTrue(result.is_processed)
        self.assertIs(result.target, target)
        self.assertTrue(result.created)

    def test_skipped(self):
        result = RowResult.skipped("because")
        self.assertFalse(result.is_processed)
        self.assertEqual(result.reason, "because")
        self.assertIsNone(result.target)


class MappingPipelineTestCase(unittest.TestCase):

    def setUp(self):
        self.vm = VM
        self.tr = test_support.reset_environment(self.vm)
        self.existing = self.vm.getBOType("PipelineTarget").createBO(self.tr)
        self.existing.getBOField("code").setValue("OLD")
        self.existing.getBOField("name").setValue("old name")

    def tearDown(self):
        self.vm.reset()

    def _rows(self, *specs):
        staging = self.vm.getBOType("PipelineStaging")
        rows = []
        for code, name in specs:
            row = staging.createBO(self.tr)
            row.getBOField("CODE").setValue(code)
            row.getBOField("NAME").setValue(name)
            rows.append(row)
        return rows

    def _factory(self, rows, processor=PipelineProcessor, **kwargs):
        self.repo = MemoryRepository(rows)
        return MappingProcessorFactory(self.repo, default_processor_class=processor, **kwargs)

    def _targets(self):
        return dict((bo.getBOField("code").getValue(), bo)
                    for bo in self.vm.get_store("PipelineTarget") if not bo._removed)

    def _counts(self, factory):
        return factory.processed_count, factory.skipped_count, factory.failed_count


class TestMappingPipeline(MappingPipelineTestCase):

    def test_process_row_returns_processed_result(self):
        factory = self._factory([])
        row = self._rows(("NEW", "n"))[0]
        result = factory.process_row(self.tr, row)
        self.assertTrue(result.is_processed)
        self.assertTrue(result.created)
        self.assertEqual(result.target.getBOField("name").getValue(), "n")

    def test_processed_hook_receives_result(self):
        factory = self._factory(self._rows(("OLD", "new name")))
        factory.on_record_processed = Mock()
        factory.process_all(self.tr)
        tr, record, result = factory.on_record_processed.call_args[0]
        self.assertIs(result.target, self.existing)
        self.assertFalse(result.created)
        self.assertEqual(self._counts(factory), (1, 0, 0))

    def test_should_process_false_is_skipped(self):
        factory = self._factory(self._rows(("NEW", "n")))
        factory.should_process = Mock(return_value=False)
        factory.on_record_skipped = Mock()
        factory.process_all(self.tr)
        self.assertEqual(self._counts(factory), (0, 1, 0))
        result = factory.on_record_skipped.call_args[0][2]
        self.assertEqual(result.reason, "should_process returned False")
        self.assertNotIn("NEW", self._targets())

    def test_prepare_source_record_none_or_undefined_is_skipped(self):
        for value in (None, undefined):
            factory = self._factory(self._rows(("NEW", "n")))
            factory.prepare_source_record = Mock(return_value=value)
            factory.process_all(self.tr)
            self.assertEqual(self._counts(factory), (0, 1, 0))

    def test_no_matching_processor_is_skipped(self):
        self.repo = MemoryRepository(self._rows(("NEW", "n")))
        factory = MappingProcessorFactory(self.repo, rules=[(lambda record: False, PipelineProcessor)])
        factory.process_all(self.tr)
        self.assertEqual(self._counts(factory), (0, 1, 0))

    def test_existing_target_without_if_update_is_skipped(self):
        self.existing.getBOField("ifUpdate").setValue(False)
        factory = self._factory(self._rows(("OLD", "new name")))
        factory.process_all(self.tr)
        self.assertEqual(self._counts(factory), (0, 1, 0))
        self.assertEqual(self.existing.getBOField("name").getValue(), "old name")

    def test_steps_can_be_overridden_and_reused(self):
        class CustomFactory(MappingProcessorFactory):
            def resolve_target(self, tr, source_record, processor_class):
                target, created = super(CustomFactory, self).resolve_target(tr, source_record, processor_class)
                target.getBOField("touched_by").setValue("resolve_target")
                return target, created

        self.repo = MemoryRepository(self._rows(("NEW", "n")))
        factory = CustomFactory(self.repo, default_processor_class=PipelineProcessor)
        factory.process_all(self.tr)
        self.assertEqual(self._targets()["NEW"].getBOField("touched_by").getValue(), "resolve_target")

    def test_summary_contains_all_counters(self):
        factory = self._factory([])
        self.assertIn("Skipped: 0", factory.get_summary())


class TestErrorPolicy(MappingPipelineTestCase):

    def _validating_processor(self):
        def check(ctx, value):
            if value == "BAD":
                raise ValidationError("bad name")
            return value

        class ValidatingProcessor(PipelineProcessor):
            name = PlainField(source_field="NAME", processor_func=check)
        return ValidatingProcessor

    def test_validation_error_removes_new_target_and_counts_failure(self):
        factory = self._factory(self._rows(("NEW", "BAD"), ("NEW2", "ok")), self._validating_processor())
        factory.on_record_failed = Mock()
        factory.process_all(self.tr)
        self.assertEqual(self._counts(factory), (1, 0, 1))
        self.assertNotIn("NEW", self._targets())
        self.assertIn("NEW2", self._targets())
        exc = factory.on_record_failed.call_args[0][2]
        self.assertIsInstance(exc, ValidationError)

    def test_validation_error_leaves_existing_target_untouched(self):
        factory = self._factory(self._rows(("OLD", "BAD")), self._validating_processor())
        factory.process_all(self.tr)
        self.assertEqual(self._counts(factory), (0, 0, 1))
        self.assertEqual(self.existing.getBOField("name").getValue(), "old name")
        # Still counted as active so the reconciler does not deactivate it.
        self.assertIn(self.existing.getMoniker(), factory.active_target_keys)

    def test_validation_error_in_set_target_value_fails_the_row(self):
        class WriteRejectingProcessor(PipelineProcessor):
            name = FailingSetField(source_field="NAME")

        factory = self._factory(self._rows(("NEW", "n")), WriteRejectingProcessor)
        factory.process_all(self.tr)
        self.assertEqual(self._counts(factory), (0, 0, 1))
        self.assertNotIn("NEW", self._targets())

    def test_unknown_field_error_skips_only_the_field(self):
        def boom(ctx, value):
            raise RuntimeError("unknown")

        class FlakyFieldProcessor(PipelineProcessor):
            name = PlainField(source_field="NAME", processor_func=boom)

        factory = self._factory(self._rows(("NEW", "n")), FlakyFieldProcessor)
        factory.process_all(self.tr)
        self.assertEqual(self._counts(factory), (1, 0, 0))
        target = self._targets()["NEW"]
        self.assertIsNone(target.getBOField("name").getValue())
        self.assertEqual(target.getBOField("status").getValue(), "ACTIVE")

    def test_unknown_row_error_does_not_abort_the_import(self):
        class FlakyRowProcessor(PipelineProcessor):
            def pre_process(self):
                if self.source.getBOField("CODE").getValue() == "NEW":
                    raise RuntimeError("unknown in pre_process")

        factory = self._factory(self._rows(("NEW", "n"), ("NEW2", "n")), FlakyRowProcessor)
        factory.process_all(self.tr)
        self.assertEqual(self._counts(factory), (1, 0, 1))
        self.assertIn("NEW2", self._targets())

    def test_reraise_in_on_record_failed_aborts_the_import(self):
        factory = self._factory(self._rows(("NEW", "BAD"), ("NEW2", "ok")), self._validating_processor())

        def reraise(tr, record, exc):
            raise exc
        factory.on_record_failed = reraise

        with self.assertRaises(ValidationError):
            factory.process_all(self.tr)
        self.assertNotIn("NEW2", self._targets())


class TestChainedPipeline(MappingPipelineTestCase):

    def test_process_chained_returns_target(self):
        factory = MappingProcessorFactory.as_chained(default_processor_class=PipelineProcessor)
        context = MagicMock()
        context.lookup_cache = None
        context.get_transaction.return_value = self.tr
        context.get_source.return_value = self._rows(("OLD", "chained"))[0]
        self.assertIs(factory.process_chained(context), self.existing)
        context.add_touched_object.assert_called_once_with(self.existing)

    def test_process_chained_returns_undefined_when_skipped(self):
        factory = MappingProcessorFactory.as_chained(default_processor_class=PipelineProcessor)
        factory.should_process = Mock(return_value=False)
        context = MagicMock()
        context.lookup_cache = None
        context.get_transaction.return_value = self.tr
        context.get_source.return_value = self._rows(("OLD", "chained"))[0]
        self.assertIs(factory.process_chained(context), undefined)
        context.add_touched_object.assert_not_called()


class TestRelationPipeline(unittest.TestCase):

    def setUp(self):
        self.vm = VM
        self.tr = test_support.reset_environment(self.vm)
        self.child = self.vm.create_bo("System", systemname="S-1")
        self.parent = self.vm.create_bo("System", systemname="S-2")

    def tearDown(self):
        self.vm.reset()

    def _row(self, src, tgt):
        row = self.vm.getBOType("RelationStaging").createBO(self.tr)
        row.getBOField("SRC").setValue(src)
        row.getBOField("TGT").setValue(tgt)
        return row

    def _factory(self, rows):
        self.repo = MemoryRepository(rows)
        return ParentRelationFactory(self.repo, default_processor_class=ParentRelationProcessor)

    def test_relation_is_created(self):
        factory = self._factory([self._row("S-1", "S-2")])
        factory.process_all(self.tr)
        self.assertEqual((factory.processed_count, factory.skipped_count, factory.failed_count), (1, 0, 0))
        self.assertIs(self.child.getBOField("parent_system").getObject(), self.parent)
        self.assertIn(self.parent.getMoniker(), factory.active_target_keys)

    def test_missing_endpoint_is_skipped(self):
        factory = self._factory([self._row("S-1", "UNKNOWN")])
        factory.process_all(self.tr)
        self.assertEqual((factory.processed_count, factory.skipped_count, factory.failed_count), (0, 1, 0))

    def test_process_row_returns_result(self):
        factory = self._factory([])
        result = factory.process_row(self.tr, self._row("S-1", "S-2"))
        self.assertTrue(result.is_processed)
        self.assertIs(result.target, self.parent)

    def test_commit_batch_size_is_passed_to_the_iterator(self):
        factory = self._factory([self._row("S-1", "S-2")])
        factory.process_all(self.tr, commit_batch_size=10)
        self.assertEqual(self.repo.iterator.commit_batch_size, 10)

    def test_summary_contains_skipped_rows(self):
        self.assertIn("Skipped rows: 0", self._factory([]).get_summary())


if __name__ == "__main__":
    unittest.main()

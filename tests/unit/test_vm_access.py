# -*- coding: utf-8 -*-
"""Tests for the VM access of the framework: constants from the Application
class, VM resolved once per run (bound_vm), resolved transaction and the
framework-side log threshold."""
import threading
import unittest
from mock import Mock, patch

from tests.lib import test_support, fake_bo

VM = test_support.bootstrap()

import stage_importer_framework as sif  # noqa: E402
from stage_importer_framework import (  # noqa: E402
    AbstractRepository,
    ImportOrchestrator,
    MappingProcessor,
    MappingProcessorFactory,
    PlainField,
    bound_vm,
    log_,
    set_log_level,
)


class MemoryRepository(AbstractRepository):
    def __init__(self, records):
        self.records = list(records)

    def get_unprocessed_records(self, tr):
        return fake_bo.FakeIterator(self.records)


class VmProcessor(MappingProcessor):
    code = PlainField(source_field="CODE", match_key=True)

    class Meta:
        target_bo_name = "VmTarget"


class VmAccessTestCase(unittest.TestCase):

    def setUp(self):
        self.tr = test_support.reset_environment(VM)
        # A second VM, returned by the (patched) vm.core.api.getVM.
        self.real_vm = fake_bo.FakeVMApi()
        self.get_vm = Mock(return_value=self.real_vm)
        patcher = patch.object(sif, "_get_vm", self.get_vm)
        patcher.start()
        self.addCleanup(patcher.stop)

    def tearDown(self):
        VM.reset()


class TestConstants(unittest.TestCase):

    def test_constants_come_from_the_application_class(self):
        application = test_support.fake_bo.FakeVMApi
        self.assertEqual(sif.LOG_INFO, application.LOG_INFO)
        self.assertEqual(sif.LOG_FINER, application.LOG_FINER)
        self.assertEqual(sif.TRL_CURRENT, application.TRL_CURRENT)
        self.assertEqual(sif.TRL_HISTORIC, application.TRL_HISTORIC)

    def test_processor_meta_uses_trl_constants(self):
        self.assertEqual(VmProcessor.meta.trl_type, sif.TRL_CURRENT)


class TestBoundVm(VmAccessTestCase):

    def test_without_binding_the_vm_builtin_is_used(self):
        log_("message", sif.LOG_WARN)
        self.assertEqual([m for _d, m, _l in VM.log_messages], ["message"])
        self.get_vm.assert_not_called()

    def test_binding_resolves_vm_once(self):
        with bound_vm() as vm:
            self.assertIs(vm, self.real_vm)
            log_("one", sif.LOG_WARN)
            log_("two", sif.LOG_DEBUG)
        self.assertEqual(self.get_vm.call_count, 1)
        self.assertEqual([m for _d, m, _l in self.real_vm.log_messages], ["one", "two"])
        self.assertEqual(VM.log_messages, [])

    def test_binding_ends_with_the_block(self):
        with bound_vm():
            pass
        log_("after", sif.LOG_WARN)
        self.assertEqual([m for _d, m, _l in VM.log_messages], ["after"])

    def test_binding_ends_on_exception(self):
        with self.assertRaises(RuntimeError):
            with bound_vm():
                raise RuntimeError("boom")
        self.assertIs(sif._vm(), VM)

    def test_nested_binding_keeps_the_outer_vm(self):
        with bound_vm():
            with bound_vm():
                self.assertIs(sif._vm(), self.real_vm)
            self.assertIs(sif._vm(), self.real_vm)
        self.assertEqual(self.get_vm.call_count, 1)
        self.assertIs(sif._vm(), VM)

    def test_binding_is_per_thread(self):
        seen = []
        with bound_vm():
            thread = threading.Thread(target=lambda: seen.append(sif._vm()))
            thread.start()
            thread.join()
        self.assertIs(seen[0], VM)

    def test_falls_back_to_the_builtin_if_vm_is_not_on_the_stack(self):
        self.get_vm.side_effect = NameError("VM")
        with bound_vm() as vm:
            self.assertIs(vm, VM)

    def test_process_all_binds_vm_for_the_whole_run(self):
        rows = []
        for code in ("A", "B"):
            row = VM.getBOType("VmStaging").createBO(self.tr)
            row.getBOField("CODE").setValue(code)
            rows.append(row)
        factory = MappingProcessorFactory(MemoryRepository(rows), default_processor_class=VmProcessor)
        factory.process_all(self.tr, chunk_size=10)
        self.assertEqual(factory.processed_count, 2)
        self.assertEqual(self.get_vm.call_count, 1)
        self.assertTrue(self.real_vm.log_messages)
        self.assertEqual(VM.log_messages, [])


class TestOrchestratorTransaction(VmAccessTestCase):

    def test_transaction_is_resolved_once(self):
        real_tr = fake_bo.FakeTransaction()
        with patch.object(sif, "_get_transaction", Mock(return_value=real_tr)) as get_tr:
            orchestrator = ImportOrchestrator(factories=[])
        self.assertIs(orchestrator.transaction, real_tr)
        get_tr.assert_called_once_with()

    def test_given_transaction_is_used(self):
        with patch.object(sif, "_get_transaction") as get_tr:
            orchestrator = ImportOrchestrator(factories=[], tr=self.tr)
        self.assertIs(orchestrator.transaction, self.tr)
        get_tr.assert_not_called()

    def test_run_binds_vm(self):
        ImportOrchestrator(factories=[], tr=self.tr).run()
        self.assertEqual(self.get_vm.call_count, 1)
        self.assertEqual(VM.log_messages, [])
        self.assertEqual(self.tr.commit_count, 2)


class TestLogLevel(unittest.TestCase):

    def setUp(self):
        test_support.reset_environment(VM)
        self.addCleanup(set_log_level, None)

    def tearDown(self):
        VM.reset()

    def _logged(self):
        return [m for _d, m, _l in VM.log_messages]

    def test_everything_passes_by_default(self):
        log_("finest", sif.LOG_FINEST)
        self.assertEqual(self._logged(), ["finest"])

    def test_less_important_messages_are_dropped(self):
        set_log_level(sif.LOG_INFO)
        log_("debug", sif.LOG_DEBUG)
        log_("finer", sif.LOG_FINER)
        log_("info", sif.LOG_INFO)
        log_("error", sif.LOG_ERROR)
        log_("exception", sif.LOG_EXCEPTION)
        self.assertEqual(self._logged(), ["info", "error", "exception"])


if __name__ == "__main__":
    unittest.main()

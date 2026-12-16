# -*- coding: utf-8 -*-
"""Shared test harness for exercising :mod:`stage_importer_framework`.

This module centralizes everything needed to run the framework *without* the
real USM runtime:

* :func:`install_fake_usm_module` registers a fake ``de.usu.s3.api`` package
  and a fake ``vm.core.api`` module in ``sys.modules`` so the framework's
  top-level imports succeed.
* :func:`install_fake_vm_builtin` seeds the global ``VM`` / ``transaction`` the
  framework expects (``VM`` is referenced at *import time*, so it must exist as a
  builtin before the framework is imported).
* :func:`bootstrap` performs both steps in the correct order and returns the VM.
* :func:`reset_environment` clears the VM stores and installs a fresh
  transaction; tests call it from ``setUp`` for isolation.

The order matters: callers must invoke :func:`bootstrap` (or the two install
functions) *before* importing :mod:`stage_importer_framework`.
"""

import sys
import types

from . import fake_bo


def _builtins_module():
    try:
        import __builtin__ as builtins  # Python 2 / Jython
    except ImportError:  # pragma: no cover - Python 3 fallback
        import builtins
    return builtins


def install_fake_usm_module():
    """Register a fake ``de.usu.s3.api`` package tree in ``sys.modules``.

    The framework does ``from de.usu.s3.api import ApiBObject, ApiTransaction,
    ApiBOType`` at import time. None of those symbols carry behaviour the tests
    rely on (the real work goes through ``VM``), so simple placeholder classes
    are enough to satisfy the import.
    """
    # Build the nested package path de -> de.usu -> de.usu.s3 -> de.usu.s3.api
    for name in ("de", "de.usu", "de.usu.s3"):
        if name not in sys.modules:
            mod = types.ModuleType(name)
            mod.__path__ = []  # mark as package
            sys.modules[name] = mod

    api = types.ModuleType("de.usu.s3.api")
    # The framework reads the LOG_*/TRL_* constants from Application.
    api.Application = fake_bo.FakeVMApi
    api.ApiBObject = fake_bo.FakeBo
    api.ApiTransaction = fake_bo.FakeTransaction
    api.ApiBOType = fake_bo.FakeBOType
    sys.modules["de.usu.s3.api"] = api
    # Wire the attribute onto the parent package too.
    sys.modules["de.usu.s3"].api = api

    install_fake_vm_core_api()


class FakeS3ConversionException(Exception):
    """Stand-in for ``de.usu.s3.exception.S3ConversionException``."""


class _FakeFrom(object):
    """Emulates ``vm.core.api.From(package).Import(name)`` for Java classes."""

    _classes = {
        ("de.usu.s3.exception", "S3ConversionException"): FakeS3ConversionException,
    }

    def __init__(self, package):
        self.package = package

    def Import(self, name):
        try:
            return self._classes[(self.package, name)]
        except KeyError:
            raise ImportError("Fake vm.core.api has no class %s.%s" % (self.package, name))


def _get_vm():
    """Fake ``vm.core.api.getVM``: the ``VM`` builtin (USM walks the frame stack)."""
    return _builtins_module().VM


def _get_transaction():
    """Fake ``vm.core.api.getTransaction``."""
    return _builtins_module().transaction


def install_fake_vm_core_api():
    """Register a fake ``vm.core.api`` module (``From``/``Import``,
    ``getVM``/``getTransaction``).

    The framework does ``from vm.core.api import From, Import`` and resolves
    ``S3ConversionException`` through ``From(...).Import(...)`` at import time.
    """
    for name in ("vm", "vm.core"):
        if name not in sys.modules:
            mod = types.ModuleType(name)
            mod.__path__ = []
            sys.modules[name] = mod

    core_api = types.ModuleType("vm.core.api")
    core_api.From = _FakeFrom
    core_api.Import = None  # imported by the framework, not used
    core_api.getVM = _get_vm
    core_api.getTransaction = _get_transaction
    sys.modules["vm.core.api"] = core_api
    sys.modules["vm.core"].api = core_api


def install_fake_vm_builtin():
    """Expose a global ``VM`` the way the Jython USM runtime would.

    ``stage_importer_framework`` references ``VM`` at *import time* (e.g. as the
    default value of a function argument: ``trl_type=VM.TRL_CURRENT``), so it has
    to exist as a builtin before the module is imported. The orchestrator also
    falls back to a module-level ``transaction`` global. We seed both with the
    fakes; individual tests rebind them to fresh instances via
    :func:`reset_environment`.
    """
    builtins = _builtins_module()

    vm = fake_bo.FakeVMApi()
    # Register type metadata up front. Processor classes resolve their
    # `target_type` against this VM at *import time* (via the metaclass), so the
    # same VM instance must stay in use for the lifetime of the test module; we
    # only reset its stores between tests for isolation.
    vm.configure_type("System", business_key_attr="systemname", object_link_fields=("systype", "parent_system"), collection_fields=("outgoing_systems", "incoming_systems"))
    builtins.VM = vm
    builtins.transaction = fake_bo.FakeTransaction()
    return vm


def bootstrap():
    """Install the fake USM module and global ``VM`` and return the VM.

    Must be called *before* importing :mod:`stage_importer_framework`. Reuses
    an already installed ``VM`` (e.g. from ``run_tests.py``), because processor
    classes bind their ``target_type`` to the VM at import time.
    """
    install_fake_usm_module()
    builtins = _builtins_module()
    if not isinstance(getattr(builtins, "VM", None), fake_bo.FakeVMApi):
        install_fake_vm_builtin()
    return builtins.VM


def reset_environment(vm):
    """Reset state for a single test and return a fresh transaction.

    Reuses the single import-time ``vm`` (processor classes cached their
    ``target_type`` against it) but clears its stores for isolation, and rebinds
    the global ``transaction`` so commit counters start from zero.
    """
    vm.reset()
    tr = fake_bo.FakeTransaction()
    _builtins_module().transaction = tr
    return tr

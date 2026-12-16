# -*- coding: utf-8 -*-
"""Demonstrates advanced reconciliation features.

This script showcases several ways to configure and use the reconciliation
feature of the import framework:
    1.  Deactivating by setting the status.
    2.  Closing records and remembering their previous status.

How a record is deactivated depends on the project, so every reconciler
overrides deactivate_record().
    3.  Running an import without any reconciliation.
    4.  Reconciling multiple BO types in a single run.
"""

import traceback

# Framework components
from stage_importer_framework import (
    ImportOrchestrator,
    MappingProcessorFactory,
    StagingRepository,
    ReconciliationBaseline,
    Reconciler,
    MappingProcessor,
    PlainField,
    log_
)

# ==============================================================================
# 1. CONCRETE PROCESSORS
# ==============================================================================

class SystemProcessor(MappingProcessor):
    """A simple processor for Systems."""
    xSourcePk = PlainField(source_field="PK", match_key=True)
    systemname = PlainField(source_field="CI_NR")
    name = PlainField(source_field="NAME")

    class Meta:
        target_bo_name = "System"

class ComponentProcessor(MappingProcessor):
    """A simple processor for Components."""
    xSourcePk = PlainField(source_field="PK", match_key=True)
    ident = PlainField(source_field="CI_NR")
    name = PlainField(source_field="NAME")

    class Meta:
        target_bo_name = "Component"

# ==============================================================================
# 2. CONCRETE RECONCILERS
# ==============================================================================

class StatusReconciler(Reconciler):
    """Deactivates records by setting their status to 'INACTIVE'.

    The baseline must select by the status (``status == 'ACTIVE'``), so that
    a deactivated record is not in the baseline of the next run.
    """
    def deactivate_record(self, transaction, record_to_deactivate):
        record_to_deactivate.getBOField("status").setValue("INACTIVE")
        log_("Deactivated '%s'" % record_to_deactivate.getBOField("name").getValue(), VM.LOG_INFO, record_to_deactivate)

class ClosingReconciler(Reconciler):
    """Closes records and remembers the status they had before.

    The baseline selects 'ACTIVE' records, a closed record is not in the
    baseline of the next run.
    """
    def deactivate_record(self, transaction, record_to_deactivate):
        status = record_to_deactivate.getBOField("status")
        record_to_deactivate.getBOField("statusBeforeClose").setValue(status.getValue())
        status.setValue("CLOSED")
        log_("Closed '%s'" % record_to_deactivate.getBOField("name").getValue(), VM.LOG_INFO, record_to_deactivate)

# ==============================================================================
# 3. MAIN EXECUTION BLOCK
# ==============================================================================

if __name__ == "__main__":
    # This block demonstrates four different scenarios for using the
    # reconciliation functionality.
    try:
        # --- SCENARIO 1: Standard Reconciliation ---
        log_("===== SCENARIO 1: DEACTIVATE BY STATUS =====", VM.LOG_INFO)
        system_factory = MappingProcessorFactory(
            repository=StagingRepository("StagingSystem"),
            default_processor_class=SystemProcessor,
        )
        system_baseline = ReconciliationBaseline("System", "status == 'ACTIVE'")
        system_reconciler = StatusReconciler(system_baseline)

        orchestrator1 = ImportOrchestrator(
            factories=[system_factory],
            reconcilers=[system_reconciler]
        )
        orchestrator1.run()

        # --- SCENARIO 2: Custom Reconciliation ---
        log_("===== SCENARIO 2: CLOSE AND REMEMBER THE STATUS =====", VM.LOG_INFO)
        component_factory = MappingProcessorFactory(
            repository=StagingRepository("StagingComponent"),
            default_processor_class=ComponentProcessor,
        )
        component_baseline = ReconciliationBaseline("Component", "status == 'ACTIVE'")
        component_reconciler = ClosingReconciler(component_baseline)

        orchestrator2 = ImportOrchestrator(
            factories=[component_factory],
            reconcilers=[component_reconciler]
        )
        orchestrator2.run()

        # --- SCENARIO 3: No Reconciliation ---
        log_("===== SCENARIO 3: NO RECONCILIATION =====", VM.LOG_INFO)
        orchestrator3 = ImportOrchestrator(
            factories=[system_factory]
            # No reconcilers are passed to the orchestrator
        )
        orchestrator3.run()

        # --- SCENARIO 4: Multi-Type Reconciliation in One Run ---
        log_("===== SCENARIO 4: MULTI-TYPE RECONCILIATION =====", VM.LOG_INFO)
        orchestrator4 = ImportOrchestrator(
            factories=[system_factory, component_factory],
            reconcilers=[system_reconciler, component_reconciler]
        )
        orchestrator4.run()

    except Exception as e:
        log_("A critical error occurred during the reconciliation examples: %s" % e, VM.LOG_ERROR)
        traceback.print_exc()
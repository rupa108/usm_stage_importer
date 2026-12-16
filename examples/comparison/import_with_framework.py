# -*- coding: utf-8 -*-
"""Server import written with the framework.

Same task as import_with_boa.py (see docs/comparison_with_boa.md):

1. For every staging record of source CMDB find the Server by serialNo,
   create it if it does not exist.
2. Write the trimmed name; a record without a name is rejected and must not
   leave a half-created server behind.
3. Link the SystemType by name, create it if it does not exist (only once,
   even if several records of this run bring the same new type).
4. Set status ACTIVE on new servers only.
5. Write the result back to the staging record (importStatus, importMessage).
6. Commit every 500 records.
7. Deactivate active servers that were not delivered, but not those whose
   record failed.
"""

from stage_importer_framework import (
    MappingProcessor, MappingProcessorFactory, StagingRepository,
    ImportOrchestrator, Reconciler, ReconciliationBaseline,
    PlainField, StaticField, RelationField, FromSource,
    ValidationError, undefined, set_log_domain, log_, LOG_INFO,
)

set_log_domain("SERVER_IMPORT")


def required_name(context, value):
    name = (value or u"").strip()
    if not name:
        raise ValidationError("NAME is empty")
    return name


def only_on_create(context, value):
    return value if context.is_create else undefined


class ServerProcessor(MappingProcessor):
    __processing_order__ = ("serialNo", "name", "systemType", "status")

    serialNo = PlainField(source_field="SERIAL", match_key=True)
    name = PlainField(source_field="NAME", processor_func=required_name)
    systemType = RelationField(
        source_field="TYPE",
        target_bo_name="SystemType",
        target_lookup_field="name",
        on_not_found_create={"name": FromSource("TYPE")},
    )
    status = StaticField("ACTIVE", processor_func=only_on_create)

    class Meta:
        target_bo_name = "Server"


class ServerFactory(MappingProcessorFactory):
    def on_record_processed(self, tr, record, result):
        record.getBOField("importStatus").setValue("DONE")
        record.getBOField("importMessage").setValue(None)

    def on_record_failed(self, tr, record, exc):
        record.getBOField("importStatus").setValue("ERROR")
        record.getBOField("importMessage").setValue(unicode(exc)[:255])


class ServerReconciler(Reconciler):
    """Deactivates servers that were not delivered."""
    def deactivate_record(self, tr, bo):
        bo.getBOField("status").setValue("INACTIVE")


def main():
    factory = ServerFactory(
        repository=StagingRepository("XStageServer", "source == 'CMDB'"),
        default_processor_class=ServerProcessor,
    )
    reconciler = ServerReconciler(ReconciliationBaseline("Server", "status == 'ACTIVE'"))
    orchestrator = ImportOrchestrator(factories=[factory], reconcilers=[reconciler], tr=transaction)
    orchestrator.run(chunk_size=500)
    log_("Server import: %s, deactivated: %d" % (factory.get_summary(), reconciler.deactivated_count), LOG_INFO)


main()

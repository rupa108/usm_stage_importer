# -*- coding: utf-8 -*-
"""Demonstrates advanced processor features.

This script showcases several advanced capabilities of the MappingProcessor,
including:
    1.  Using `pre_process` and `post_process` hooks for custom logic that
        runs before and after the declarative mapping.
    2.  Using a `processor_func` to transform data in a `PlainField`.
    3.  Using `on_not_found_create` with all `ValueSource` types in a
        `RelationField` to implement find-or-create logic for related objects.
    4.  Rules that select a specialized processor (a subclass) per record.
"""

import traceback

# Framework components
from stage_importer_framework import (
    ImportOrchestrator,
    MappingProcessorFactory,
    StagingRepository,
    MappingProcessor,
    PlainField,
    RelationField,
    Static,
    FromSource,
    FromAnywhere,
    ProcessingContext,
    log_
)

# ==============================================================================
# 1. CUSTOM FUNCTIONS FOR ADVANCED MAPPING
# ==============================================================================

def format_serial_number(context, value):
    """A custom processor function to format a serial number.

    Args:
        context (ProcessingContext): The context object, providing access to
            the source and target business objects.
        value (str): The original value from the source field.

    Returns:
        str: The transformed value, or None.
    """
    log_("Executing processor_func 'format_serial_number'", VM.LOG_DEBUG, context.get_source())
    if value:
        return "SN-%s" % value.upper()
    return None

def get_location_name(context, _value):
    """A custom function for FromAnywhere to derive a location name.

    Args:
        context (ProcessingContext): The context object.
        _value: Always None; FromAnywhere calls the function as func(context, None).

    Returns:
        str: A derived location name based on the site code.
    """
    source_bo = context.get_source()
    site_code = source_bo.getBOField("SITE_CODE").getValue()
    if site_code == "BER":
        return "Berlin"
    elif site_code == "NYC":
        return "New York City"
    return "Default Location"

# ==============================================================================
# 2. CONCRETE PROCESSOR WITH ADVANCED FEATURES
# ==============================================================================

class AdvancedSystemProcessor(MappingProcessor):
    """A processor demonstrating advanced mapping and lifecycle hooks.

    Attributes:
        systemname (PlainField): A direct mapping for the system name.
        serialnumber (PlainField): A mapping that uses a `processor_func` to
            transform the value.
        location (RelationField): A mapping for a related object that uses
            `on_not_found_create` to create the related object if it does not
            already exist.
    """
    __processing_order__ = ('xForeignId', 'systemname', 'serialnumber', 'location')

    xForeignId = PlainField(source_field="PK", match_key=True)
    systemname = PlainField(source_field="NAME")
    serialnumber = PlainField(source_field="SERIAL", processor_func=format_serial_number)
    location = RelationField(
        source_field="LOCATION_ID",
        target_bo_name="Location",
        target_lookup_field="locationId",
        # The lookup attribute must be set as well, or the next lookup does not
        # find the new object and creates it again.
        on_not_found_create={
            'locationId': FromSource("LOCATION_ID"),
            'name': FromAnywhere(get_location_name),
            'siteCode': FromSource("SITE_CODE"),
            'isDefault': Static(True)
        }
    )

    class Meta:
        target_bo_name = "System"

    def pre_process(self):
        """Sets the description, with a default, before the fields are mapped."""
        log_("Executing pre_process for: %s" % self.source.getBOField("NAME").getValue(), VM.LOG_INFO, self.source)
        description = self.source.getBOField("DESCRIPTION").getValue() or "No description provided."
        self.target.getBOField("description").setValue(description)

    def post_process(self):
        """Appends a note to the description after all mappings are applied."""
        log_("Executing post_process for: %s" % self.target.getBOField("name").getValue(), VM.LOG_INFO, self.target)
        current_desc = self.target.getBOField("description").getValue()
        self.target.getBOField("description").setValue(current_desc + " [Processed by framework]")

# ==============================================================================
# 3. SPECIALIZED PROCESSORS SELECTED BY RULES
# ==============================================================================

class VirtualSystemProcessor(AdvancedSystemProcessor):
    """Virtual systems go to their own target type.

    A subclass with its own `class Meta` does not inherit the parent's Meta
    options, so `target_bo_name` is defined here. The inherited fields are
    mapped as well, followed by the new one.
    """
    hypervisor = PlainField(source_field="HYPERVISOR")

    class Meta:
        target_bo_name = "VirtualSystem"


class PhysicalSystemProcessor(AdvancedSystemProcessor):
    """Physical systems: same target type as the parent (no own Meta), one more field."""
    rack = PlainField(source_field="RACK")


def match_virtual(source_record):
    """Selects VirtualSystemProcessor for virtual systems."""
    return source_record.getBOField("SYSTEM_TYPE").getValue() == "VIRTUAL"

def match_physical(source_record):
    """Selects PhysicalSystemProcessor for physical systems."""
    return source_record.getBOField("SYSTEM_TYPE").getValue() == "PHYSICAL"

# ==============================================================================
# 4. MAIN EXECUTION BLOCK
# ==============================================================================


if __name__ == "__main__":
    try:
        factory = MappingProcessorFactory(
            repository=StagingRepository("StagingAdvancedSystems"),
            # Records of any other SYSTEM_TYPE use the default processor.
            default_processor_class=AdvancedSystemProcessor,
            rules=((match_virtual, VirtualSystemProcessor), (match_physical, PhysicalSystemProcessor))
        )

        orchestrator = ImportOrchestrator(factories=[factory])
        orchestrator.run()

    except Exception as e:
        log_("A critical error occurred during the advanced processor example: %s" % e, VM.LOG_ERROR)
        traceback.print_exc()
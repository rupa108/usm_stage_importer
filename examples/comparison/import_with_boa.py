# -*- coding: utf-8 -*-
"""Server import written directly with BOA, without the framework.

Same task as import_with_framework.py (see docs/comparison_with_boa.md):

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

The script is written with care, not as a straw man: every comment marked
"PITFALL" is something the author has to know to get it right.
"""

from vm.tools.boa import init

init(globals(), "XStageServer, Server, SystemType")

COMMIT_EVERY = 500
fp = VM.getFunctionProvider()


class RecordError(Exception):
    pass


def equals(attr, value):
    # PITFALL: BOA keyword queries such as Server.findFirst(serialNo=serial)
    # compare with `like` as soon as the value contains '%' or '_'.
    # Build the condition ourselves, with a correctly escaped literal.
    return "%s == %s" % (attr, fp.getAsQueryLiteral(value))


def import_servers():
    # PITFALL: find() queries the database. findFirst(_with_new=True) also
    # searches the objects created in this transaction, but scans all of them
    # on every call, which gets slower the longer the run. So remember what
    # this run created or found, until the next commit.
    servers = {}        # serialNo -> Server
    system_types = {}   # name -> SystemType
    touched = set()     # monikers of servers the reconciliation must keep
    processed = failed = 0

    for row in XStageServer.createIterator("source == 'CMDB'"):
        server, created = None, False
        try:
            serial = row.SERIAL
            if not serial:
                raise RecordError("SERIAL is empty")
            # PITFALL: validate before creating anything, otherwise a rejected
            # record leaves a new, half-filled server behind.
            name = (row.NAME or u"").strip()
            if not name:
                raise RecordError("NAME is empty")

            server = servers.get(serial)
            if server is None:
                server = Server.findFirst(equals("serialNo", serial))
            if server is None:
                server = Server.create(serialNo=serial, status="ACTIVE")
                created = True
            servers[serial] = server

            server.name = name
            server.systemType = get_or_create_system_type(row.TYPE, system_types)

            row.importStatus = "DONE"
            row.importMessage = None
            touched.add(server.getMoniker())
            processed += 1
        except Exception, e:
            failed += 1
            if server is not None and created:
                # PITFALL: no rollback per record in USM (the transaction is
                # unusable afterwards); remove what this record created.
                server.remove()
                del servers[serial]
            elif server is not None:
                # PITFALL: a failed record must not get its server deactivated.
                touched.add(server.getMoniker())
            row.importStatus = "ERROR"
            row.importMessage = unicode(e)[:255]
            VM.logMessage("Server import: record %s failed: %s" % (row.getMoniker(), e), VM.LOG_WARN)

        if (processed + failed) % COMMIT_EVERY == 0:
            transaction.doCommitResume()
            # PITFALL: after the commit find() sees the new objects; whether the
            # remembered objects are still safe to use is not documented.
            servers.clear()
            system_types.clear()

    transaction.doCommitResume()
    deactivated = deactivate_missing_servers(touched)
    VM.logMessage("Server import: %d processed, %d failed, %d deactivated"
                  % (processed, failed, deactivated), VM.LOG_INFO)


def get_or_create_system_type(type_name, system_types):
    if not type_name:
        return None
    system_type = system_types.get(type_name)
    if system_type is None:
        system_type = SystemType.findFirst(equals("name", type_name))
    if system_type is None:
        system_type = SystemType.create(name=type_name)
    system_types[type_name] = system_type
    return system_type


def deactivate_missing_servers(touched):
    # PITFALL: only reached if the loop above finished; an aborted import must
    # not deactivate anything.
    deactivated = 0
    for server in Server.createIterator("status == 'ACTIVE'", commitedAfter=COMMIT_EVERY):
        if server.getMoniker() not in touched:
            server.status = "INACTIVE"
            deactivated += 1
    return deactivated


import_servers()

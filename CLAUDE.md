# CLAUDE.md

Guidance for AI coding assistants working in this repository. For what the framework does and how to use it, read `README.md` and `docs/`.

## Runtime

* The framework runs inside USM workflow scripts: **Jython 2.7**. No f-strings, no type hints, no `nonlocal`, no `print(..., end=)`, no Python 3 only stdlib. Format strings with `%`.
* `stage_importer_framework.py` is a single module without dependencies outside USM. Keep it that way: no new modules, no third-party packages.
* `VM` and `transaction` are builtins in USM. In tests `VM` is injected by `run_tests.py` (`install_fake_vm_builtin`).
* If a skill for USM workflow scripting (USM API `de.usu.s3.api`, OQL query syntax) is available, use it to check API calls and queries. Do not invent API methods.

## Tests

* Run: `jython run_tests.py` in the repository root (Python 2.7 works as well; Jython is closer to USM).
* Tests must catch real misbehaviour of the framework: error policy, `ValidationError` handling, prefetch correctness, counters, commits. Write behaviour tests against the fakes in `tests/lib` (`FakeVMApi`, `FakeBOType`) and assert on the resulting objects and counters. No tests that only check mock wiring.
* Verify a new test with a deliberate fault in the framework (mutation check) and say what the test catches.
* The fakes are not USM. Behaviour that only the real system shows (transactions, commits, database collation) is not proven by a green test; list it under "Open questions" in `TODO.md` instead.

## Documentation

* `README.md` and `docs/*.md` are for script implementers: how to use the framework. Style: `docs/mapping_processor.md` (numbered sections, **Arguments:** lists, tables, short examples, `> **Note:**` hints).
* Bugs, known errors, limitations, planned changes and open questions go into `TODO.md`, never into the user docs.
* `docs/design/` holds internal design notes and measurements.
* Check every documented statement against the code.
* Everything in the repository is in English.

## Public repository

The repository is public. Never put anything from client projects into files or commit messages: project or import names, BO types, attribute or processor names, domain terms. Describe measurements and workloads neutrally ("a production-like import", "a detail relation"). Examples use generic types (`Server`, `SystemType`).

## Design decisions

Do not reopen these without being asked:

* **No rollback per record.** In USM a transaction is unusable after `doRollBack`. `ValidationError` is handled by computing all values first (`map_value`), writing them afterwards (`set_target_value`) and calling `remove()` on a newly created target. Do not propose sync point rollback.
* **No USM validation in the import.** Do not build `ApiBObject.validate(...)`, `validate4First()` or `ApiBOField.checkValueConstraints()` into the framework.
* **Target information belongs in the processors** (`Meta.target_bo_name`, match key fields). Factory-level `target_bo_name`/`source_key`/`target_key` and the factory class attributes of `RelationProcessorFactoryBase` are deprecated. Do not build on them and do not fix their edge cases; they are listed as known errors in `TODO.md`.
* **Deactivation is project-specific.** `Reconciler.deactivate_record` must be overridden; the framework ships no default deactivation. Helpers such as date calculation, `validto` handling or mutexes belong to the projects' own libraries, not to the framework.

#!/usr/bin/env python3
"""Protocol schema and semantic validation tests."""

from __future__ import annotations

import copy
import importlib.util
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import urljoin
from pathlib import Path

import yaml

from tests.protocol_test_bundle import create_protocol_test_bundle


REPO_ROOT = Path(__file__).resolve().parents[1]
VALIDATOR_PATH = REPO_ROOT / "scripts" / "validate_protocol_schema.py"
SPEC = importlib.util.spec_from_file_location("veriloggym_protocol_validator", VALIDATOR_PATH)
if SPEC is None or SPEC.loader is None:
    raise RuntimeError(f"could not import validator: {VALIDATOR_PATH}")
VALIDATOR = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VALIDATOR)


class ProtocolSchemaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._test_bundle = tempfile.TemporaryDirectory(
            prefix="veriloggym-protocol-test-bundle."
        )
        cls.test_data_dir = create_protocol_test_bundle(Path(cls._test_bundle.name))

    @classmethod
    def tearDownClass(cls) -> None:
        cls._test_bundle.cleanup()

    def load(self, filename: str):
        return VALIDATOR._load_document(self.test_data_dir / filename)

    def assert_valid(self, kind: str, document) -> None:
        VALIDATOR.validate_document(kind, document)

    def assert_invalid(self, kind: str, document, message: str) -> None:
        with self.assertRaisesRegex(VALIDATOR.ProtocolValidationError, message):
            VALIDATOR.validate_document(kind, document)

    def test_content_cache_reads_changes_even_when_size_and_mtime_match(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'input.yaml'
            path.write_text('value: 1\n')
            original = path.stat()
            self.assertEqual(VALIDATOR._load_document(path), {'value': 1})
            path.write_text('value: 2\n')
            os.utime(path, ns=(original.st_atime_ns, original.st_mtime_ns))
            self.assertEqual(VALIDATOR._load_document(path), {'value': 2})

    def test_parsed_cache_never_shares_mutable_documents(self):
        text = 'nested:\n  values: [1, 2]\n'
        first = VALIDATOR._parse_text(text)
        first['nested']['values'].append(3)
        self.assertEqual(VALIDATOR._parse_text(text), {'nested': {'values': [1, 2]}})
        for text, json_format in [('key: 1\nkey: 2\n', False), ('{"key":1,"key":2}', True)]:
            with self.subTest(text=text), self.assertRaises(VALIDATOR.ProtocolValidationError):
                VALIDATOR._parse_text(text, json_format)

    def test_validation_cache_is_content_keyed_including_runtime_documents(self):
        VALIDATOR._validated_document_content.cache_clear()
        document = self.load('instance.yaml')
        original = VALIDATOR._validate_document_uncached
        with patch.object(VALIDATOR, '_validate_document_uncached', wraps=original) as check:
            self.assert_valid('instance', document)
            self.assert_valid('instance', copy.deepcopy(document))
            self.assertEqual(check.call_count, 1)
            document['schema_version'] = 999
            with self.assertRaises(VALIDATOR.ProtocolValidationError):
                self.assert_valid('instance', document)
            self.assertEqual(check.call_count, 2)
        record = self.load('record.yaml')
        VALIDATOR._validated_document_content.cache_clear()
        with patch.object(VALIDATOR, '_validate_document_uncached', wraps=original) as check:
            self.assert_valid('record', record)
            self.assert_valid('record', record)
            self.assertEqual(check.call_count, 1)
            record['schema_version'] = 999
            with self.assertRaises(VALIDATOR.ProtocolValidationError):
                self.assert_valid('record', record)
            self.assertEqual(check.call_count, 2)

    def test_typed_reads_reuse_checked_content_not_file_identity_or_mutable_values(self):
        source = self.test_data_dir / 'record.yaml'
        VALIDATOR._parsed_content.cache_clear()
        original = VALIDATOR._validate_document_uncached
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'record.yaml'
            path.write_bytes(source.read_bytes())
            with patch.object(VALIDATOR, '_validate_document_uncached', wraps=original) as check:
                first, digest = VALIDATOR.read_document(path, 'record')
                first['schema_version'] = 999
                second, same = VALIDATOR.read_document(path, 'record', expected_sha256=digest)
                self.assertEqual(same, digest)
                self.assertEqual(second['schema_version'], 1)
                self.assertEqual(check.call_count, 1)
                with self.assertRaises(VALIDATOR.ProtocolValidationError):
                    VALIDATOR.read_document(path, 'workspace')
                self.assertEqual(check.call_count, 2)
                before = path.stat()
                path.write_text(path.read_text().replace('schema_version: 1', 'schema_version: 9'))
                os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
                with self.assertRaisesRegex(VALIDATOR.ProtocolValidationError, 'hash mismatch'):
                    VALIDATOR.read_document(path, 'record', expected_sha256=digest)
                with self.assertRaises(VALIDATOR.ProtocolValidationError):
                    VALIDATOR.read_document(path, 'record')
                self.assertEqual(check.call_count, 3)

    def test_typed_parser_still_rejects_non_json_yaml_values(self):
        for text in ('value: .nan\n', 'value: .inf\n', '1: value\n'):
            with self.subTest(text=text), self.assertRaises(VALIDATOR.ProtocolValidationError):
                VALIDATOR._parse_text(text, kind='record')

    def test_required_schema_formats_are_active_not_silently_ignored(self):
        VALIDATOR._ensure_schema_types()
        checker = VALIDATOR.FormatChecker()
        for name, valid, invalid in (
                ('date-time', '2026-09-30T09:00:00Z', 'not-a-timestamp'),
                ('uri', 'https://example.org/a', 'not a URI with spaces')):
            with self.subTest(format=name):
                self.assertIn(name, checker.checkers)
                self.assertTrue(checker.conforms(valid, name))
                self.assertFalse(checker.conforms(invalid, name))

    def test_missing_format_dependency_fails_with_install_instruction(self):
        import subprocess
        import sys
        for name in ('date-time', 'uri'):
            code = (
                'import jsonschema; '
                f'jsonschema.FormatChecker.checkers.pop({name!r}, None); '
                'from veriloggym._runtime import validate_protocol_schema as p; p._ensure_schema_types()'
            )
            result = subprocess.run([sys.executable, '-c', code], cwd=REPO_ROOT,
                capture_output=True, text=True, timeout=20)
            with self.subTest(format=name):
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('Missing required format checks: '+name, result.stderr)
                self.assertIn('pip install -e .', result.stderr)

    def test_all_schema_files_are_valid_draft_2020_12(self) -> None:
        schema_ids = []
        def unique_keys(pairs):
            document = {}
            for key, value in pairs:
                self.assertNotIn(key, document, f'duplicate schema key: {key}')
                document[key] = value
            return document
        for path in sorted((REPO_ROOT / "protocol" / "schemas").rglob("*.schema.json")):
            with path.open(encoding="utf-8") as stream:
                schema = json.load(stream, object_pairs_hook=unique_keys)
            VALIDATOR.Draft202012Validator.check_schema(schema)
            schema_ids.append(schema["$id"])
        self.assertEqual(len(schema_ids), len(set(schema_ids)))

    def test_all_registered_kinds_resolve_local_schema_references(self) -> None:
        for kind in VALIDATOR.SCHEMA_FILES:
            with self.subTest(kind=kind):
                VALIDATOR._schema_validator(kind)

        # Resolve fragments too, including unused definitions: checking the
        # resource ID alone would miss a stale pointer left by consolidation.
        def check_references(value, base):
            if isinstance(value, dict):
                base = urljoin(base, value.get("$id", ""))
                for keyword in ("$ref", "$dynamicRef"):
                    if keyword in value:
                        with self.subTest(reference=urljoin(base, value[keyword])):
                            VALIDATOR.SCHEMA_REGISTRY.resolver(base_uri=base).lookup(value[keyword])
                for child in value.values():
                    check_references(child, base)
            elif isinstance(value, list):
                for child in value:
                    check_references(child, base)
        for schema in VALIDATOR.SCHEMAS.values():
            check_references(schema, schema["$id"])

    def test_compound_libraries_require_a_document_selection(self) -> None:
        # Passing a library file to an external validator must not silently
        # accept arbitrary documents just because it only contains definitions.
        for name in ("extensions/feedback/feedback.schema.json", "governance/qualification.schema.json"):
            schema = json.loads((REPO_ROOT / "protocol/schemas" / name).read_text())
            validator = VALIDATOR.Draft202012Validator(schema, registry=VALIDATOR.SCHEMA_REGISTRY)
            for document in ({}, {"schema_version": 1}, self.load("qualification-result.yaml")):
                with self.subTest(library=name, document=document):
                    self.assertFalse(validator.is_valid(document))

    def test_shared_configuration_fields_keep_both_contracts_strict(self) -> None:
        for kind in ("configuration", "resolved-configuration"):
            document = self.load(kind + "-synthesis.yaml")
            document.update(
                operation="implementation",
                secret_refs=[{"name": "eda-license", "provider_ref": "tool-license"}],
                observation_targets=[{"observation_id": "area", "target": 10,
                                      "target_relation": "at-most", "unit": "um^2"}],
                accepted_artifact_inputs=[{"configuration_id": "synthesis",
                                            "configuration_sha256": "1" * 64,
                                            "artifact_type": "netlist"}],
            )
            VALIDATOR._validate_json_schema(kind, document)
            invalid_fields = [
                ("secret_refs", [{"name": "eda-license", "provider_ref": "invalid/name"}]),
                ("secret_refs", document["secret_refs"] * 2),
                ("observation_targets", [{**document["observation_targets"][0], "target": "10"}]),
                ("observation_targets", [{**document["observation_targets"][0], "extra": 1}]),
                ("accepted_artifact_inputs", []),
                ("accepted_artifact_inputs", [{**document["accepted_artifact_inputs"][0],
                                                 "configuration_sha256": "invalid"}]),
            ]
            for field, value in invalid_fields:
                with self.subTest(kind=kind, field=field, value=value):
                    invalid = {**document, field: value}
                    with self.assertRaises(VALIDATOR.ProtocolValidationError):
                        VALIDATOR._validate_json_schema(kind, invalid)

    def test_folded_contracts_keep_original_uri_and_shape_checks(self) -> None:
        instance = self.load("instance.yaml")["instance_id"]
        configuration = self.load("configuration-synthesis.yaml")
        source = dict(reference=dict(id="base", path="definitions/base.yaml", sha256="0" * 64),
                      text="configuration")
        inheritance = dict(sources=[source, source], field_sources={"/operation": 1})
        cases = [
            ("trajectory-handle",
             dict(schema_version=1, work_id="work", terminal_record_id=None,
                  instance_id=instance, definition_sha256="a" * 64),
             dict(definition_sha256="invalid")),
            ("configuration-bundle",
             dict(schema_version=1, configuration=configuration, inheritance=inheritance),
             dict(configuration={**configuration, "extends": source["reference"]})),
            ("dataset-eda-config",
             dict(schema_version=1, instances={instance: {"synthesis": {"registered": "flow"}}}),
             dict(instances={instance: {"synthesis": {"registered": "flow", "file": "flow.yaml"}}})),
            ("dependency-override",
             dict(schema_version=1, eda_scope=["rtl-simulation", "synthesis"], edges=[
                 dict(upstream="rtl-simulation", downstream="synthesis", condition="success")]),
             dict(edges=[dict(upstream="rtl-simulation", downstream="synthesis", condition="artifact")])),
        ]
        for kind, valid, changes in cases:
            with self.subTest(kind=kind):
                direct = VALIDATOR._schema_validator(kind)
                legacy = VALIDATOR.Draft202012Validator(
                    {"$ref": "https://veriloggym.org/protocol/schemas/" + kind + ".schema.json"},
                    registry=VALIDATOR.SCHEMA_REGISTRY,
                )
                for validator in (direct, legacy):
                    self.assertFalse(list(validator.iter_errors(valid)))
                    self.assertTrue(list(validator.iter_errors({**valid, **changes})))

    def test_embedded_dataset_snapshot_resolves_original_nested_fragments(self) -> None:
        VALIDATOR._schema_validator("dataset-eda-config")
        instance = self.load("instance.yaml")["instance_id"]
        snapshot = dict(source_sha256="a" * 64, instances={instance: {
            "synthesis": {"content": "configuration", "sha256": "b" * 64},
            "rtl-simulation": {"registered": "flow"},
        }})
        validator = VALIDATOR.Draft202012Validator(
            {"$ref": "https://veriloggym.org/protocol/schemas/dataset-eda-config.schema.json#/$defs/snapshot"},
            registry=VALIDATOR.SCHEMA_REGISTRY,
        )
        self.assertFalse(list(validator.iter_errors(snapshot)))
        snapshot["instances"][instance]["synthesis"]["sha256"] = "invalid"
        self.assertTrue(list(validator.iter_errors(snapshot)))

    def test_grouped_public_feedback_keeps_its_visibility_boundary(self) -> None:
        document = dict(schema_version=1, feedback_id="feedback-" + "a" * 24,
                        request_id="request", work_id="work", record_id="record",
                        eda_run_id="run", round_index=1, created_at="2026-09-18T00:00:00Z",
                        score=0.5, text="Public outcome")
        VALIDATOR._validate_json_schema("public-feedback", document)
        for field, value in (("artifacts", []), ("environment", {}), ("source_path", "private/log"),
                             ("score", -1), ("text", ""),
                             ("bundle", {"sha256": "a" * 64, "file_count": 0})):
            with self.subTest(field=field), self.assertRaises(VALIDATOR.ProtocolValidationError):
                VALIDATOR._validate_json_schema("public-feedback", {**document, field: value})
        # Selecting a library member must not accept another member's document.
        for kind in ("feedback-history", "feedback-composition", "feedback-bundle"):
            with self.subTest(kind=kind), self.assertRaises(VALIDATOR.ProtocolValidationError):
                VALIDATOR._validate_json_schema(kind, document)

    def test_grouped_qualification_still_requires_certificate_evidence(self) -> None:
        document = self.load("qualification-result.yaml")
        self.assert_valid("qualification-result", document)
        for field in ("key", "facets", "evidence"):
            invalid = copy.deepcopy(document)
            del invalid[field]
            with self.subTest(field=field), self.assertRaises(VALIDATOR.ProtocolValidationError):
                self.assert_valid("qualification-result", invalid)
        with self.assertRaises(VALIDATOR.ProtocolValidationError):
            self.assert_valid("agent-view-audit", document)

    def test_complete_generated_protocol_bundle(self) -> None:
        examples = {
            "instance": ["instance.yaml"],
            "agent-interface": ["agent-interface.yaml"],
            "source-bindings": ["source-bindings.yaml"],
            "evaluation-policy": ["evaluation.yaml"],
            "provenance": ["provenance.yaml"],
            "definition-dependency-manifest": ["definition-dependencies.yaml"],
            "configuration": [
                "configuration-rtl-simulation.yaml",
                "configuration-synthesis.yaml",
            ],
            "evaluation-plan": ["evaluation-plan.yaml"],
            "resolved-evaluation-plan": ["resolved-evaluation-plan.yaml"],
            "workspace": ["workspace.yaml"],
            "record": ["record.yaml"],
            "candidate-validation": ["candidate-validation.yaml"],
            "resolved-configuration": [
                "resolved-configuration-rtl-simulation.yaml",
                "resolved-configuration-synthesis.yaml",
            ],
            "retention-policy": ["retention-policy.yaml"],
            "execution": [
                "execution-rtl-simulation.yaml",
                "execution-synthesis.yaml",
            ],
            "operation-feedback": [
                "operation-feedback-rtl-simulation.yaml",
                "operation-feedback-synthesis.yaml",
            ],
            "scope-feedback": ["scope-feedback.yaml"],
            "qualification-result": ["qualification-result.yaml"],
            "dataset-batch": ["dataset-batch.yaml"],
            "batch-feedback": ["batch-feedback.yaml"],
        }
        for kind, filenames in examples.items():
            for filename in filenames:
                with self.subTest(kind=kind, filename=filename):
                    self.assert_valid(kind, self.load(filename))
        VALIDATOR.validate_eda_run_log(self.test_data_dir / "runs.tsv")

    def test_batch_feedback_distinguishes_uncreated_workspace_from_empty_success(self) -> None:
        document = self.load("batch-feedback.yaml")
        item = document["items"][0]
        item.update(work_id=None, rounds=[], score=0, text="Infrastructure error: workspace unavailable")
        self.assert_invalid("batch-feedback", document, "requires Workspace")
        item["error"] = {
            "failure_kind": "infrastructure_error", "phase": "workspace-create",
            "exception_type": "OSError", "text": item["text"],
            "record_id": None, "round_index": None,
        }
        self.assert_valid("batch-feedback", document)
        item["score"] = 1
        self.assert_invalid("batch-feedback", document, "requires score=0")
        item["score"] = 0
        item["error"]["record_id"] = "fictional-record"
        self.assert_invalid("batch-feedback", document, "cannot claim Records")

    def test_agent_round_timeout_does_not_weaken_single_process_timeout(self):
        document = self.load('batch-feedback.yaml')
        row = document['items'][0]['rounds'][0]
        row.update(model_timed_out=True, model_exit_code=None)
        self.assert_invalid('batch-feedback', document, 'must use model_exit_code=124')
        row['model_invocation_source'] = 'agent-actions'
        self.assert_valid('batch-feedback', document)
        row['model_exit_code'] = 124
        self.assert_invalid('batch-feedback', document, 'no single model process exit code')

    def test_model_run_requires_observed_outcomes_and_sealed_hash(self) -> None:
        document = {
            "schema_version": 1, "work_id": "w", "record_id": "r", "context": None,
            "status": "running", "started_at": "2026-09-03T00:00:00Z",
            "finished_at": None, "exit_code": None, "timed_out": None,
            "end_reason": None, "candidate_state_sha256": None,
        }
        self.assert_valid("model-run", document)
        document["exit_code"] = 0
        self.assert_invalid("model-run", document, "observed result")
        document.update(status="exited", finished_at="2026-09-03T00:00:01Z", timed_out=False, end_reason="completed")
        self.assert_valid("model-run", document)
        document["status"] = "sealed"
        self.assert_invalid("model-run", document, "candidate hash")
        document["candidate_state_sha256"] = "1" * 64
        self.assert_valid("model-run", document)
        document["timed_out"] = True
        self.assert_invalid("model-run", document, "timeout result")

    def test_ascon_evidence_bundle(self) -> None:
        evidence_dir = self.test_data_dir / "evidence"
        context = VALIDATOR._load_document(evidence_dir / "identity.yaml")
        self.assert_valid("evidence-identity", context)
        VALIDATOR.validate_stage_table(evidence_dir / "stages.tsv")
        observations = VALIDATOR.validate_observation_table(
            evidence_dir / "observations.tsv"
        )
        VALIDATOR.validate_diagnostic_list(evidence_dir / "diagnostics.jsonl")
        manifest = VALIDATOR._load_document(evidence_dir / "artifacts.yaml")
        self.assert_valid("artifact-manifest", manifest)
        VALIDATOR.validate_evidence_bundle(evidence_dir)

        by_id = {entry["observation_id"]: entry for entry in observations}
        self.assertEqual(by_id["hold-wns"]["availability"], "available")
        self.assertEqual(by_id["hold-wns"]["value"], "0.00")
        self.assertEqual(by_id["total-power"]["availability"], "not-measured")
        self.assertEqual(by_id["total-power"]["value"], "-")

    def test_observation_table_distinguishes_zero_from_missing(self) -> None:
        source = (self.test_data_dir / "evidence" / "observations.tsv").read_text(
            encoding="utf-8"
        )
        lines = source.splitlines()
        header = lines[0].split("\t")
        total_power = lines[-1].split("\t")
        total_power[header.index("value_type")] = "number"
        total_power[header.index("value")] = "0"
        lines[-1] = "\t".join(total_power)
        with tempfile.TemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / "observations.tsv"
            path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError, "unavailable value must use -"
            ):
                VALIDATOR.validate_observation_table(path)

    def test_observation_target_requires_direction_and_respects_max(self) -> None:
        source = (self.test_data_dir / "evidence" / "observations.tsv").read_text(
            encoding="utf-8"
        )
        lines = source.splitlines()
        header = lines[0].split("\t")
        row = lines[1].split("\t")
        row[header.index("target_relation")] = "-"
        lines[1] = "\t".join(row)
        with tempfile.TemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / "observations.tsv"
            path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError,
                "target and target_relation",
            ):
                VALIDATOR.validate_observation_table(path)

        lines = source.splitlines()
        row = lines[1].split("\t")
        row[header.index("max")] = "1000"
        lines[1] = "\t".join(row)
        with tempfile.TemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / "observations.tsv"
            path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError, "value exceeds max"
            ):
                VALIDATOR.validate_observation_table(path)

    def test_configuration_observation_targets_are_unique(self) -> None:
        configuration = self.load("configuration-synthesis.yaml")
        configuration["observation_targets"].append(
            copy.deepcopy(configuration["observation_targets"][0])
        )
        self.assert_invalid(
            "configuration",
            configuration,
            "observation_targets contains duplicate observation_id",
        )

    def test_observation_dimensions_are_canonical_json(self) -> None:
        source = (self.test_data_dir / "evidence" / "observations.tsv").read_text(
            encoding="utf-8"
        )
        lines = source.splitlines()
        header = lines[0].split("\t")
        row = lines[1].split("\t")
        row[header.index("dimensions")] = (
            '{"threshold":"RVT","library":"ASAP7-NLDM","corner":"TT"}'
        )
        lines[1] = "\t".join(row)
        with tempfile.TemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / "observations.tsv"
            path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError, "canonical compact JSON"
            ):
                VALIDATOR.validate_observation_table(path)

    def test_final_artifact_manifest_owns_retention_state(self) -> None:
        manifest = VALIDATOR._load_document(
            self.test_data_dir / "evidence" / "artifacts.yaml"
        )
        netlist = next(
            entry
            for entry in manifest["artifacts"]
            if entry["artifact_id"] == "synthesis-netlist"
        )
        self.assertEqual(netlist["production_state"], "produced")
        self.assertEqual(netlist["retention_state"], "deleted")
        self.assertIsNotNone(netlist["sha256"])
        self.assert_valid("artifact-manifest", manifest)

        invalid = copy.deepcopy(manifest)
        invalid_netlist = next(
            entry
            for entry in invalid["artifacts"]
            if entry["artifact_id"] == "synthesis-netlist"
        )
        invalid_netlist["deletion"] = None
        self.assert_invalid("artifact-manifest", invalid, "not of type 'object'")

    def test_evidence_bundle_references_must_resolve(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            source = self.test_data_dir / "evidence"
            for filename in (
                "identity.yaml",
                "stages.tsv",
                "observations.tsv",
                "diagnostics.jsonl",
                "artifacts.yaml",
            ):
                (root / filename).write_bytes((source / filename).read_bytes())
            diagnostics = (root / "diagnostics.jsonl").read_text(encoding="utf-8")
            diagnostics = diagnostics.replace(
                '"id":"power-report"', '"id":"unknown-power-report"'
            )
            (root / "diagnostics.jsonl").write_text(diagnostics, encoding="utf-8")
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError,
                "references unknown artifact unknown-power-report",
            ):
                VALIDATOR.validate_evidence_bundle(root)

    def test_g2_catalogs_are_executable_protocol_documents(self) -> None:
        catalog_dir = REPO_ROOT / "protocol" / "catalogs"
        for kind, filename in (
            ("metric-catalog", "metrics.yaml"),
            ("unit-catalog", "units.yaml"),
            ("retention-catalog", "retention.yaml"),
        ):
            with self.subTest(kind=kind):
                self.assert_valid(kind, VALIDATOR._load_document(catalog_dir / filename))

    def test_unregistered_metric_requires_an_extension_namespace(self) -> None:
        source = (self.test_data_dir / "evidence" / "observations.tsv").read_text(
            encoding="utf-8"
        )
        lines = source.splitlines()
        header = lines[0].split("\t")
        row = lines[1].split("\t")
        row[header.index("metric_id")] = "unregistered.metric"
        lines[1] = "\t".join(row)
        with tempfile.TemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / "observations.tsv"
            path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError, "unregistered metric_id"
            ):
                VALIDATOR.validate_observation_table(path)

    def test_evidence_context_owns_fixed_dimensions(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            source = self.test_data_dir / "evidence"
            for filename in (
                "identity.yaml",
                "stages.tsv",
                "observations.tsv",
                "diagnostics.jsonl",
                "artifacts.yaml",
            ):
                (root / filename).write_bytes((source / filename).read_bytes())
            lines = (root / "observations.tsv").read_text(encoding="utf-8").splitlines()
            header = lines[0].split("\t")
            row = lines[1].split("\t")
            row[header.index("dimensions")] = '{"corner":"TT"}'
            lines[1] = "\t".join(row)
            (root / "observations.tsv").write_text(
                "\n".join(lines) + "\n", encoding="utf-8"
            )
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError, "repeats fixed dimensions: corner"
            ):
                VALIDATOR.validate_evidence_bundle(root)

    def test_comparable_metric_requires_catalog_context(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            source = self.test_data_dir / "evidence"
            for filename in (
                "identity.yaml",
                "stages.tsv",
                "observations.tsv",
                "diagnostics.jsonl",
                "artifacts.yaml",
            ):
                (root / filename).write_bytes((source / filename).read_bytes())
            context = yaml.safe_load((root / "identity.yaml").read_text(encoding="utf-8"))
            del context["fixed_dimensions"]["constraint-sha256"]
            (root / "identity.yaml").write_text(
                yaml.safe_dump(context, sort_keys=False), encoding="utf-8"
            )
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError,
                "is comparable but lacks dimensions: constraint-sha256",
            ):
                VALIDATOR.validate_evidence_bundle(root)

    def test_retention_aliases_normalize_and_conflicts_fail(self) -> None:
        normalized = VALIDATOR.resolve_retention_policy(
            {
                "keep-synthesis-report": True,
                "keep-synthesis-netlist": False,
            },
            include_defaults=False,
        )
        self.assertEqual(normalized["keep-compact-report"], True)
        self.assertEqual(normalized["keep-detailed-report"], True)
        self.assertEqual(normalized["keep-netlist"], False)

        with self.assertRaisesRegex(
            VALIDATOR.ProtocolValidationError, "retention assignments conflict"
        ):
            VALIDATOR.resolve_retention_policy(
                {
                    "keep-synthesis-report": True,
                    "keep-detailed-report": False,
                },
                include_defaults=False,
            )

    def test_ascon_simulation_and_synthesis_are_independent_nodes(self) -> None:
        plan = self.load("evaluation-plan.yaml")
        self.assertTrue(all('depends_on' not in node for node in plan['nodes']))
        self.assert_valid("evaluation-plan", plan)

    def test_exact_five_phase_a_scopes(self) -> None:
        plan = self.load("evaluation-plan.yaml")
        plan["nodes"].append(
            {
                "node_id": "implementation",
                "operation": "implementation",
                "configuration": "openroad-default",
            }
        )
        plan['configurations'].append({
                    "id": "openroad-default",
                    "path": "tests/test-data/openroad.yaml",
                    "sha256": "a" * 64,
                })
        plan["supported_scopes"] = [
            ["rtl-simulation"],
            ["synthesis"],
            ["rtl-simulation", "synthesis"],
            ["synthesis", "implementation"],
            ["rtl-simulation", "synthesis", "implementation"],
        ]
        self.assert_valid("evaluation-plan", plan)

        invalid = copy.deepcopy(plan)
        invalid["supported_scopes"].append(["rtl-simulation", "implementation"])
        self.assert_invalid("evaluation-plan", invalid, "implementation")

    def test_plan_rejects_duplicate_scope_sets_and_cycles(self) -> None:
        plan = self.load("evaluation-plan.yaml")
        plan["supported_scopes"].append(["synthesis", "rtl-simulation"])
        self.assert_invalid("evaluation-plan", plan, "duplicate Operation sets")

        cycle = self.load("evaluation-plan.yaml")
        cycle["nodes"][0]["depends_on"] = ["synthesis"]
        cycle["nodes"][1]["depends_on"] = ["rtl-simulation"]
        self.assert_invalid("evaluation-plan", cycle, "Additional properties")

    def test_scope_yaml_order_has_no_semantic_meaning(self) -> None:
        plan = self.load("evaluation-plan.yaml")
        plan["default_scope"] = ["synthesis", "rtl-simulation"]
        plan["supported_scopes"][2] = ["synthesis", "rtl-simulation"]
        self.assert_valid("evaluation-plan", plan)

    def test_resolved_plan_configuration_override_is_explicit_and_scoped(self) -> None:
        resolved = self.load("resolved-evaluation-plan.yaml")
        resolved["configuration_overrides"] = {"synthesis": "yosys-asap7"}
        resolved["nodes"][1]["configuration_origin"] = "instance-registered"
        self.assert_valid("resolved-evaluation-plan", resolved)

        outside = self.load("resolved-evaluation-plan.yaml")
        outside["configuration_overrides"] = {
            "implementation": "openroad-orfs-asap7"
        }
        self.assert_invalid(
            "resolved-evaluation-plan", outside, "outside eda_scope"
        )

        mismatch = self.load("resolved-evaluation-plan.yaml")
        mismatch["configuration_overrides"] = {"synthesis": "another-yosys"}
        self.assert_invalid(
            "resolved-evaluation-plan", mismatch, "disagrees with node"
        )

        custom = self.load("resolved-evaluation-plan.yaml")
        custom["configuration_overrides"] = {
            "rtl-simulation": "user-verilator-functional"
        }
        custom["nodes"][0]["configuration"] = {
            "id": "user-verilator-functional",
            "path": (
                "executions/plans/er-0001-b721/custom-configurations/"
                "rtl-simulation.yaml"
            ),
            "sha256": "a" * 64,
        }
        custom["nodes"][0]["configuration_origin"] = "user-supplied"
        self.assert_valid("resolved-evaluation-plan", custom)

        misplaced_custom = copy.deepcopy(custom)
        misplaced_custom["nodes"][0]["configuration"]["path"] = (
            "somewhere/else.yaml"
        )
        self.assert_invalid(
            "resolved-evaluation-plan", misplaced_custom, "canonical Record snapshot"
        )

        contradictory_origin = self.load("resolved-evaluation-plan.yaml")
        contradictory_origin["configuration_overrides"] = {
            "synthesis": "yosys-asap7"
        }
        self.assert_invalid(
            "resolved-evaluation-plan",
            contradictory_origin,
            "instance-default Configuration",
        )

        legacy = self.load("resolved-evaluation-plan.yaml")
        for node in legacy["nodes"]:
            node.pop("configuration_origin")
        self.assert_valid("resolved-evaluation-plan", legacy)

    def test_instance_visibility_and_id_invariants(self) -> None:
        interface = self.load('agent-interface.yaml')
        interface['files'].append(copy.deepcopy(interface['files'][0]))
        self.assert_invalid('agent-interface', interface, 'duplicate')

        invalid_id = self.load("instance.yaml")
        invalid_id["instance_id"] = "opentitan/ascon/rtl/iclad26"
        self.assert_invalid("instance", invalid_id, "instance_id")

    def test_instance_capability_is_distinct_from_scope_and_configuration(self) -> None:
        instance = self.load("instance.yaml")
        instance["capabilities"] = []
        self.assert_invalid("instance", instance, "Additional properties")

        mismatched = self.load('evaluation-plan.yaml')
        mismatched['nodes'][0]['configuration'] = 'not-registered'
        self.assert_invalid('evaluation-plan', mismatched, 'unknown Configuration')

    def test_protocol_paths_reject_noncanonical_spellings(self) -> None:
        for path in ("rtl//ascon.sv", "rtl/./ascon.sv", "rtl/../ascon.sv"):
            with self.subTest(path=path):
                interface = self.load('agent-interface.yaml')
                interface['candidate']['files'][0]['path'] = path
                self.assert_invalid('agent-interface', interface, 'safe POSIX relative path')

    def test_workspace_cannot_select_eda(self) -> None:
        workspace = self.load("workspace.yaml")
        workspace["eda_scope"] = ["rtl-simulation"]
        self.assert_invalid("workspace", workspace, "Additional properties")

    def test_record_seal_invariants(self) -> None:
        sealed = self.load("record.yaml")
        sealed["candidate_state_sha256"] = None
        self.assert_invalid("record", sealed, "candidate_state_sha256")

        draft = self.load("record.yaml")
        draft["state"] = "draft"
        draft["sealed_at"] = None
        draft["candidate_state_sha256"] = "a" * 64
        self.assert_invalid("record", draft, "candidate_state_sha256")

    def test_candidate_failure_is_completed_not_failed(self) -> None:
        execution = self.load("execution-rtl-simulation.yaml")
        execution["failure_kind"] = "candidate_failure"
        self.assert_valid("execution", execution)

        feedback = self.load("operation-feedback-rtl-simulation.yaml")
        feedback["execution_status"] = "completed"
        feedback["failure_kind"] = "candidate_failure"
        feedback["score"] = 0
        self.assert_valid("operation-feedback", feedback)

        execution["status"] = "failed"
        self.assert_invalid("execution", execution, "infrastructure_error")

    def test_operation_feedback_requires_a_defined_terminal_state(self) -> None:
        for status in ("queued", "running", "cancelled"):
            with self.subTest(status=status):
                feedback = self.load("operation-feedback-rtl-simulation.yaml")
                feedback["execution_status"] = status
                self.assert_invalid("operation-feedback", feedback, "not one of")

    def test_infrastructure_failure_has_numeric_zero_feedback(self) -> None:
        execution = self.load("execution-rtl-simulation.yaml")
        execution["status"] = "failed"
        execution["failure_kind"] = "infrastructure_error"
        self.assert_valid("execution", execution)

        feedback = self.load("operation-feedback-rtl-simulation.yaml")
        feedback["execution_status"] = "failed"
        feedback["failure_kind"] = "infrastructure_error"
        feedback["score"] = 0
        self.assert_valid("operation-feedback", feedback)

        feedback["score"] = 0.5
        self.assert_invalid("operation-feedback", feedback, "0 was expected")

    def test_configuration_rejects_secret_values_but_accepts_references(self) -> None:
        configuration = self.load("configuration-rtl-simulation.yaml")
        configuration["parameters"]["api_token"] = "do-not-store-this"
        self.assert_invalid("configuration", configuration, "secret-bearing field")

        reference_only = self.load("configuration-rtl-simulation.yaml")
        reference_only["secret_refs"] = [
            {"name": "simulator-license", "provider_ref": "site-secrets"}
        ]
        self.assert_valid("configuration", reference_only)

    def test_configuration_accepts_optional_evidence_collector_reference(self) -> None:
        collector = {
            "id": "ascon-evidence-collector",
            "path": "designs/opentitan/subdesigns/ascon/tasks/rtl/adapt_evidence.py",
            "sha256": "f" * 64,
        }
        configuration = self.load("configuration-rtl-simulation.yaml")
        configuration["evidence_collector"] = collector
        self.assert_valid("configuration", configuration)

        resolved = self.load("resolved-configuration-rtl-simulation.yaml")
        resolved["evidence_collector"] = collector
        self.assert_valid("resolved-configuration", resolved)

        invalid = self.load("configuration-rtl-simulation.yaml")
        invalid["evidence_collector"] = None
        self.assert_invalid("configuration", invalid, "not of type 'object'")

    def test_configuration_separates_policy_and_operating_point(self) -> None:
        configuration = self.load("configuration-synthesis.yaml")
        configuration["evaluation_policy"] = {
            "timing_closure_required": False,
            "route_drc_required": True,
        }
        configuration["operating_point"] = {
            "purpose": "stress",
            "timing_target_status": "unverified",
            "metric_comparability": "same-configuration-only",
            "note": "Qualified stress point, not a nominal design target.",
        }
        self.assert_valid("configuration", configuration)

        invalid = copy.deepcopy(configuration)
        invalid["operating_point"]["purpose"] = "fastest"
        self.assert_invalid("configuration", invalid, "not one of")

        invalid = copy.deepcopy(configuration)
        invalid["evaluation_policy"]["RouteDRC"] = True
        self.assert_invalid("configuration", invalid, "does not match")

    def test_configuration_binds_required_artifact_input(self) -> None:
        configuration = self.load("configuration-synthesis.yaml")
        configuration["requires_artifacts"] = ["simulation-report"]
        self.assert_invalid("configuration", configuration, "accepted_artifact_inputs")

        configuration["accepted_artifact_inputs"] = [
            {
                "configuration_id": "verilator",
                "configuration_sha256": "a" * 64,
                "artifact_type": "simulation-report",
            }
        ]
        self.assert_valid("configuration", configuration)

    def test_execution_ids_can_repeat_operation_without_overwrite_semantics(self) -> None:
        first = self.load("execution-rtl-simulation.yaml")
        second = copy.deepcopy(first)
        second["execution_id"] = "rtl-simulation-0002-b4e1"
        for artifact in second["produces_artifacts"]:
            artifact["producer_execution_id"] = second["execution_id"]
        self.assert_valid("execution", first)
        self.assert_valid("execution", second)
        self.assertNotEqual(first["execution_id"], second["execution_id"])

    def test_scope_feedback_must_cover_scope_exactly_once(self) -> None:
        feedback = self.load("scope-feedback.yaml")
        feedback["operation_feedback"].pop()
        self.assert_invalid("scope-feedback", feedback, "exactly match")

        duplicate = self.load("scope-feedback.yaml")
        duplicate["operation_feedback"].append(
            copy.deepcopy(duplicate["operation_feedback"][0])
        )
        self.assert_invalid("scope-feedback", duplicate, "duplicate Operation")

    def test_partial_eda_run_log_is_valid_but_premature_completion_is_not(self) -> None:
        lines = (self.test_data_dir / "runs.tsv").read_text(encoding="utf-8").splitlines()
        with tempfile.TemporaryDirectory() as temporary_directory:
            temporary_root = Path(temporary_directory)
            partial = temporary_root / "partial.tsv"
            partial.write_text("\n".join(lines[:5]) + "\n", encoding="utf-8")
            VALIDATOR.validate_eda_run_log(partial)

            premature = temporary_root / "premature.tsv"
            premature_completion = lines[-1].split("\t")
            premature_completion[1] = "5"
            premature.write_text(
                "\n".join([*lines[:5], "\t".join(premature_completion)]) + "\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError, "non-terminal Executions"
            ):
                VALIDATOR.validate_eda_run_log(premature)

    def test_eda_run_cannot_create_two_executions_for_one_plan_node(self) -> None:
        lines = (self.test_data_dir / "runs.tsv").read_text(encoding="utf-8").splitlines()
        header = lines[0].split("\t")
        duplicate_operation = lines[4].split("\t")
        duplicate_operation[header.index("operation")] = "rtl-simulation"
        lines[4] = "\t".join(duplicate_operation)
        with tempfile.TemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / "duplicate-operation.tsv"
            path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError, "duplicate Operation"
            ):
                VALIDATOR.validate_eda_run_log(path)

    def test_eda_run_event_time_cannot_move_backwards(self) -> None:
        lines = (self.test_data_dir / "runs.tsv").read_text(encoding="utf-8").splitlines()
        started = lines[2].split("\t")
        started[4] = "2026-08-29T19:59:59Z"
        lines[2] = "\t".join(started)
        with tempfile.TemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / "backwards-time.tsv"
            path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError, "timestamp moves backwards"
            ):
                VALIDATOR.validate_eda_run_log(path)

    def test_retention_policy_values_are_boolean(self) -> None:
        policy = self.load("retention-policy.yaml")
        policy["policy"]["keep-run-log"] = "yes"
        self.assert_invalid("retention-policy", policy, "not of type 'boolean'")

    def test_duplicate_yaml_keys_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / "duplicate.yaml"
            path.write_text("schema_version: 1\nschema_version: 1\n", encoding="utf-8")
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError, "duplicate YAML mapping key"
            ):
                VALIDATOR._load_document(path)

    def test_duplicate_json_keys_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            path = Path(temporary_directory) / "duplicate.json"
            path.write_text('{"schema_version": 1, "schema_version": 1}\n', encoding="utf-8")
            with self.assertRaisesRegex(
                VALIDATOR.ProtocolValidationError, "duplicate JSON object key"
            ):
                VALIDATOR._load_document(path)

    def test_extensible_parameters_still_require_json_values(self) -> None:
        configuration = self.load("configuration-rtl-simulation.yaml")
        configuration["parameters"]["threshold"] = float("nan")
        self.assert_invalid("configuration", configuration, "non-finite number")

    def test_time_order_is_enforced(self) -> None:
        execution = self.load("execution-rtl-simulation.yaml")
        execution["finished_at"] = "2026-08-29T19:59:59Z"
        self.assert_invalid("execution", execution, "precedes")


if __name__ == "__main__":
    unittest.main()

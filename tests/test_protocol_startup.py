"""Lazy startup saves producer work, never skips a used schema's validation."""
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]


def fresh():
    spec=importlib.util.spec_from_file_location('isolated_protocol',ROOT/'scripts/validate_protocol_schema.py')
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ProtocolStartupTests(unittest.TestCase):
    def test_remote_call_module_does_not_import_serve_process_lifecycle(self):
        code = '''
import runpy, sys, typing
from pathlib import Path
root = Path(sys.argv[1])
sys.path.insert(0, str(root))
namespace = runpy.run_path(str(root / 'scripts/integrations/remote/bridge.py'))
for name in ('read', 'write', 'main'):
    typing.get_type_hints(namespace[name], globalns=namespace)
assert not any(name in sys.modules for name in ('veriloggym._runtime.durable_process',
    'durable_process', 'veriloggym._runtime.resource_limits', 'veriloggym._runtime.validate_protocol_schema',
    'veriloggym._runtime.candidate_files', 'veriloggym._runtime.protocol_runtime', 'veriloggym._runtime.instance_definition',
    'veriloggym.api', 'yaml', 'sqlite3'))
'''
        subprocess.run([sys.executable, '-I', '-B', '-c', code, str(ROOT)],
            check=True, capture_output=True, text=True, timeout=30)

    def test_record_path_helpers_and_annotations_do_not_load_document_or_candidate_parsers(self):
        code = '''
import sys, tempfile, typing
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from veriloggym._runtime import record_store as store
for value in (store.WorkspaceContext, store.RecordContext, store.checked_path,
              store.read_document, store.read_reference, store.atomic_write_yaml,
              store.verify_candidate, store.read_events, store.read_record):
    typing.get_type_hints(value)
with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    store.atomic_write_bytes(root / 'input.json', b'{}')
    assert store.checked_path(root, 'input.json').read_bytes() == b'{}'
    assert store.read_events(root / 'absent.tsv') == []
assert not any(name in sys.modules for name in ('yaml', 'jsonschema',
    'veriloggym._runtime.validate_protocol_schema', 'veriloggym._runtime.candidate_files',
    'veriloggym._runtime.protocol_runtime', 'veriloggym._runtime.instance_definition', 'veriloggym.api'))
'''
        subprocess.run([sys.executable, '-I', '-B', '-c', code, str(ROOT)],
            check=True, capture_output=True, text=True, timeout=30)

    def setUp(self):
        self.module=fresh()
        self.temporary=tempfile.TemporaryDirectory(prefix='vg-protocol-startup-')
        self.addCleanup(self.temporary.cleanup)
        self.root=Path(self.temporary.name)

    def schema(self,name,**values):
        value={'$schema':'https://json-schema.org/draft/2020-12/schema',
               '$id':'https://veriloggym.org/protocol/schemas/'+name,**values}
        (self.root/name).write_text(json.dumps(value))
        return value['$id']

    def cached_probe(self, document=None, *, changed_checker=False, work_dir=None, tmpdir=None):
        """A fresh interpreter must discover the proof, never inherited memory."""
        source = '''
import json,sys,tempfile
from pathlib import Path
from unittest.mock import patch
from veriloggym._runtime import validate_protocol_schema as p
p.SCHEMA_DIR=Path(sys.argv[1])
if sys.argv[3]=='changed':
 identity=p._schema_checker_identity()
 p._schema_checker_identity=lambda: {**identity, 'python': 'different-validator-environment'}
error=None
with patch.object(p.Draft202012Validator,'check_schema',wraps=p.Draft202012Validator.check_schema) as check:
 try: p._validate_json_schema('record',json.loads(sys.argv[2]))
 except Exception as exc: error=type(exc).__name__
print(json.dumps({'calls':check.call_count,'error':error,'checked':sorted(p._CHECKED_SCHEMAS),
                 'tmpdir':tempfile.gettempdir()}))
'''
        environment = {**os.environ, 'TMPDIR': str(tmpdir or self.root)}
        environment.pop('VG_WORK_DIR', None)
        if work_dir is not None:
            environment['VG_WORK_DIR'] = str(work_dir)
        result = subprocess.run([sys.executable, '-c', source, str(self.root),
            json.dumps({} if document is None else document), 'changed' if changed_checker else 'same'],
            cwd=ROOT, env=environment, check=True, capture_output=True, text=True, timeout=30)
        return json.loads(result.stdout)

    def test_workers_share_preflight_without_sharing_execution_tmpdir(self):
        self.schema('record.schema.json', type='object',
                    properties={'value': {'type': 'integer'}}, required=['value'])
        workspaces = self.root / 'workspaces'
        workers = []
        for number in range(4):
            work_dir = workspaces / f'work-{number // 2}'
            tmpdir = work_dir / f'records/r-{number}/executions/simulation/e/runtime/tmp'
            tmpdir.mkdir(parents=True)
            workers.append(dict(work_dir=work_dir, tmpdir=tmpdir))
        with ThreadPoolExecutor(4) as pool:
            outcomes = list(pool.map(lambda worker: self.cached_probe({'value': 1}, **worker), workers))
        self.assertEqual(sum(row['calls'] for row in outcomes), 1)
        self.assertTrue(all(row['error'] is None for row in outcomes))
        for worker, outcome in zip(workers, outcomes):
            self.assertEqual(outcome['tmpdir'], str(worker['tmpdir']))
            self.assertEqual(list(worker['tmpdir'].iterdir()), [])
        root = workspaces / '.schema-preflight-cache'
        self.assertEqual(root.stat().st_mode & 0o777, 0o700)
        self.assertEqual(len(list(root.glob('*.json'))), 1)
        invalid = self.cached_probe({'value': 'bad'}, **workers[0])
        self.assertEqual(invalid['calls'], 0)
        self.assertEqual(invalid['error'], 'ProtocolValidationError')
        self.assertEqual(self.cached_probe({'value': 1}, changed_checker=True, **workers[1])['calls'], 1)
        self.schema('record.schema.json', type=17)
        self.assertEqual(self.cached_probe(**workers[2])['error'], 'SchemaError')

    def test_unsafe_or_unavailable_workspace_cache_falls_back_without_using_tmpdir(self):
        self.schema('record.schema.json', type='object')
        work_dir = self.root / 'workspaces/work'
        tmpdir = self.root / 'execution-tmp'
        tmpdir.mkdir()
        arguments = dict(work_dir=work_dir, tmpdir=tmpdir)
        # Missing workspace root cannot silently fall back to a per-Execution cache.
        self.assertEqual(self.cached_probe(**arguments)['calls'], 1)
        work_dir.mkdir(parents=True)
        self.assertEqual(self.cached_probe(**arguments)['calls'], 1)
        self.assertEqual(self.cached_probe(**arguments)['calls'], 0)
        root = work_dir.parent / '.schema-preflight-cache'
        root.chmod(0o755)
        self.assertEqual(self.cached_probe(**arguments)['calls'], 1)
        root.chmod(0o700)
        receipt = next(root.glob('*.json'))
        receipt.write_text('broken')
        self.assertEqual(self.cached_probe(**arguments)['calls'], 1)
        self.assertEqual(list(tmpdir.iterdir()), [])

    def test_schema_preflight_reuses_only_rules_across_fresh_processes(self):
        self.schema('record.schema.json', type='object',
                    properties={'value': {'type': 'integer'}}, required=['value'])
        self.assertEqual(self.cached_probe({'value': 1})['calls'], 1)
        self.assertEqual(self.cached_probe({'value': 2})['calls'], 0)
        invalid = self.cached_probe({'value': 'bad'})
        self.assertEqual(invalid['calls'], 0)
        self.assertEqual(invalid['error'], 'ProtocolValidationError')
        self.assertEqual(self.cached_probe({'value': 1}, changed_checker=True)['calls'], 1)

    def test_changed_transitive_schema_cannot_reuse_old_success(self):
        uri = self.schema('common.schema.json', type='integer')
        self.schema('record.schema.json', type='object', properties={'value': {'$ref': uri}})
        self.assertEqual(self.cached_probe({'value': 1})['calls'], 2)
        self.assertEqual(self.cached_probe({'value': 2})['calls'], 0)
        path = self.root / 'common.schema.json'
        before = path.stat()
        path.write_text(path.read_text().replace('integer', 'invalid'))
        os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))
        failed = self.cached_probe()
        self.assertEqual(failed['error'], 'SchemaError')
        self.assertEqual(failed['checked'], [])
        self.assertEqual(self.cached_probe()['error'], 'SchemaError')

    def test_corrupt_or_unsafe_schema_receipt_falls_back_to_real_checks(self):
        self.schema('record.schema.json', type='object')
        self.assertEqual(self.cached_probe()['calls'], 1)
        root = self.root / f'silicongym-schema-preflight-{os.getuid()}'
        receipt = next(root.glob('*.json'))
        saved = receipt.read_bytes()
        for content in (b'not JSON', b'{}'):
            receipt.write_bytes(content)
            self.assertEqual(self.cached_probe()['calls'], 1)
        receipt.write_bytes(saved)
        root.chmod(0o755)
        self.assertEqual(self.cached_probe()['calls'], 1)
        root.chmod(0o700)
        receipt.unlink()
        target = self.root / 'external-proof.json'
        target.write_bytes(saved)
        receipt.symlink_to(target)
        self.assertEqual(self.cached_probe()['calls'], 1)
        self.assertEqual(target.read_bytes(), saved)

    def test_schema_preflight_first_use_is_serialized_across_processes(self):
        self.schema('record.schema.json', type='object')
        with ThreadPoolExecutor(4) as pool:
            outcomes = list(pool.map(lambda _: self.cached_probe(), range(4)))
        self.assertEqual(sum(row['calls'] for row in outcomes), 1)
        self.assertTrue(all(row['error'] is None for row in outcomes))

    @unittest.skipUnless(
        all((ROOT / 'data/shared/codev_r1/lib' / (name + '.py')).is_file()
            for name in ('run', 'collect')),
        'requires the restored data pack',
    )
    def test_real_codev_producers_import_only_their_constants(self):
        # A new interpreter is essential: other tests may already import the
        # validator through Runtime and would hide an accidental eager import.
        code='''import importlib.util,os,sys
from pathlib import Path
root=Path(sys.argv[1]);os.environ['VG_REPO_ROOT']=str(root)
for name in ('run','collect'):
 spec=importlib.util.spec_from_file_location('producer_'+name,root/'data/shared/codev_r1/lib'/(name+'.py'))
 module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
import validate_protocol_schema as p
assert p.STAGE_TABLE_HEADER and p.OBSERVATION_TABLE_HEADER
assert not p._SCHEMA_READY and not p._CATALOG_READY
assert 'jsonschema' not in sys.modules
'''
        subprocess.run([sys.executable,'-c',code,str(ROOT)],check=True,capture_output=True,text=True)

    def test_validation_covers_transitive_refs_even_for_unused_properties(self):
        p=self.module;p.SCHEMA_DIR=self.root
        last=self.schema('third.schema.json',type=17)
        second=self.schema('second.schema.json',type='object',properties={'y':{'$ref':last}})
        self.schema('record.schema.json',type='object',properties={'x':{'$ref':second}})
        from jsonschema.exceptions import SchemaError
        with self.assertRaises(SchemaError):
            p._validate_json_schema('record',{})
        self.assertFalse(p._CHECKED_SCHEMAS)  # Failed closure is not admitted.

    def test_unrelated_schema_is_deferred_but_rejected_when_requested(self):
        p=self.module;p.SCHEMA_DIR=self.root
        self.schema('record.schema.json',type='object')
        self.schema('execution.schema.json',type=17)
        p._validate_json_schema('record',{})
        self.assertEqual(p._CHECKED_SCHEMAS,{'record.schema.json'})
        from jsonschema.exceptions import SchemaError
        with self.assertRaises(SchemaError):
            p._validate_json_schema('execution',{})

    def test_unknown_reference_cannot_trigger_network_or_silent_acceptance(self):
        p=self.module;p.SCHEMA_DIR=self.root
        self.schema('record.schema.json',properties={'x':{'$ref':'https://unavailable.example/schema'}})
        with self.assertRaisesRegex(p.ProtocolValidationError,'unknown local schema'):
            p._validate_json_schema('record',{})

    def test_duplicate_ids_and_broken_catalogs_fail_closed(self):
        p=self.module;p.SCHEMA_DIR=self.root
        uri=self.schema('record.schema.json',type='object')
        (self.root/'other.schema.json').write_text(json.dumps({'$id':uri,'type':'object',
            '$schema':'https://json-schema.org/draft/2020-12/schema'}))
        with self.assertRaisesRegex(p.ProtocolValidationError,'duplicate schema'):
            p._validate_json_schema('record',{})
        self.assertFalse(p._SCHEMA_READY)
        p=fresh();p.CATALOG_DIR=self.root
        (self.root/'units.yaml').write_text('schema_version: wrong\n')
        with self.assertRaises(p.ProtocolValidationError):
            _=p.DEFAULT_RETENTION_BY_KEY
        self.assertFalse(p._CATALOG_READY)

    def test_first_concurrent_access_publishes_one_complete_catalog_set(self):
        p=self.module
        with patch.object(p,'_load_schema_set',wraps=p._load_schema_set) as load:
            with ThreadPoolExecutor(8) as workers:
                results=list(workers.map(lambda _:p.DEFAULT_RETENTION_BY_KEY,range(16)))
        self.assertEqual(load.call_count,1)
        self.assertTrue(all(value is results[0] for value in results))
        self.assertTrue(p._CATALOG_READY)
        self.assertEqual(p._CHECKED_SCHEMAS,{'common.schema.json','unit-catalog.schema.json',
                                          'metric-catalog.schema.json','retention-catalog.schema.json'})

    def test_cached_validator_still_rejects_a_changed_document(self):
        p=self.module;p.SCHEMA_DIR=self.root
        self.schema('record.schema.json',type='object',properties={'value':{'type':'integer'}},required=['value'])
        p._validate_json_schema('record',{'value':1})
        validator=p._schema_validator('record')
        with self.assertRaisesRegex(p.ProtocolValidationError,'integer'):
            p._validate_json_schema('record',{'value':'not-an-integer'})
        self.assertIs(p._schema_validator('record'),validator)

    def test_artifact_manifest_can_be_the_first_public_validation(self):
        p=self.module
        artifact=dict(artifact_id='log',artifact_type='simulation-log',artifact_class='raw-log',
            producer_execution_id='execution',producer_stage_id=None,path='logs/run.log',
            media_type='text/plain',format='text',production_state='produced',sha256='1'*64,
            size_bytes=0,retention_key='keep-run-log',retention_state='retained',deletion=None,
            sensitivity='private',consumed_by=[])
        document=dict(schema_version=1,manifest_kind='final',execution_id='execution',
                      finalized_at='2026-09-18T00:00:00Z',artifacts=[artifact])
        self.assertFalse(p._CATALOG_READY)
        p.validate_document('artifact-manifest',document)
        self.assertTrue(p._CATALOG_READY)
        artifact['artifact_class']='netlist'
        with self.assertRaisesRegex(p.ProtocolValidationError,'incompatible with retention'):
            p.validate_document('artifact-manifest',document)


    def test_core_contracts_work_without_optional_schema_directories(self):
        p = self.module
        for path in p.SCHEMA_DIR.glob("*.schema.json"):
            (self.root / path.name).write_bytes(path.read_bytes())
        p.SCHEMA_DIR = self.root
        for kind in p.CORE_SCHEMA_FILES:
            with self.subTest(kind=kind):
                p._schema_validator(kind)
        for kind in p.SCHEMA_FILES.keys() - p.CORE_SCHEMA_FILES.keys():
            with self.subTest(kind=kind), self.assertRaisesRegex(
                p.ProtocolValidationError, "missing schema file"
            ):
                p._schema_validator(kind)

    def test_broken_feature_or_governance_groups_do_not_block_core(self):
        p = self.module
        for path in p.SCHEMA_DIR.glob("*.schema.json"):
            (self.root / path.name).write_bytes(path.read_bytes())
        kinds = p.SCHEMA_FILES.keys() - p.CORE_SCHEMA_FILES.keys()
        for kind in kinds:
            path = self.root / p.SCHEMA_FILES[kind].split("#", 1)[0]
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("invalid JSON")
        p.SCHEMA_DIR = self.root
        for kind in p.CORE_SCHEMA_FILES:
            with self.subTest(kind=kind):
                p._schema_validator(kind)
        for kind in kinds:
            with self.subTest(kind=kind), self.assertRaises(json.JSONDecodeError):
                p._schema_validator(kind)

    def test_broken_optional_group_does_not_block_core_or_hf_validation(self):
        p = self.module
        p.SCHEMA_DIR = self.root
        self.schema("record.schema.json", type="object")
        hf_dir = self.root / "extensions" / "hf"
        hf_dir.mkdir(parents=True)
        feedback = self.root / "extensions" / "feedback"
        feedback.mkdir(parents=True)
        (feedback / "feedback.schema.json").write_text("invalid JSON")
        self.schema("extensions/hf/public-instance.schema.json", type="object",
                    properties={"value": {"type": "integer"}}, required=["value"])
        p._validate_json_schema("record", {})
        p._validate_json_schema("public-instance", {"value": 1})
        with self.assertRaises(p.ProtocolValidationError):
            p._validate_json_schema("public-instance", {"value": "wrong"})
        with self.assertRaises(json.JSONDecodeError):
            p._schema_validator("public-feedback")
        p._validate_json_schema("record", {})
        p._validate_json_schema("public-instance", {"value": 2})

    def test_folded_kinds_and_original_resource_ids_keep_their_constraints(self):
        p = self.module
        (self.root / "common.schema.json").write_bytes(
            (p.SCHEMA_DIR / "common.schema.json").read_bytes()
        )
        p.SCHEMA_DIR = self.root
        base = "https://veriloggym.org/protocol/schemas/"
        self.schema("record.schema.json", type="object", properties={
            "timing": {"$ref": base + "runtime-timing.schema.json"},
            "inheritance": {"$ref": base + "configuration-inheritance.schema.json"},
        })
        timing = dict(created_at=None, started_at=None, finished_at=None, elapsed_seconds=0)
        source = dict(reference=dict(id="base", path="definitions/base.yaml", sha256="0" * 64),
                      text="configuration")
        inheritance = dict(sources=[source, source], field_sources={"/operation": 1})
        p._validate_json_schema("record", dict(timing=timing, inheritance=inheritance))
        for kind, field, value, invalid in (
            ("runtime-timing", "timing", timing, {**timing, "elapsed_seconds": -1}),
            ("configuration-inheritance", "inheritance", inheritance,
             {**inheritance, "field_sources": {"/operation": -1}}),
        ):
            with self.subTest(kind=kind):
                p.validate_document(kind, value)
                with self.assertRaises(p.ProtocolValidationError):
                    p.validate_document(kind, invalid)
                with self.assertRaises(p.ProtocolValidationError):
                    p._validate_json_schema("record", {field: invalid})

    def test_optional_group_cannot_replace_core_or_embedded_resources(self):
        common = self.module.SCHEMA_DIR / "common.schema.json"
        (self.root / common.name).write_bytes(common.read_bytes())
        hf_dir = self.root / "extensions" / "hf"
        hf_dir.mkdir(parents=True)
        for identifier in ("common.schema.json", "runtime-timing.schema.json"):
            with self.subTest(identifier=identifier):
                p = fresh()
                p.SCHEMA_DIR = self.root
                uri = "https://veriloggym.org/protocol/schemas/" + identifier
                self.schema("extensions/hf/public-instance.schema.json", type="object", **{"$id": uri})
                p._schema_validator("runtime-timing")
                with self.assertRaisesRegex(p.ProtocolValidationError, "duplicate schema"):
                    p._schema_validator("public-instance")
                self.assertNotIn("extensions/hf/public-instance.schema.json", p.SCHEMAS)

    def test_schema_groups_reuse_their_built_resource_indexes(self):
        p = self.module
        p.SCHEMA_DIR = self.root
        core_id = self.schema('record.schema.json', type='integer')
        (self.root / 'extensions/hf').mkdir(parents=True)
        self.schema('extensions/hf/public-instance.schema.json', type='object',
                    properties={'value': {'$ref': core_id}})
        p._ensure_schema_types()
        with patch.object(p, '_schema_names_by_id', wraps=p._schema_names_by_id) as names:
            p._validate_json_schema('record', 1)
            core_registry = p.SCHEMA_REGISTRY
            p._validate_json_schema('public-instance', {'value': 2})
            self.assertEqual(names.call_count, 2)
            self.assertEqual([len(call.args[0]) for call in names.call_args_list], [1, 1])
            self.assertEqual(len(core_registry), 1)
            self.assertEqual(len(p.SCHEMA_REGISTRY), 2)
            with self.assertRaises(p.ProtocolValidationError):
                p._validate_json_schema('public-instance', {'value': 'bad'})
            self.assertEqual(names.call_count, 2)

    def test_optional_relative_embedded_resources_and_anchors_survive_merge(self):
        p = self.module
        p.SCHEMA_DIR = self.root
        core_id = self.schema('record.schema.json', type='integer')
        (self.root / 'extensions/hf').mkdir(parents=True)
        self.schema('extensions/hf/public-instance.schema.json', type='object', **{
            '$defs': {'limit': {'$id': 'limit', '$anchor': 'positive', 'type': 'integer', 'minimum': 1}},
            'properties': {'value': {'$ref': 'limit#positive'}, 'core': {'$ref': core_id}},
        })
        p._validate_json_schema('public-instance', {'value': 1, 'core': 2})
        for value in ({'value': 0}, {'core': 'bad'}):
            with self.subTest(value=value), self.assertRaises(p.ProtocolValidationError):
                p._validate_json_schema('public-instance', value)


if __name__=='__main__':
    unittest.main()

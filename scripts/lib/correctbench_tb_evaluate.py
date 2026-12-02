#!/usr/bin/env python3
from __future__ import annotations
import csv, json, os
from pathlib import Path
import yaml

execution = Path(os.environ['VG_EXECUTION_DIR'])
rows = list(csv.DictReader((execution/'artifacts/case-results.tsv').open(encoding='utf-8'), delimiter='\t'))
by = {row['case_id']: row for row in rows}
golden = by.get('golden', {})
mutant = by.get('mutant', {})
golden_pass = golden.get('compile_status') == '0' and golden.get('simulation_status') == '0'
mutant_detected = mutant.get('compile_status') == '0' and mutant.get('simulation_status') not in {'0', 'not-run', ''}
score = 1 if golden_pass and mutant_detected else 0
status = 'completed'
failure_kind = None if score else 'candidate_failure'
message = f"Golden TB run: {'passed' if golden_pass else 'failed'}; functional mutant: {'detected' if mutant_detected else 'not detected'}."
obs = execution/'evidence/observations.tsv'
with obs.open('w', encoding='utf-8', newline='') as f:
    f.write('schema_version\tobservation_id\tstage_id\tmetric_id\tavailability\tvalue_type\tvalue\tmax\ttarget\ttarget_relation\tunit\traw_value\traw_unit\tvalue_role\tcomparability\tsubject\tdimensions\tsource_refs\n')
    f.write('1\ttb-mutant-kill-rate\tsimulate-mutant\ttask.tb-mutant-kill-rate\tavailable\tnumber\t%.6f\t1\t1\tat-least\tratio\t%.6f\tratio\treported\tnot-comparable\tcandidate\t{}\t[{"id":"simulate-mutant","kind":"stage","locator":null}]\n' % (float(mutant_detected), float(mutant_detected)))
diag = {
 'schema_version':1, 'diagnostic_id':'tb-validation-summary', 'stage_id':'simulate-mutant', 'kind':'testbench-validation',
 'severity':'info' if score else 'error', 'disposition':'passed' if score else 'failed', 'message':message,
 'rule_id':'correctbench-golden-and-mutant', 'locations':[], 'dimensions':{},
 'expected': {'golden':'pass','mutant':'detected'}, 'actual': {'golden':'pass' if golden_pass else 'fail','mutant':'detected' if mutant_detected else 'missed'},
 'source_refs':[{'kind':'stage','id':'simulate-golden','locator':None},{'kind':'stage','id':'simulate-mutant','locator':None}], 'extensions':{}
}
(execution/'evidence/diagnostics.jsonl').write_text(json.dumps(diag, separators=(',',':'))+'\n', encoding='utf-8')
result = {
 'schema_version':1, 'execution_id':os.environ['VG_EXECUTION_ID'], 'operation':'rtl-simulation', 'status':status,
 'failure_kind':failure_kind, 'score':score, 'score_range':{'minimum':0,'maximum':1}, 'text':message,
 'artifacts':[{'artifact_id':'case-results','artifact_type':'testbench-results','artifact_class':'compact-report','path':'artifacts/case-results.tsv','retention_key':'keep-compact-report','producer_stage_id':'simulate-mutant','media_type':'text/tab-separated-values','format':'tsv','sensitivity':'public'}],
 'evidence':[{'id':'observations','path':'evidence/observations.tsv'},{'id':'diagnostics','path':'evidence/diagnostics.jsonl'}]
}
Path(os.environ['VG_OPERATION_RESULT_PATH']).write_text(yaml.safe_dump(result, sort_keys=False), encoding='utf-8')

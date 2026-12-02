#!/usr/bin/env python3
"""Run one candidate TB against a golden DUT and one hidden mutant."""
from __future__ import annotations
import csv, hashlib, json, os, re, shutil, subprocess, sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ['VG_REPO_ROOT'])
EXEC = Path(os.environ['VG_EXECUTION_DIR'])
SOURCE = Path(os.environ['VG_SOURCE_DIR'])
INSTANCE = Path(os.environ['VG_INSTANCE_DIR'])
EVIDENCE = Path(os.environ['VG_EVIDENCE_DIR'])
TIMEOUT = int(json.loads(os.environ.get('VG_CONFIG_PARAMETERS_JSON', '{}')).get('timeout_seconds', 20))


def now(): return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
def command_text(cmd): return ' '.join(subprocess.list2cmdline([x]) for x in cmd) + '\n'
def safe_candidate(path: Path):
    if not path.is_file() or path.is_symlink(): return False
    text = path.read_text(encoding='utf-8', errors='strict')
    # Candidate code must not escape the task sandbox or redefine the DUT.
    if re.search(r'\$system\s*\(|\$(?:fopen|fclose|readmemh|readmemb)\s*\(', text): return False
    if re.search(r'\bmodule\s+top_module\b', text): return False
    return True

def append_stage(stage, phase, case, tool, started, finished, status, code):
    # Use the shared shell helper through its normalized TSV contract.
    row = ['1', stage, '-', phase, 'top_module', case, 'correctbench-iverilog', tool,
           started, finished, status, str(code) if code is not None else '-',
           'command-' + stage, 'log-' + stage]
    with (EVIDENCE/'stages.tsv').open('a', encoding='utf-8') as f:
        f.write('\t'.join(row) + '\n')

def run_case(case, dut, candidate, timeout_s):
    build = EXEC/'build'/case; logs = EXEC/'logs'; commands = EXEC/'commands'; exits = EXEC/'exit-codes'
    build.mkdir(parents=True, exist_ok=True); logs.mkdir(exist_ok=True); commands.mkdir(exist_ok=True); exits.mkdir(exist_ok=True)
    compile_stage = f'compile-{case}'; sim_stage = f'simulate-{case}'
    binary = build/'sim.vvp'
    compile_cmd = ['iverilog','-g2012','-s','tb','-o',str(binary),str(dut),str(candidate)]
    (commands/(compile_stage+'.command')).write_text(command_text(compile_cmd), encoding='utf-8')
    start = now()
    try:
        result = subprocess.run(compile_cmd, cwd=build, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, timeout=timeout_s)
        ccode = result.returncode; output = result.stdout
        cstatus = 'timed-out' if ccode == 124 else 'exited'
    except subprocess.TimeoutExpired as exc:
        ccode = 124; output = (exc.stdout or '') + '\ncompile timeout\n'; cstatus = 'timed-out'
    (logs/(compile_stage+'.log')).write_text(output or '', encoding='utf-8')
    (exits/(compile_stage+'.exit-code')).write_text(str(ccode)+'\n', encoding='utf-8')
    append_stage(compile_stage, 'compile', case, 'iverilog', start, now(), cstatus, ccode)
    if ccode != 0:
        (exits/(sim_stage+'.exit-code')).write_text('not-run\n', encoding='utf-8')
        # A not-run stage has no runtime interval.  Recording timestamps here
        # makes the shared Evidence validator classify an ordinary compile
        # failure as infrastructure corruption instead of candidate failure.
        append_stage(sim_stage, 'simulate', case, 'vvp', '-', '-', 'not-run', None)
        return {'case_id':case, 'compile_status':str(ccode), 'simulation_status':'not-run'}
    sim_cmd = ['vvp', str(binary)]
    (commands/(sim_stage+'.command')).write_text(command_text(sim_cmd), encoding='utf-8')
    start = now()
    try:
        result = subprocess.run(sim_cmd, cwd=build, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, timeout=timeout_s)
        scode = result.returncode; output = result.stdout
        sstatus = 'timed-out' if scode == 124 else 'exited'
    except subprocess.TimeoutExpired as exc:
        scode = 124; output = (exc.stdout or '') + '\nsimulation timeout\n'; sstatus = 'timed-out'
    (logs/(sim_stage+'.log')).write_text(output or '', encoding='utf-8')
    (exits/(sim_stage+'.exit-code')).write_text(str(scode)+'\n', encoding='utf-8')
    append_stage(sim_stage, 'simulate', case, 'vvp', start, now(), sstatus, scode)
    return {'case_id':case, 'compile_status':'0', 'simulation_status':str(scode)}

candidate = SOURCE/'tb/candidate.sv'
rows = []
if not safe_candidate(candidate):
    (EXEC/'artifacts').mkdir(exist_ok=True)
    (EXEC/'artifacts/case-results.tsv').write_text('case_id\tcompile_status\tsimulation_status\npolicy\t-\tcandidate-rejected\n', encoding='utf-8')
    sys.exit(0)
for case in ('golden','mutant'):
    dut = INSTANCE/'oracle'/(case + '.sv')
    if not dut.is_file() or dut.is_symlink():
        print('missing oracle DUT: '+str(dut), file=sys.stderr); sys.exit(70)
    rows.append(run_case(case, dut, candidate, TIMEOUT))
artifacts = EXEC/'artifacts'; artifacts.mkdir(exist_ok=True)
with (artifacts/'case-results.tsv').open('w', newline='', encoding='utf-8') as f:
    writer = csv.DictWriter(f, fieldnames=['case_id','compile_status','simulation_status'], delimiter='\t')
    writer.writeheader(); writer.writerows(rows)
# Keep a stable candidate digest for audit without copying source into Evidence.
(artifacts/'candidate-sha256.txt').write_text(hashlib.sha256(candidate.read_bytes()).hexdigest()+'\n', encoding='utf-8')

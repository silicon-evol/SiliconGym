#!/usr/bin/env python3
import json, os
from pathlib import Path
import yaml
stages = json.loads(os.environ['VG_OPERATION_FEEDBACK_JSON'])
if len(stages) != 1 or stages[0]['operation'] != 'rtl-simulation':
    raise ValueError('CorrectBench tb task requires one rtl-simulation result')
stage = stages[0]
Path(os.environ['VG_SCOPE_RESULT_PATH']).write_text(yaml.safe_dump({
    'schema_version':1, 'eda_run_id':os.environ['VG_EDA_RUN_ID'],
    'score_range':{'minimum':0,'maximum':1}, 'score':stage['score'],
    'text':'[rtl-simulation]\n'+stage['text']}, sort_keys=False), encoding='utf-8')

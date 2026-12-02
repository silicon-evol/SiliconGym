#!/usr/bin/env python3
"""Two rounds on one problem: a broken first answer, then a fix after reading the Feedback.

Round 0 submits a design with a bug and receives the EDA Feedback text.
Round 1 submits a corrected design as a child of round 0, so the stored
trajectory keeps the edit history. A real agent would read the Feedback and
generate the fix itself; this script uses the reference design as the "fix"
so it runs without a model.

    python3 examples/02_feedback_rounds.py
"""
from __future__ import annotations

import json

from _common import (break_design, codev_response, demo_reference_code, load_dataset, make_gym, now,
                     one_item_batch, parser, show)


def main() -> None:
    args = parser(__doc__.splitlines()[0], one_problem=True).parse_args()
    from veriloggym import ExternalCompletionSession, load_trajectory
    dataset = load_dataset(args.dataset)
    batch = one_item_batch(dataset, args)
    gym, workspaces = make_gym('feedback-rounds', args.deployment)
    session = ExternalCompletionSession(
        gym=gym, batch=batch, adapter_id='example-two-rounds',
        model_identity={'kind': 'scripted-rounds', 'trained': False},
        max_rounds=2, candidates_per_round=1, include_candidate_diff=True)
    try:
        item = session.export_inputs()['items'][0]
        prompt = json.loads({f['path']: f['content'] for f in item['files']}['/task/prompt.json'])
        reference = demo_reference_code(item['instance_id'])
        show('Instance', item['instance_id'])

        rounds = [('round-0', break_design(reference), None), ('round-1', reference, 'round-0')]
        for index, (submission, code, parent) in enumerate(rounds):
            response, started = codev_response(code), now()
            result = session.evaluate(
                submission_id=submission, item_index=0, round_index=index, generation_index=1,
                group_id=f'round-{index}', files={'response.txt': response}, prompt=prompt,
                response=response, model_started_at=started, model_finished_at=now(),
                model_elapsed_seconds=0.0, sample_id='demo-sample', generation_id=submission,
                parent_submission_id=parent)
            show(f'{submission}: score {result["score"]}', result.get('text'))

        final = session.finish_item(0, 'round-1')   # select the branch that ends at round 1
        trajectory = load_trajectory(final['trajectory'], workspaces_root=workspaces, include_diff=True)
        show('Trajectory (one Record per round)', [
            {'record': r['identity']['record_id'], 'parent': r['identity']['parent_record_id'],
             'round': r['model']['context']['round_index'],
             'scores': [(run['feedback'] or {}).get('score') for run in r['eda_runs']]}
            for r in trajectory['records']])
    finally:
        session.close()
    show('Stored Records', str(workspaces))


if __name__ == '__main__':
    main()

#!/usr/bin/env python3
"""Score two answers to one CodeV-R1 problem: the reference design and a broken copy.

This is the smallest end-to-end run. It takes one starter problem (or a sampled
one with --sample), submits two complete answers through
ExternalCompletionSession (the interface an RL trainer uses), runs the real EDA
check in the problem's pinned container and prints the score and Feedback text
of each.

The reference answer is read from the problem's hidden oracle only to have a
known-good answer for the demo. A model never sees these files.

    python3 examples/01_score_answers.py
"""
from __future__ import annotations

import json

from _common import (break_design, codev_response, demo_reference_code, load_dataset, make_gym, now,
                     one_item_batch, parser, show)


def main() -> None:
    args = parser(__doc__.splitlines()[0], one_problem=True).parse_args()
    from veriloggym import ExternalCompletionSession
    dataset = load_dataset(args.dataset)
    batch = one_item_batch(dataset, args)
    gym, workspaces = make_gym('score-answers', args.deployment)
    session = ExternalCompletionSession(
        gym=gym, batch=batch, adapter_id='example-fixed-answers',
        model_identity={'kind': 'fixed-answers', 'trained': False},
        max_rounds=1, candidates_per_round=2, completion_mode='independent',
        include_candidate_diff=False)
    try:
        item = session.export_inputs()['items'][0]   # exactly what a model is allowed to see
        files = {f['path']: f['content'] for f in item['files']}
        prompt = json.loads(files['/task/prompt.json'])
        show('Instance', item['instance_id'])
        show('Task given to the model (first 600 characters)', prompt[-1]['content'][:600])

        reference = demo_reference_code(item['instance_id'])
        answers = {'reference': reference, 'broken': break_design(reference)}
        for index, (name, code) in enumerate(answers.items(), start=1):
            response, started = codev_response(code), now()
            result = session.evaluate(
                submission_id=f'{name}-answer', item_index=0, round_index=0, generation_index=index,
                group_id='demo', files={'response.txt': response}, prompt=prompt, response=response,
                model_started_at=started, model_finished_at=now(), model_elapsed_seconds=0.0,
                sample_id='demo-sample', generation_id=f'demo-{name}')
            show(f'{name} answer: score {result["score"]}',
                 {'failure_kind': result['failure_kind'], 'feedback': result.get('text')})
        session.finish_context()  # independent mode: stop admitting new candidates
    finally:
        session.close()
    show('Stored Records', str(workspaces))


if __name__ == '__main__':
    main()

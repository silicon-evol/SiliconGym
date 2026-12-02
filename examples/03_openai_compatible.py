#!/usr/bin/env python3
"""Score a real model: sample a batch, query an OpenAI-compatible endpoint, evaluate every answer.

Works with any server that implements POST /v1/chat/completions, for example
vLLM (`vllm serve <model>`), SGLang, or a hosted API. The API key, if needed,
is read from the OPENAI_API_KEY environment variable.

    python3 examples/03_openai_compatible.py --base-url http://localhost:8000/v1 --model <name>

This is the pattern an RL trainer uses: the trainer owns sampling and
generation; SiliconGym only admits, evaluates and records each completion.
Every evaluated completion gets a score: a terminal infrastructure zero on a
qualified problem counts against the answer (see docs/concepts.md). A failed
model call produces no completion and is reported separately.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import os
import time
import urllib.error
import urllib.request

from _common import load_dataset, make_gym, now, parser, show


def chat(base_url: str, model: str, messages, temperature: float, max_tokens: int, timeout: float) -> str:
    request = urllib.request.Request(
        base_url.rstrip('/') + '/chat/completions',
        data=json.dumps({'model': model, 'messages': messages, 'temperature': temperature,
                         'max_tokens': max_tokens}).encode(),
        headers={'Content-Type': 'application/json',
                 **({'Authorization': 'Bearer ' + os.environ['OPENAI_API_KEY']}
                    if os.environ.get('OPENAI_API_KEY') else {})})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.load(response)['choices'][0]['message']['content'] or ''


def main() -> None:
    arguments = parser(__doc__.splitlines()[0])
    arguments.add_argument('--base-url', required=True, help='e.g. http://localhost:8000/v1')
    arguments.add_argument('--model', required=True)
    arguments.add_argument('--batch-size', type=int, default=4)
    arguments.add_argument('--samples', type=int, default=1, help='completions per problem')
    arguments.add_argument('--temperature', type=float, default=0.7)
    arguments.add_argument('--max-tokens', type=int, default=8192,
                           help='reasoning models may need more to finish their answer')
    arguments.add_argument('--timeout', type=float, default=600.0, help='seconds per model call')
    arguments.add_argument('--jobs', type=int, default=4, help='parallel model calls and evaluations')
    args = arguments.parse_args()
    from veriloggym import ExternalCompletionSession
    dataset = load_dataset(args.dataset)
    batch = dataset.sample(split=args.split, batch_size=args.batch_size, seed=args.seed)
    gym, workspaces = make_gym('openai-compatible', args.deployment)
    session = ExternalCompletionSession(
        gym=gym, batch=batch, adapter_id='openai-compatible',
        model_identity={'kind': 'openai-compatible', 'model': args.model},
        max_rounds=1, candidates_per_round=args.samples, completion_mode='independent',
        include_candidate_diff=False)

    def run(job):
        item, sample = job
        name = f'item{item["item_index"]}-sample{sample}'
        prompt = json.loads({f['path']: f['content'] for f in item['files']}['/task/prompt.json'])
        started, clock = now(), time.monotonic()
        try:
            response = chat(args.base_url, args.model, prompt, args.temperature, args.max_tokens, args.timeout)
        except (urllib.error.URLError, TimeoutError, OSError, ValueError, KeyError) as exc:
            return item['instance_id'], sample, None, f'model call failed: {exc}'
        result = session.evaluate(
            submission_id=name, item_index=item['item_index'], round_index=0,
            generation_index=sample + 1, group_id=f'item{item["item_index"]}', files={'response.txt': response},
            prompt=prompt, response=response, model_started_at=started, model_finished_at=now(),
            model_elapsed_seconds=time.monotonic() - clock, sample_id=f'item{item["item_index"]}',
            generation_id=name)
        return item['instance_id'], sample, result, None

    try:
        items = session.export_inputs()['items']
        jobs = [(item, sample) for item in items for sample in range(args.samples)]
        with ThreadPoolExecutor(max_workers=args.jobs) as pool:
            results = list(pool.map(run, jobs))
        session.finish_context()
    finally:
        session.close()
    for instance_id, sample, result, error in results:
        if error:
            show(f'{instance_id} sample {sample}: no completion', error)
        else:
            show(f'{instance_id} sample {sample}: score {result["score"]} ({result["failure_kind"] or "passed"})',
                 result.get('text') or '')
    scores = [result['score'] for _, _, result, error in results if not error]
    show('Summary', {'completions_scored': len(scores), 'model_call_failures': len(results) - len(scores),
                     'mean_score': sum(scores) / len(scores) if scores else None, 'records': str(workspaces)})


if __name__ == '__main__':
    main()

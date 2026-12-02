#!/usr/bin/env python3
"""Browse a Dataset without running any EDA: splits, a seeded sample and the files a model sees.

Needs only the Python dependencies and the restored data pack (no Docker).

    python3 examples/00_browse_dataset.py
    python3 examples/00_browse_dataset.py --dataset data/datasets/chipseek-rl/dataset.yaml
"""
from __future__ import annotations

from _common import load_dataset, parser, show


def main() -> None:
    arguments = parser(__doc__.splitlines()[0])
    arguments.add_argument('--batch-size', type=int, default=3)
    args = arguments.parse_args()
    dataset = load_dataset(args.dataset)
    document = dataset.document
    show('Dataset', {'id': dataset.dataset_id, 'usage': document['usage'], 'types': document['types'],
                     'eda_scope': document['eda_scope'],
                     'splits': {name: len(members) for name, members in document['splits'].items()}})

    # Sampling is deterministic: the same Dataset, split, size and seed give the same batch.
    batch = dataset.sample(split=args.split, batch_size=args.batch_size, seed=args.seed)
    show(f'Batch {batch.batch_id}', [item['instance_id'] for item in batch.items])

    # What the model sees: the Instance's declared Agent files. Hidden oracles stay private.
    for path, text in dataset.agent_files(batch.items[0]['instance_id']).items():
        show(f'{path} ({len(text)} characters)', text[:800] + ('\n...' if len(text) > 800 else ''))


if __name__ == '__main__':
    main()

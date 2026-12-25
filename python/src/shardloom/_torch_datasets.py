# SPDX-License-Identifier: Apache-2.0
"""Optional PyTorch edge. Keep worker classes importable by spawn."""

from __future__ import annotations

from torch.utils.data import Dataset, IterableDataset, get_worker_info

from ._model_datasets import IndexedDataset, StreamingDataset


class TorchStream(IterableDataset):
    def __init__(self, dataset: StreamingDataset) -> None:
        self._dataset = dataset

    def __iter__(self):
        # A live result is one ordered source. Re-executing an opaque factory
        # in each worker could duplicate effects or combine different epochs.
        worker = get_worker_info()
        if worker is not None and worker.id != 0:
            return iter(())
        return iter(self._dataset)


class TorchIndex(Dataset):
    def __init__(self, dataset: IndexedDataset) -> None:
        self._dataset = dataset

    def __len__(self) -> int:
        return len(self._dataset)

    def __getitem__(self, index):
        return self._dataset[index]

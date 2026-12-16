# Copyright 2025 Bosutech XXI S.L.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import logging
import os
from collections.abc import Callable, Iterator
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow as pa  # type: ignore[import-untyped]

from nucliadb_dataset.streamer import Streamer
from nucliadb_dataset.tasks import (
    ACTUAL_PARTITION,
    TASK_DEFINITIONS,
    TASK_DEFINITIONS_REVERSE,
    Task,
)
from nucliadb_models.entities import KnowledgeBoxEntities
from nucliadb_models.labels import KnowledgeBoxLabels
from nucliadb_models.resource import KnowledgeBoxObj
from nucliadb_models.trainset import TrainSet as TrainSetModel
from nucliadb_models.trainset import TrainSetPartitions
from nucliadb_protos.dataset_pb2 import TrainSet as TrainSetPB
from nucliadb_sdk.v2.sdk import NucliaDB

logger = logging.getLogger("nucliadb_dataset")

CHUNK_SIZE = 5 * 1024 * 1024


@dataclass
class LabelSetCount:
    count: int
    labels: dict[str, int] = field(default_factory=dict)


class NucliaDataset:
    labels: KnowledgeBoxLabels | None
    entities: KnowledgeBoxEntities | None

    def __new__(cls, *args, **kwargs):
        if cls is NucliaDataset:
            raise TypeError(f"'{cls.__name__}' can't be instantiated, use its child classes")
        return super().__new__(cls)

    def __init__(
        self,
        base_path: str | None = None,
    ):
        if base_path is None:
            base_path = os.getcwd()
        self.base_path = base_path
        self.mappings: list[Callable] = []

        self.labels = None
        self.entities = None
        self.folder = None

    def iter_all_partitions(self, force=False) -> Iterator[tuple[str, str]]:
        partitions = self.get_partitions()
        for index, partition in enumerate(partitions):
            logger.info(f"Reading partition {partition} {index}/{len(partitions)}")
            filename = self.read_partition(partition, ACTUAL_PARTITION, force)
            logger.info(f"Done reading partition {partition}")
            yield partition, filename

    def read_all_partitions(self, force=False, path: str | None = None) -> list[str]:
        partitions = self.get_partitions()
        result = []
        for index, partition in enumerate(partitions):
            logger.info(f"Reading partition {partition} {index}/{len(partitions)}")
            filename = self.read_partition(partition, force=force, path=path)
            result.append(filename)
            logger.info(f"Done reading partition {partition}")
        return result

    def get_partitions(self):
        raise NotImplementedError()

    def read_partition(
        self,
        partition_id: str,
        filename: str | None = None,
        force: bool = False,
        path: str | None = None,
    ):
        raise NotImplementedError()


class NucliaDBDataset(NucliaDataset):
    def __init__(
        self,
        sdk: NucliaDB,
        kbid: str,
        task: Task | None = None,
        labels: list[str] | None = None,
        trainset: TrainSetPB | TrainSetModel | None = None,
        base_path: str | None = None,
        search_sdk: NucliaDB | None = None,
        reader_sdk: NucliaDB | None = None,
        *,
        timeout: float | None = None,
    ):
        super().__init__(base_path)

        if labels is None:
            labels = []

        task_definition = None
        if trainset is None and task is not None:
            task_definition = TASK_DEFINITIONS.get(task)
            if task_definition is None:
                raise KeyError("Not a valid task")
            trainset = TrainSetPB(type=task_definition.proto)
            if task_definition.labels:
                trainset.filter.labels.extend(labels)
        elif trainset is not None:
            task_definition = TASK_DEFINITIONS_REVERSE.get(trainset.type)
        elif trainset is None and task is None:
            raise AttributeError("Trainset or task needs to be defined")

        if trainset is None or task_definition is None:
            raise AttributeError("Trainset could not be defined")

        self.kbid = kbid
        self.trainset = trainset
        self.task_definition = task_definition
        self.train_sdk = sdk
        self.timeout = timeout
        if search_sdk is None:
            self.search_sdk = sdk
        else:
            self.search_sdk = search_sdk

        if reader_sdk is None:
            self.reader_sdk = sdk
        else:
            self.reader_sdk = reader_sdk
        self._set_schema(self.task_definition.schema)
        self._set_mappings(self.task_definition.mapping)

    def _map(self, batch: Any):
        for func in self.mappings:
            batch = func(batch, self.schema)
        return batch

    def get_streamer_for_partition(
        self,
        partition_id: str,
    ) -> Streamer:
        streamer = Streamer(
            self.trainset,
            reader_headers=self.train_sdk.headers,
            base_url=self.train_sdk.base_url,
            kbid=self.kbid,
            timeout=self.timeout,
        )
        streamer.initialize(partition_id)
        return streamer

    def _set_mappings(self, funcs: list[Callable[[Any, Any], tuple[Any, Any]]]):
        self.mappings = funcs

    def _set_schema(self, schema: pa.Schema):
        self.schema = schema

    def get_partitions(self) -> list[str]:
        """
        Get expected number of partitions from a live NucliaDB
        """
        partitions: TrainSetPartitions = self.train_sdk.trainset(kbid=self.kbid)
        if len(partitions.partitions) == 0:
            raise KeyError("There is no partitions")
        return partitions.partitions

    def read_partition(
        self,
        partition_id: str,
        filename: str | None = None,
        force: bool = False,
        path: str | None = None,
    ):
        """
        Export an arrow partition from a live NucliaDB and store it locally
        """
        if filename is None:
            filename = partition_id

        if path is not None:
            filename = f"{path}/{filename}.arrow"
        else:
            filename = f"{self.base_path}/{filename}.arrow"

        if os.path.exists(filename) and force is False:
            return filename

        filename_tmp = Path(f"{filename}.tmp")
        with closing(self.get_streamer_for_partition(partition_id)) as streamer:
            published = False
            try:
                logger.info(
                    f"Generating partition {partition_id} from {streamer.base_url} at {filename}"
                )
                with filename_tmp.open("wb") as sink, pa.ipc.new_stream(sink, self.schema) as writer:
                    for batch in streamer:
                        batch = self._map(batch)
                        if batch is None:
                            break
                        writer.write_batch(batch)
                logger.info("Finalizing partition")
                filename_tmp.replace(filename)
                published = True
            finally:
                if not published:
                    filename_tmp.unlink(missing_ok=True)
        return filename


def download_all_partitions(
    task: str,
    slug: str | None = None,
    kbid: str | None = None,
    nucliadb_base_url: str | None = "http://localhost:8080",
    path: str | None = None,
    sdk: NucliaDB | None = None,
    labels: list[str] | None = None,
):
    if sdk is None:
        sdk = NucliaDB(region="on-prem", url=nucliadb_base_url)

    if kbid is None and slug is not None:
        kb: KnowledgeBoxObj = sdk.get_knowledge_box_by_slug(slug=slug)
        kbid = kb.uuid

    if kbid is None:
        raise KeyError("Not a valid KB")

    task_obj = Task(task)
    fse = NucliaDBDataset(sdk=sdk, task=task_obj, labels=labels, base_path=path, kbid=kbid)
    return fse.read_all_partitions(path=path)

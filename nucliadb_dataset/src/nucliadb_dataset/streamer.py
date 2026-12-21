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

import requests

from nucliadb_models.trainset import TrainSet as TrainSetModel
from nucliadb_protos.dataset_pb2 import TrainSet as TrainSetPB

logger = logging.getLogger("nucliadb_dataset")

SIZE_BYTES = 4


class Streamer:
    resp: requests.Response | None
    stream_session: requests.Session | None

    def __init__(
        self,
        trainset: TrainSetPB | TrainSetModel,
        reader_headers: dict[str, str],
        base_url: str,
        kbid: str,
        *,
        timeout: float | None = None,
    ):
        self.reader_headers = reader_headers
        self.base_url = base_url
        self.trainset = trainset
        self.kbid = kbid
        self.timeout = timeout
        self.resp = None
        self.stream_session = None

    @property
    def initialized(self):
        return self.resp is not None

    def initialize(self, partition_id: str):
        session = self.stream_session = requests.Session()
        initialized = False
        try:
            session.headers.update(self.reader_headers)
            url = f"{self.base_url}/v1/kb/{self.kbid}/trainset/{partition_id}"
            if isinstance(self.trainset, TrainSetPB):
                # The legacy endpoint takes protobuf bytes instead of JSON.
                self.resp = session.post(
                    url, data=self.trainset.SerializeToString(), stream=True, timeout=self.timeout
                )
            elif isinstance(self.trainset, TrainSetModel):
                self.resp = session.post(
                    url, json=self.trainset.model_dump(), stream=True, timeout=self.timeout
                )
            else:  # pragma: no cover
                raise ValueError("Invalid trainset type")
            self.resp.raise_for_status()
            initialized = True
        finally:
            if not initialized:
                self.finalize()

    def finalize(self):
        response, session = self.resp, self.stream_session
        self.resp = None
        self.stream_session = None
        try:
            if response is not None:
                response.close()
        finally:
            if session is not None:
                session.close()

    def close(self) -> None:
        self.finalize()

    def __iter__(self):
        return self

    def read(self) -> bytes | None:
        assert self.resp is not None, "Streamer not initialized"
        header = self.resp.raw.read(4, decode_content=True)
        if header == b"":
            return None
        payload_size = int.from_bytes(header, byteorder="big", signed=False)
        data = self.resp.raw.read(payload_size)
        return data

    def __next__(self) -> bytes | None:
        payload = self.read()
        if payload in [None, b""]:
            logger.info("Streamer finished reading")
            raise StopIteration
        return payload

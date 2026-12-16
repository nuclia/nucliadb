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

from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread
from time import sleep
from unittest.mock import patch

import pyarrow as pa  # type: ignore[import-untyped]
import pytest
from requests import HTTPError, ReadTimeout
from urllib3 import HTTPConnectionPool
from urllib3.exceptions import ReadTimeoutError

from nucliadb_dataset.dataset import NucliaDataset, NucliaDBDataset
from nucliadb_models.trainset import TrainSet, TrainSetType
from nucliadb_protos.dataset_pb2 import FieldClassificationBatch, TaskType, TextLabel
from nucliadb_protos.dataset_pb2 import TrainSet as TrainSetPB
from nucliadb_sdk.v2.sdk import NucliaDB


def test_inst_base_class():
    try:
        NucliaDataset()
    except TypeError:
        pass
    else:
        raise AssertionError("Base class should'nt be instantiable")


@pytest.fixture
def partition_server() -> Iterator[tuple[str, Event, Event]]:
    payload = FieldClassificationBatch(data=[TextLabel(text="first row")]).SerializeToString()
    frame = len(payload).to_bytes(4, "big") + payload
    stalled = Event()
    stall_finished = Event()
    release = Event()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers["Content-Length"]))
            should_stall = self.path.endswith("/stalled")
            slow = self.path.endswith("/slow")
            frame_count = 4 if slow else 2 if should_stall else 1
            self.send_response(200)
            self.send_header("Content-Length", str(len(frame) * frame_count))
            self.end_headers()
            self.wfile.write(frame)
            self.wfile.flush()
            if should_stall:
                stalled.set()
                release.wait(timeout=5)
                stall_finished.set()
            elif slow:
                for _ in range(frame_count - 1):
                    sleep(0.2)
                    self.wfile.write(frame)
                    self.wfile.flush()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", stalled, stall_finished
        finally:
            release.set()
            server.shutdown()
            thread.join()


@pytest.mark.parametrize("json_trainset", [False, True], ids=["protobuf", "json"])
@pytest.mark.parametrize("existing", [False, True], ids=["new", "refresh"])
def test_partition_download_timeout(
    partition_server: tuple[str, Event, Event], tmp_path: Path, json_trainset: bool, existing: bool
):
    base_url, stalled, stall_finished = partition_server
    sdk = NucliaDB(region="on-prem", url=base_url)
    trainset: TrainSet | TrainSetPB
    if json_trainset:
        trainset = TrainSet(type=TrainSetType.FIELD_CLASSIFICATION)
    else:
        trainset = TrainSetPB(type=TaskType.FIELD_CLASSIFICATION)
    dataset = NucliaDBDataset(sdk, "kb", trainset=trainset, base_path=str(tmp_path), timeout=0.25)
    output = tmp_path / "partition.arrow"
    original = None
    if existing:
        assert Path(dataset.read_partition("complete", filename="partition")) == output
        with pa.ipc.open_stream(str(output)) as reader:
            assert reader.read_all().to_pylist() == [{"text": "first row", "labels": []}]
        original = output.read_bytes()
        assert Path(dataset.read_partition("stalled", filename="partition")) == output
        assert not stalled.is_set()

    with pytest.raises(ReadTimeoutError):
        dataset.read_partition("stalled", filename="partition", force=existing)

    assert stalled.is_set()
    assert not stall_finished.is_set()
    if original is not None:
        assert output.read_bytes() == original
        assert list(tmp_path.iterdir()) == [output]
    else:
        assert list(tmp_path.iterdir()) == []


def test_partition_download_timeout_is_not_a_transfer_deadline(
    partition_server: tuple[str, Event, Event], tmp_path: Path
):
    base_url, _, _ = partition_server
    sdk = NucliaDB(region="on-prem", url=base_url)
    dataset = NucliaDBDataset(
        sdk,
        "kb",
        trainset=TrainSet(type=TrainSetType.FIELD_CLASSIFICATION),
        base_path=str(tmp_path),
        timeout=0.5,
    )

    with pa.ipc.open_stream(dataset.read_partition("slow")) as reader:
        assert reader.read_all().num_rows == 4


@pytest.mark.parametrize(
    "failure,error",
    [
        ("post", ReadTimeout("opening stream")),
        ("status", HTTPError("checking status")),
        ("read", ReadTimeoutError(HTTPConnectionPool("localhost"), None, "reading stream")),
        (None, None),
    ],
    ids=["opening-error", "status-error", "read-error", "success"],
)
def test_partition_stream_closes_http_resources(
    tmp_path: Path, failure: str | None, error: ReadTimeout | HTTPError | ReadTimeoutError | None
):
    sdk = NucliaDB(region="on-prem", url="http://localhost")
    dataset = NucliaDBDataset(
        sdk, "kb", trainset=TrainSet(type=TrainSetType.FIELD_CLASSIFICATION), base_path=str(tmp_path)
    )
    with patch("nucliadb_dataset.streamer.requests.Session", autospec=True) as session_class:
        session = session_class.return_value
        session.headers = {}
        response = session.post.return_value
        response.raw.read.return_value = b""
        if failure == "post":
            session.post.side_effect = error
        elif failure == "status":
            response.raise_for_status.side_effect = error
        elif failure == "read":
            response.raw.read.side_effect = error

        if error is None:
            dataset.read_partition("partition")
            dataset.read_partition("partition")
        else:
            with pytest.raises(type(error)) as raised:
                dataset.read_partition("partition")
            assert raised.value is error

        session.post.assert_called_once()
        assert session.post.call_args.kwargs["timeout"] is None
        session.close.assert_called_once_with()
        if failure == "post":
            response.close.assert_not_called()
        else:
            response.close.assert_called_once_with()

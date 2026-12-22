# Copyright (C) 2021 Bosutech XXI S.L.
#
# nucliadb is offered under the AGPL v3.0 and as commercial software.
# For commercial licensing, contact us at info@nuclia.com.
#
# AGPL:
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as
# published by the Free Software Foundation, either version 3 of the
# License, or (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU Affero General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.
#
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from nucliadb.train.generators import (
    field_classifier,
    paragraph_classifier,
    sentence_classifier,
)
from nucliadb.train.generators.utils import label_in_labelset, split_label
from nucliadb_protos.dataset_pb2 import TrainSet


def test_label_in_labelset_matches_whole_segments():
    assert label_in_labelset("/l/news/sports", "/l/news")
    assert not label_in_labelset("/l/newsletter/weekly", "/l/news")
    assert not label_in_labelset("/l/news", "/l/news")


def test_split_label_keeps_slashes_in_the_label():
    assert split_label("/l/news/sports") == ("news", "sports")
    assert split_label("/l/answers/yes/no") == ("answers", "yes/no")


class FakeSearcher:
    """Streams one item with the given labels, whatever the request."""

    def __init__(self, labels: list[str]):
        self.item = SimpleNamespace(
            id="rid/t/field/0-10",
            uuid="rid",
            field="/t/field",
            labels=labels,
        )

    async def _stream(self):
        yield self.item

    def Paragraphs(self, request):
        return self._stream()

    def Documents(self, request):
        return self._stream()


def make_trainset(*labelsets: str) -> TrainSet:
    trainset = TrainSet()
    trainset.filter.labels.extend(labelsets)
    return trainset


ITEM_LABELS = ["/l/news/sports", "/l/newsletter/weekly", "/l/news/a/b"]


async def test_paragraph_classification_labels(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(
        paragraph_classifier, "get_nidx_searcher_client", lambda: FakeSearcher(ITEM_LABELS)
    )
    monkeypatch.setattr(paragraph_classifier, "get_paragraph", AsyncMock(return_value="text"))

    payloads = [
        payload
        async for payload in paragraph_classifier.generate_paragraph_classification_payloads(
            "kbid", make_trainset("news"), "shard"
        )
    ]

    assert [(label.labelset, label.label) for label in payloads[0].labels] == [
        ("news", "sports"),
        ("news", "a/b"),
    ]


async def test_field_classification_labels(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(field_classifier, "get_nidx_searcher_client", lambda: FakeSearcher(ITEM_LABELS))
    monkeypatch.setattr(field_classifier, "get_field_text", AsyncMock(return_value="text"))

    payloads = [
        payload
        async for payload in field_classifier.generate_field_classification_payloads(
            "kbid", make_trainset("news"), "shard"
        )
    ]

    assert [(label.labelset, label.label) for label in payloads[0].labels] == [
        ("news", "sports"),
        ("news", "a/b"),
    ]


async def test_sentence_classification_uses_every_labelset(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(
        sentence_classifier, "get_nidx_searcher_client", lambda: FakeSearcher(ITEM_LABELS)
    )
    monkeypatch.setattr(sentence_classifier, "get_sentences", AsyncMock(return_value=["a sentence"]))

    payloads = [
        payload
        async for payload in sentence_classifier.generate_sentence_classification_payloads(
            "kbid", make_trainset("news", "newsletter"), "shard"
        )
    ]

    assert sorted((label.labelset, label.label) for label in payloads[0].labels) == [
        ("news", "a/b"),
        ("news", "sports"),
        ("newsletter", "weekly"),
    ]

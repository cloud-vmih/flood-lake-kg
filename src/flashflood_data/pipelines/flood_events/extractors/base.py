"""Extractor boundary: providers emit mentions, never canonical events."""

from collections.abc import Mapping, Sequence
from typing import Protocol


class MentionExtractor(Protocol):
    name: str
    version: str

    def extract(self, document: Mapping[str, object]) -> Sequence[dict[str, object]]: ...

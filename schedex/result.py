import abc
import dataclasses as dc
import datetime as dt
from typing import Optional

import msgspec

from .serializer.json import decode_extra, encode_extra


class ResultNotFoundError(Exception):
    """
    Raised when a task result payload is not found in the result backend.
    """


@dc.dataclass(frozen=True)
class TaskResult:
    """
    Stored task result metadata.

    The result payload itself is stored in a result backend; the record holds a pointer to it.

    :param task_id: task identifier the result belongs to
    :param key: result payload key within the backend
    :param size: result payload size in bytes
    :param sha256: hex digest of the result payload
    :param created_at: timezone-aware result storing timestamp
    """

    task_id: str
    key: str
    size: int
    sha256: str
    created_at: dt.datetime


class TaskResultManager(abc.ABC):
    """
    Task result manager.
    """

    @abc.abstractmethod
    async def add_result(self, result: TaskResult) -> None:
        """
        Creates a new task result or replaces the existing one for the same task.

        :param result: task result to be stored
        """

    @abc.abstractmethod
    async def get_result(self, task_id: str) -> Optional[TaskResult]:
        """
        Returns a task result by the task identifier.

        :param task_id: task identifier
        :return: task result or `None` if the task has no result
        """

    @abc.abstractmethod
    async def remove_result(self, task_id: str) -> None:
        """
        Removes a task result by the task identifier.

        :param task_id: task identifier
        """


class ResultBackend(abc.ABC):
    """
    Result backend.

    Stores and retrieves task result payloads by key.
    """

    @abc.abstractmethod
    async def put(self, key: str, data: bytes) -> None:
        """
        Stores the payload by the key.

        :param key: payload key
        :param data: payload to be stored
        """

    @abc.abstractmethod
    async def get(self, key: str) -> bytes:
        """
        Returns the payload by the key.

        :param key: payload key
        :return: stored payload
        :raises ResultNotFoundError: if there is no payload stored by the key
        """

    @abc.abstractmethod
    async def delete(self, key: str) -> None:
        """
        Removes the payload by the key.

        :param key: payload key
        """


class ResultCodec[R](abc.ABC):
    """
    Task result codec.

    Encodes a task result into bytes and decodes it back.
    """

    @abc.abstractmethod
    def encode(self, value: R) -> bytes:
        """
        Encodes the task result into bytes.

        :param value: task result to be encoded
        :return: encoded task result
        """

    @abc.abstractmethod
    def decode(self, data: bytes) -> R:
        """
        Decodes the task result from bytes.

        :param data: encoded task result
        :return: decoded task result
        """


class JsonResultCodec[T](ResultCodec[T]):
    """
    MsgSpec JSON based task result codec.

    :param type: task result type
    """

    def __init__(self, type: type[T]):
        self._encoder = msgspec.json.Encoder(enc_hook=encode_extra)
        self._decoder = msgspec.json.Decoder(type=type, dec_hook=decode_extra)

    def encode(self, value: T) -> bytes:
        return self._encoder.encode(value)

    def decode(self, data: bytes) -> T:
        return self._decoder.decode(data)

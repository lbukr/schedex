import asyncio as aio
import contextlib as cl
import dataclasses as dc
import datetime as dt
import hashlib
import logging
from typing import Any, MutableMapping

import sqlalchemy as sa
import sqlalchemy.ext.asyncio as aiosa

import schedex as sx
import schedex.contrib.sqlalchemy as sxsa
from schedex.contrib.sqlalchemy import tables

AppState = MutableMapping[str, Any]
TaskLock = sxsa.SqlAlchemySfuTaskLock
Context = sx.Context[AppState, TaskLock]

tasks = sx.TaskRegistry[AppState, TaskLock]()


@dc.dataclass(frozen=True)
class SummarizeResult:
    total: int
    count: int


@tasks.task(name="summarize")
async def summarize_numbers(context: Context, *, numbers: list[int]) -> SummarizeResult:
    return SummarizeResult(total=sum(numbers), count=len(numbers))


class InMemoryResultBackend(sx.ResultBackend):
    """
    In-memory result backend; a real application would use S3 or a similar storage.
    """

    def __init__(self) -> None:
        self._storage: dict[str, bytes] = {}

    async def put(self, key: str, data: bytes) -> None:
        self._storage[key] = data

    async def get(self, key: str) -> bytes:
        try:
            return self._storage[key]
        except KeyError:
            raise sx.ResultNotFoundError(key) from None

    async def delete(self, key: str) -> None:
        self._storage.pop(key, None)


async def read_task_result(
    session_maker: aiosa.async_sessionmaker[aiosa.AsyncSession],
    backend: sx.ResultBackend,
) -> SummarizeResult:
    """
    Waits until the task succeeds and reads its result.

    The result metadata is read from the scheduler storage, the payload is read from the
    result backend and decoded with the codec of the expected result type.
    """

    codec = sx.JsonResultCodec(SummarizeResult)
    deadline = dt.datetime.now(tz=dt.timezone.utc) + dt.timedelta(seconds=30)

    while True:
        async with session_maker() as session:
            stored_result = await session.scalar(
                sa.select(tables.TaskResult)
                .join(tables.Task, tables.TaskResult.task_id == tables.Task.id)
                .where(
                    tables.Task.task_name == "summarize",
                    tables.Task.status == sx.TaskStatus.Succeeded,
                )
            )

        if stored_result is not None:
            logging.info(
                "result metadata: key=%s, size=%d, sha256=%s, created_at=%s",
                stored_result.key,
                stored_result.size,
                stored_result.sha256,
                stored_result.created_at,
            )

            payload = await backend.get(stored_result.key)
            if hashlib.sha256(payload).hexdigest() != stored_result.sha256:
                raise RuntimeError("result payload checksum mismatch")

            return codec.decode(payload)

        if dt.datetime.now(tz=dt.timezone.utc) > deadline:
            raise TimeoutError("timed out waiting for the task result")

        await aio.sleep(0.5)


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s]: %(message)s")

    db_engine = aiosa.create_async_engine("postgresql+psycopg://user:password@localhost:5432/myapp")
    async with db_engine.begin() as conn:
        await conn.run_sync(sxsa.BaseModel.metadata.create_all)

    session_maker = aiosa.async_sessionmaker(db_engine)
    result_backend = InMemoryResultBackend()

    executor = sx.WorkerPoolExecutor(
        max_workers=1,
        state={},
        polling_interval=dt.timedelta(seconds=1),
        schedule_type=sx.PeriodicSchedule,
        task_registry=tasks,
        lock_manager=sxsa.SqlAlchemySfuLockManager(db_engine),
        result_backend=result_backend,
    )

    executor_task = aio.create_task(executor.run())

    async with sxsa.SqlAlchemyTransactionalScheduler(session_maker, schedule_type=sx.PeriodicSchedule) as scheduler:
        await scheduler.add_job(
            sx.Job(
                sx.PeriodicSchedule.after(dt.timedelta(0)),
                summarize_numbers.with_params(numbers=[1, 2, 3, 4, 5]),
            )
        )

    result = await read_task_result(session_maker, result_backend)
    logging.info("task result: total=%d, count=%d", result.total, result.count)

    executor_task.cancel()
    with cl.suppress(aio.CancelledError):
        await executor_task


aio.run(main())

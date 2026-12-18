# ruff: noqa: FBT003 # Boolean positional value in function call

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from itertools import chain, repeat
from typing import TYPE_CHECKING, TypeVar
from unittest.mock import AsyncMock, Mock, patch

import anyio
import pytest

from crawlee import ConcurrencySettings
from crawlee._utils.time import measure_time
from crawlee.autoscaling import AutoscaledPool, ConcurrencyConsumer
from crawlee.autoscaling._types import ConcurrencySystemInterface
from tests._utils import poll_until_condition

if TYPE_CHECKING:
    from collections.abc import Awaitable

    from crawlee.autoscaling import ConcurrencySystem


T = TypeVar('T')

CONSUMER = ConcurrencyConsumer(id='test-pool')


def future(value: T, /) -> Awaitable[T]:
    """Wrap a value in an already resolved future, for the pool's synchronous predicates."""
    f = asyncio.Future[T]()
    f.set_result(value)
    return f


async def test_refuses_inactive_system(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """The pool cannot start a system it does not own, so it refuses to run against one that was never entered."""
    pool = AutoscaledPool(
        concurrency_system=make_concurrency_system(),
        consumer=CONSUMER,
        run_task_function=lambda _: future(None),
        is_task_ready_function=lambda: future(True),
        is_finished_function=lambda: future(False),
    )

    with pytest.raises(RuntimeError, match='this pool borrows is not active'):
        await pool.run()


async def test_reports_system_concurrency() -> None:
    """Both concurrency numbers come from the system, so that a shared budget is reported as one."""
    concurrency_system = Mock(spec=ConcurrencySystemInterface)
    concurrency_system.desired_concurrency = 7
    concurrency_system.current_concurrency = 3

    pool = AutoscaledPool(
        concurrency_system=concurrency_system,
        consumer=CONSUMER,
        run_task_function=lambda _: future(None),
        is_task_ready_function=lambda: future(True),
        is_finished_function=lambda: future(False),
    )

    assert pool.concurrency_system is concurrency_system
    assert pool.desired_concurrency == 7
    assert pool.current_concurrency == 3

    # A pool that has not run yet has nothing of its own in flight, whatever the system reports.
    assert pool.own_concurrency == 0


async def test_retries_refused_booking() -> None:
    """A slot taken by another pool between the capacity check and the booking only defers the task."""
    concurrency_system = Mock(spec=ConcurrencySystemInterface)
    concurrency_system.active = True
    concurrency_system.has_capacity_for_task.return_value = True
    # Only the second booking attempt is accepted, so the first task start is refused and later retried.
    concurrency_system.try_register_task_start.side_effect = chain([False, True], repeat(False))
    run = AsyncMock()

    pool = AutoscaledPool(
        concurrency_system=concurrency_system,
        consumer=CONSUMER,
        run_task_function=run,
        is_task_ready_function=lambda: future(run.await_count < 1),
        is_finished_function=lambda: future(run.await_count >= 1),
    )

    await asyncio.wait_for(pool.run(), timeout=5)

    run.assert_awaited_once()
    assert concurrency_system.try_register_task_start.call_count >= 2


async def test_own_concurrency_excludes_others(
    make_concurrency_system: type[ConcurrencySystem],
) -> None:
    """A shared budget counts every booking, but a pool's own concurrency counts only the tasks it started."""
    release = asyncio.Event()

    async def run(_task_id: str) -> None:
        await release.wait()

    settings = ConcurrencySettings(min_concurrency=2, max_concurrency=2, desired_concurrency=2)

    async with make_concurrency_system(settings) as concurrency_system:
        # Another pool sharing the system holds one of the two slots.
        assert concurrency_system.try_register_task_start(ConcurrencyConsumer(id='other-pool'), '0')

        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(not release.is_set()),
            is_finished_function=lambda: future(release.is_set()),
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        try:
            assert await poll_until_condition(lambda: pool.own_concurrency == 1, timeout=5.0)

            assert pool.current_concurrency == 2
            assert pool.own_concurrency == 1
        finally:
            release.set()
            await asyncio.gather(pool_run_task, return_exceptions=True)


async def test_finishes_only_when_idle(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """The pool asks whether it's finished only while none of its tasks are in flight."""
    # The second task outlives the first, so the pool looks for new work while a task is still running.
    durations = iter([0.01, 0.1])
    own_concurrency_at_checks = list[int]()

    async def sleep(_task_id: str) -> None:
        await asyncio.sleep(next(durations))

    run = AsyncMock(side_effect=sleep)

    async def is_finished() -> bool:
        own_concurrency_at_checks.append(pool.own_concurrency)
        return True

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=AsyncMock(side_effect=chain([True, True], repeat(False))),
            is_finished_function=is_finished,
        )

        await asyncio.wait_for(pool.run(), timeout=5)

    assert run.await_count == 2
    assert own_concurrency_at_checks == [0]


async def test_finishes_while_system_saturated(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A pool out of work finishes even while another pool keeps a shared system saturated."""
    settings = ConcurrencySettings(min_concurrency=1, max_concurrency=1, desired_concurrency=1)
    is_task_ready = AsyncMock(return_value=False)

    async with make_concurrency_system(settings) as concurrency_system:
        # Another pool sharing the system holds the only slot.
        assert concurrency_system.try_register_task_start(ConcurrencyConsumer(id='other-pool'), '0')

        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=AsyncMock(),
            is_task_ready_function=is_task_ready,
            is_finished_function=lambda: future(True),
        )

        await asyncio.wait_for(pool.run(), timeout=5)

    # The pool never had capacity to ask for a task, so it finished from the saturated branch.
    is_task_ready.assert_not_awaited()


async def test_does_not_finish_while_paused(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A paused pool with no work left finishes only once it's resumed."""
    is_finished = AsyncMock(return_value=True)

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=AsyncMock(),
            is_task_ready_function=lambda: future(False),
            is_finished_function=is_finished,
        )
        await pool.pause()

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        try:
            await asyncio.sleep(0.1)
            is_finished.assert_not_awaited()

            pool.resume()
            await asyncio.wait_for(pool_run_task, timeout=5)
        finally:
            pool_run_task.cancel()
            await asyncio.gather(pool_run_task, return_exceptions=True)

    is_finished.assert_awaited_once()


@pytest.mark.parametrize(
    'timeout',
    [
        pytest.param(None, id='no-timeout'),
        pytest.param(timedelta(seconds=5), id='timeout-not-reached'),
    ],
)
async def test_pause_waits_for_running_tasks(
    make_concurrency_system: type[ConcurrencySystem], *, timeout: timedelta | None
) -> None:
    """`pause` returns once the tasks in progress finish, also when they finish within its `timeout`."""
    release = asyncio.Event()

    async def wait_for_release(_task_id: str) -> None:
        await release.wait()

    settings = ConcurrencySettings(min_concurrency=2, max_concurrency=2, desired_concurrency=2)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=AsyncMock(side_effect=wait_for_release),
            is_task_ready_function=lambda: future(True),
            is_finished_function=lambda: future(False),
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        try:
            assert await poll_until_condition(lambda: pool.own_concurrency == 2)

            pause_task = asyncio.create_task(pool.pause(timeout=timeout), name='pause task')
            await asyncio.sleep(0.1)
            assert not pause_task.done()

            release.set()
            await asyncio.wait_for(pause_task, timeout=5)

            assert pool.own_concurrency == 0
        finally:
            release.set()
            pool_run_task.cancel()
            await asyncio.gather(pool_run_task, return_exceptions=True)


async def test_repeated_pause_waits(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A `pause` on a pool that's already paused waits for the tasks in progress too."""
    release = asyncio.Event()

    async def wait_for_release(_task_id: str) -> None:
        await release.wait()

    settings = ConcurrencySettings(min_concurrency=1, max_concurrency=1, desired_concurrency=1)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=AsyncMock(side_effect=wait_for_release),
            is_task_ready_function=lambda: future(True),
            is_finished_function=lambda: future(False),
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        try:
            assert await poll_until_condition(lambda: pool.own_concurrency == 1)

            first_pause = asyncio.create_task(pool.pause(), name='first pause task')
            second_pause = asyncio.create_task(pool.pause(), name='second pause task')
            await asyncio.sleep(0.1)
            assert not second_pause.done()

            release.set()
            await asyncio.wait_for(asyncio.gather(first_pause, second_pause), timeout=5)
        finally:
            release.set()
            pool_run_task.cancel()
            await asyncio.gather(pool_run_task, return_exceptions=True)


async def test_pause_times_out(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A `pause` that its tasks outlast raises `TimeoutError`, and the pool stays paused."""
    release = asyncio.Event()

    async def wait_for_release(_task_id: str) -> None:
        await release.wait()

    run = AsyncMock(side_effect=wait_for_release)
    settings = ConcurrencySettings(min_concurrency=1, max_concurrency=1, desired_concurrency=1)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(True),
            is_finished_function=lambda: future(False),
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        try:
            assert await poll_until_condition(lambda: pool.own_concurrency == 1)

            with pytest.raises(TimeoutError, match='did not finish'):
                await pool.pause(timeout=timedelta(milliseconds=50))

            release.set()
            assert await poll_until_condition(lambda: pool.own_concurrency == 0)
            await asyncio.sleep(0.1)
            run.assert_awaited_once()
        finally:
            release.set()
            pool_run_task.cancel()
            await asyncio.gather(pool_run_task, return_exceptions=True)


async def test_resume_during_pause(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A `pause` overtaken by `resume` returns once the tasks it found finish, while newer tasks keep running."""
    first_release = asyncio.Event()
    later_release = asyncio.Event()

    async def wait_for_release(task_id: str) -> None:
        release = first_release if task_id == '0' else later_release
        await release.wait()

    run = AsyncMock(side_effect=wait_for_release)
    settings = ConcurrencySettings(min_concurrency=1, max_concurrency=1, desired_concurrency=1)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(True),
            is_finished_function=lambda: future(False),
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        try:
            assert await poll_until_condition(lambda: pool.own_concurrency == 1)

            pause_task = asyncio.create_task(pool.pause(), name='pause task')
            await asyncio.sleep(0.1)
            pool.resume()

            first_release.set()
            await asyncio.wait_for(pause_task, timeout=5)

            assert await poll_until_condition(lambda: run.await_count == 2)
            assert pool.own_concurrency == 1
        finally:
            first_release.set()
            later_release.set()
            pool_run_task.cancel()
            await asyncio.gather(pool_run_task, return_exceptions=True)


@pytest.mark.parametrize(
    'is_ready',
    [
        pytest.param(True, id='task-ready'),
        pytest.param(False, id='no-task-ready'),
    ],
)
async def test_pause_during_readiness_check(
    make_concurrency_system: type[ConcurrencySystem], *, is_ready: bool
) -> None:
    """A pool paused while `is_task_ready_function` was awaited neither starts a task nor asks if it's finished."""
    checking = asyncio.Event()
    answer = asyncio.Event()

    async def answer_after_pause() -> bool:
        checking.set()
        await answer.wait()
        return is_ready

    run = AsyncMock()
    is_finished = AsyncMock(return_value=False)

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=AsyncMock(side_effect=answer_after_pause),
            is_finished_function=is_finished,
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        try:
            await asyncio.wait_for(checking.wait(), timeout=5)
            await pool.pause()

            answer.set()
            await asyncio.sleep(0.1)
            run.assert_not_awaited()
            is_finished.assert_not_awaited()
        finally:
            pool_run_task.cancel()
            await asyncio.gather(pool_run_task, return_exceptions=True)


async def test_pause_during_finish_check(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A pool paused while `is_finished_function` was awaited finishes only once it's resumed."""
    checking = asyncio.Event()
    answer = asyncio.Event()

    async def answer_after_pause() -> bool:
        checking.set()
        await answer.wait()
        return True

    is_finished = AsyncMock(side_effect=answer_after_pause)

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=AsyncMock(),
            is_task_ready_function=lambda: future(False),
            is_finished_function=is_finished,
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        try:
            await asyncio.wait_for(checking.wait(), timeout=5)
            await pool.pause()

            answer.set()
            await asyncio.sleep(0.1)
            assert not pool_run_task.done()

            pool.resume()
            await asyncio.wait_for(pool_run_task, timeout=5)
        finally:
            pool_run_task.cancel()
            await asyncio.gather(pool_run_task, return_exceptions=True)

    assert is_finished.await_count == 2


async def test_notify_wakes_pool(
    make_concurrency_system: type[ConcurrencySystem], monkeypatch: pytest.MonkeyPatch
) -> None:
    """`notify` makes the pool look for a ready task at once, not at its next periodic check."""
    # Longer than the test's timeout, so only `notify` can wake the pool in time.
    monkeypatch.setattr(AutoscaledPool, '_POLL_INTERVAL', timedelta(hours=1))
    run = AsyncMock()
    is_task_ready = AsyncMock(return_value=False)

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=is_task_ready,
            is_finished_function=lambda: future(run.await_count == 1),
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        try:
            assert await poll_until_condition(lambda: is_task_ready.await_count == 1)

            is_task_ready.side_effect = chain([True], repeat(False))
            pool.notify()
            await asyncio.wait_for(pool_run_task, timeout=5)
        finally:
            pool_run_task.cancel()
            await asyncio.gather(pool_run_task, return_exceptions=True)

    run.assert_awaited_once()


async def test_notify_without_run() -> None:
    """`notify` on a pool that isn't running has nothing to wake, so it does nothing."""
    pool = AutoscaledPool(
        concurrency_system=Mock(spec=ConcurrencySystemInterface),
        consumer=CONSUMER,
        run_task_function=AsyncMock(),
        is_task_ready_function=AsyncMock(),
        is_finished_function=AsyncMock(),
    )

    pool.notify()


@pytest.mark.run_alone
async def test_runs_concurrently(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """The pool fills the whole budget the system allows, rather than running the tasks one after another."""
    done_count = 0
    running_count = 0
    max_running_count = 0

    async def run(_task_id: str) -> None:
        nonlocal done_count, running_count, max_running_count
        running_count += 1
        max_running_count = max(max_running_count, running_count)
        await asyncio.sleep(0.1)
        running_count -= 1
        done_count += 1

    settings = ConcurrencySettings(min_concurrency=10, max_concurrency=10)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(done_count < 10),
            is_finished_function=lambda: future(done_count >= 10),
        )

        await pool.run()

    # Assert the tasks actually ran concurrently by checking the peak number that overlapped in time.
    # A sequential (or only partially concurrent) pool would peak below the configured concurrency.
    assert max_running_count == 10
    assert done_count >= 10


async def test_books_one_task_per_ready_item(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A booked task takes its work before the pool checks readiness again, so one ready item gets one task."""
    pending = ['item']

    async def take(_task_id: str) -> None:
        # Taken before the first await, as a request queue marks a fetched request as in progress.
        if pending:
            pending.pop()
        await asyncio.sleep(0.05)

    run = AsyncMock(side_effect=take)

    async with make_concurrency_system(
        ConcurrencySettings(desired_concurrency=10, max_concurrency=10)
    ) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(bool(pending)),
            is_finished_function=lambda: future(not pending),
        )

        await asyncio.wait_for(pool.run(), timeout=5)

    assert run.await_count == 1


async def test_passes_task_id_to_task(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """Every task runs and returns its slot under the id it was booked with, and concurrent tasks get different ids."""
    task_ids = list[str]()

    async def run(task_id: str) -> None:
        task_ids.append(task_id)
        await asyncio.sleep(0.05)

    async with make_concurrency_system(
        ConcurrencySettings(min_concurrency=3, max_concurrency=3, desired_concurrency=3)
    ) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(len(task_ids) < 3),
            is_finished_function=lambda: future(len(task_ids) >= 3),
        )

        with (
            patch.object(
                concurrency_system, 'try_register_task_start', wraps=concurrency_system.try_register_task_start
            ) as try_register_task_start,
            patch.object(
                concurrency_system, 'register_task_end', wraps=concurrency_system.register_task_end
            ) as register_task_end,
        ):
            await pool.run()

    booked_ids = [booking.args[1] for booking in try_register_task_start.call_args_list]
    released_ids = [release.args[1] for release in register_task_end.call_args_list]

    assert len(set(task_ids)) == 3
    assert sorted(booked_ids) == sorted(task_ids)
    assert sorted(released_ids) == sorted(task_ids)


async def test_abort_works(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """An abort interrupts the tasks in progress, and their slots are back by the time `abort` and `run` return."""

    async def run(_task_id: str) -> None:
        await asyncio.sleep(60)

    settings = ConcurrencySettings(min_concurrency=10, max_concurrency=10)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(True),
            is_finished_function=lambda: future(False),
        )

        async def run_pool() -> int:
            await pool.run()
            return pool.current_concurrency

        with measure_time() as elapsed:
            run_task = asyncio.create_task(run_pool(), name='pool run task')
            await asyncio.sleep(0.1)
            assert pool.current_concurrency == 10
            await pool.abort()
            assert pool.current_concurrency == 0
            assert await run_task == 0

    assert elapsed.wall is not None
    assert elapsed.wall < 5


async def test_aborted_run_books_no_task(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A task that turns ready only once an abort has decided the run isn't booked."""
    abort_tasks = list[asyncio.Task]()

    async def is_task_ready() -> bool:
        # Abort while this check is pending.
        abort_tasks.append(asyncio.create_task(pool.abort()))
        await asyncio.sleep(0)
        return True

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=AsyncMock(),
            is_task_ready_function=is_task_ready,
            is_finished_function=lambda: future(False),
        )

        with patch.object(
            concurrency_system, 'try_register_task_start', wraps=concurrency_system.try_register_task_start
        ) as try_register_task_start:
            await pool.run()
        await asyncio.gather(*abort_tasks)

        try_register_task_start.assert_not_called()


async def test_repeated_abort_cancels_once(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A repeated abort waits for the run to end without cancelling the tasks in progress again."""
    worker_started = asyncio.Event()
    worker_unwinding = asyncio.Event()
    release_worker = asyncio.Event()
    finish_cleanup = Mock()

    async def run(_task_id: str) -> None:
        worker_started.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            # The cleanup outlasts the first cancel, so that a second one would interrupt it.
            worker_unwinding.set()
            await release_worker.wait()
            finish_cleanup()
            raise

    settings = ConcurrencySettings(min_concurrency=1, max_concurrency=1, desired_concurrency=1)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(not worker_started.is_set()),
            is_finished_function=lambda: future(False),
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        await worker_started.wait()
        first_abort = asyncio.create_task(pool.abort(), name='first abort task')
        await worker_unwinding.wait()
        second_abort = asyncio.create_task(pool.abort(), name='second abort task')
        # Let the second abort start before the worker's cleanup ends.
        await asyncio.sleep(0)
        assert not second_abort.done()
        release_worker.set()

        await asyncio.wait_for(asyncio.gather(first_abort, second_abort), timeout=5)
        await pool_run_task

    finish_cleanup.assert_called_once()


@pytest.mark.parametrize(
    'in_child_task',
    [
        pytest.param(False, id='in-task'),
        pytest.param(True, id='in-child-task'),
    ],
)
async def test_abort_from_task_cleanup_returns(
    make_concurrency_system: type[ConcurrencySystem], *, in_child_task: bool
) -> None:
    """An abort from the cancel cleanup of a task's work returns at once, since the run waits for that task."""
    worker_started = asyncio.Event()
    inner_abort_returned = Mock()

    async def work() -> None:
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            await pool.abort()
            inner_abort_returned()
            raise

    async def run(_task_id: str) -> None:
        worker_started.set()
        if in_child_task:
            # Run the work in a task of its own, as `asyncio.wait_for` with a timeout does on Python 3.11.
            await asyncio.create_task(work())
        else:
            await work()

    settings = ConcurrencySettings(min_concurrency=1, max_concurrency=1, desired_concurrency=1)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(not worker_started.is_set()),
            is_finished_function=lambda: future(False),
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        await worker_started.wait()
        await asyncio.wait_for(pool.abort(), timeout=5)
        await pool_run_task

    inner_abort_returned.assert_called_once()


async def test_abort_from_task_waits(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """An abort from a task's work outside its cancel cleanup waits, so the run cancels the task there."""
    abort_returned = Mock()

    async def run(_task_id: str) -> None:
        await pool.abort()
        abort_returned()

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=AsyncMock(side_effect=chain([True], repeat(False))),
            is_finished_function=lambda: future(False),
        )

        await asyncio.wait_for(pool.run(), timeout=5)

    abort_returned.assert_not_called()


async def test_abort_from_caller_cleanup_waits(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """An abort from the cancel cleanup of a task outside the pool waits until the run ends."""
    checked = asyncio.Event()
    run_done_on_return = Mock()

    async def is_task_ready() -> bool:
        checked.set()
        return False

    async def abort_on_cancel() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await pool.abort()
            run_done_on_return(pool_run_task.done())
            raise

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=AsyncMock(),
            is_task_ready_function=is_task_ready,
            is_finished_function=lambda: future(False),
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        caller_task = asyncio.create_task(abort_on_cancel(), name='caller task')
        await asyncio.wait_for(checked.wait(), timeout=5)
        caller_task.cancel()
        await asyncio.wait([caller_task, pool_run_task], timeout=5)

    run_done_on_return.assert_called_once_with(True)


async def test_abort_after_failure_cancels_tasks(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """An abort after a task failure cancels the tasks still in progress, and `run` raises the failure."""
    started = list[str]()

    async def run(task_id: str) -> None:
        started.append(task_id)
        if task_id == '1':
            raise RuntimeError('Scheduled crash')
        await asyncio.sleep(60)

    settings = ConcurrencySettings(min_concurrency=2, max_concurrency=2, desired_concurrency=2)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(len(started) < 2),
            is_finished_function=lambda: future(False),
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        try:
            # Task 1 has failed the run, and `run` waits for task 0.
            assert await poll_until_condition(lambda: len(started) == 2 and pool.own_concurrency == 1, timeout=5.0)

            await asyncio.wait_for(pool.abort(), timeout=5)
            assert pool_run_task.done()
            with pytest.raises(RuntimeError, match='Scheduled crash'):
                await pool_run_task
        finally:
            pool_run_task.cancel()
            await asyncio.gather(pool_run_task, return_exceptions=True)


async def test_abort_without_run_does_nothing() -> None:
    """`abort` on a pool that isn't running has nothing to interrupt, so it does nothing."""
    pool = AutoscaledPool(
        concurrency_system=Mock(spec=ConcurrencySystemInterface),
        consumer=CONSUMER,
        run_task_function=AsyncMock(),
        is_task_ready_function=AsyncMock(),
        is_finished_function=AsyncMock(),
    )

    await pool.abort()


async def test_abort_logs_no_error(
    make_concurrency_system: type[ConcurrencySystem], caplog: pytest.LogCaptureFixture
) -> None:
    """An abort cancels the pool's scheduling loop without logging the cancellation as an error."""
    checked = asyncio.Event()

    async def is_task_ready() -> bool:
        checked.set()
        return False

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=AsyncMock(),
            is_task_ready_function=is_task_ready,
            is_finished_function=lambda: future(False),
        )

        with caplog.at_level(logging.ERROR, logger='crawlee.autoscaling._autoscaled_pool'):
            pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
            await asyncio.wait_for(checked.wait(), timeout=5)
            await pool.abort()
            await pool_run_task

    assert 'Unpropagated exception in worker task orchestrator' not in caplog.text


async def test_propagates_exceptions(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A failing task stops the pool, returns its slot, and its error reaches the caller of `run`."""
    done_count = 0

    async def run(_task_id: str) -> None:
        await asyncio.sleep(0.1)
        nonlocal done_count
        done_count += 1

        if done_count > 5:
            raise RuntimeError('Scheduled crash')

    settings = ConcurrencySettings(min_concurrency=10, max_concurrency=10)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(done_count < 20),
            is_finished_function=lambda: future(done_count >= 20),
        )

        with pytest.raises(RuntimeError, match=r'Scheduled crash'):
            await pool.run()

        assert concurrency_system.current_concurrency == 0

    assert done_count < 20


async def test_failure_awaits_running_tasks(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A failing task reaches the caller of `run` only after the tasks still running have finished."""
    # The others finish out of the order they started in, so the list of running tasks shrinks unevenly.
    durations = {'0': 0.05, '1': 0.3, '2': 0.1}
    started = list[str]()
    finished = list[str]()

    async def run(task_id: str) -> None:
        started.append(task_id)
        if task_id == '3':
            raise RuntimeError('Scheduled crash')

        await asyncio.sleep(durations[task_id])
        finished.append(task_id)

    settings = ConcurrencySettings(min_concurrency=4, max_concurrency=4, desired_concurrency=4)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(len(started) < 4),
            is_finished_function=lambda: future(False),
        )

        with pytest.raises(RuntimeError, match=r'Scheduled crash'):
            await pool.run()

        assert sorted(finished) == ['0', '1', '2']
        assert concurrency_system.current_concurrency == 0


async def test_decided_run_starts_no_task(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A task that turns ready only once another task has failed the run isn't started."""
    started = list[str]()
    ready = asyncio.Future[bool]()

    async def run(task_id: str) -> None:
        started.append(task_id)
        # Resolves the pending readiness check in the loop iteration that handles this failure, so the pool resumes on
        # a decided run before `run` can cancel it.
        asyncio.get_running_loop().call_soon(ready.set_result, True)
        raise RuntimeError('Scheduled crash')

    settings = ConcurrencySettings(min_concurrency=2, max_concurrency=2, desired_concurrency=2)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=Mock(side_effect=chain([future(True)], repeat(ready))),
            is_finished_function=lambda: future(False),
        )

        with pytest.raises(RuntimeError, match=r'Scheduled crash'):
            await pool.run()

    assert started == ['0']


async def test_second_task_error_logged(
    make_concurrency_system: type[ConcurrencySystem], caplog: pytest.LogCaptureFixture
) -> None:
    """A task error that arrives once another task has failed the run is logged, as `run` raises only the first."""

    async def run(task_id: str) -> None:
        raise RuntimeError(f'Crash in task {task_id}')

    settings = ConcurrencySettings(min_concurrency=2, max_concurrency=2, desired_concurrency=2)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(True),
            is_finished_function=lambda: future(False),
        )

        with (
            caplog.at_level(logging.ERROR, logger='crawlee.autoscaling._autoscaled_pool'),
            pytest.raises(RuntimeError, match='Crash in task 0'),
        ):
            await asyncio.wait_for(pool.run(), timeout=5)

    logged_errors = [(record.getMessage(), str(record.exc_info[1])) for record in caplog.records if record.exc_info]
    assert ('Unpropagated exception in worker task', 'Crash in task 1') in logged_errors


async def test_orchestrator_error_awaits_workers(
    make_concurrency_system: type[ConcurrencySystem],
) -> None:
    """A scheduling error reaches the caller only after the worker tasks that were still running have finished."""
    worker_started = asyncio.Event()
    worker_finished = asyncio.Event()
    check_failed = asyncio.Event()
    release_worker = asyncio.Event()
    checks = 0

    async def run(_task_id: str) -> None:
        worker_started.set()
        await release_worker.wait()
        worker_finished.set()

    async def is_task_ready() -> bool:
        nonlocal checks
        checks += 1
        if checks > 1:
            await worker_started.wait()
            check_failed.set()
            raise RuntimeError('Queue status unavailable')
        return True

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=is_task_ready,
            is_finished_function=lambda: future(False),
        )
        pool_run_task = asyncio.create_task(pool.run())
        try:
            await asyncio.wait_for(check_failed.wait(), timeout=5)
            # Give `run` the time to return, which it would if it didn't wait for the worker.
            await asyncio.sleep(0.1)
            assert not pool_run_task.done()
            release_worker.set()
            with pytest.raises(RuntimeError, match='Queue status unavailable'):
                await asyncio.wait_for(pool_run_task, timeout=5)
            assert worker_finished.is_set()
        finally:
            release_worker.set()
            await asyncio.gather(pool_run_task, return_exceptions=True)


async def test_orchestrator_error_logged_on_cancel(
    make_concurrency_system: type[ConcurrencySystem], caplog: pytest.LogCaptureFixture
) -> None:
    """A scheduling error raised while the run is being cancelled is logged, as the cancelled result cannot carry it."""

    async def is_finished() -> bool:
        pool_run_task.cancel()
        raise RuntimeError('Queue status unavailable')

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=lambda _: future(None),
            is_task_ready_function=lambda: future(False),
            is_finished_function=is_finished,
        )

        with caplog.at_level(logging.ERROR, logger='crawlee.autoscaling._autoscaled_pool'):
            pool_run_task = asyncio.create_task(pool.run())
            with pytest.raises(asyncio.CancelledError):
                await pool_run_task

    assert 'Unpropagated exception in worker task orchestrator' in caplog.text
    assert 'Queue status unavailable' in caplog.text


async def test_orchestrator_error_logged_on_failure(
    make_concurrency_system: type[ConcurrencySystem], caplog: pytest.LogCaptureFixture
) -> None:
    """A scheduling error held while a worker runs is logged when that worker fails the run."""
    worker_started = asyncio.Event()
    release_worker = asyncio.Event()
    checks = 0

    async def run(_task_id: str) -> None:
        worker_started.set()
        await release_worker.wait()
        raise RuntimeError('Scheduled crash')

    async def is_task_ready() -> bool:
        nonlocal checks
        checks += 1
        if checks > 1:
            await worker_started.wait()
            # The worker fails only once the pool holds this error and waits for it.
            release_worker.set()
            raise RuntimeError('Queue status unavailable')
        return True

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=is_task_ready,
            is_finished_function=lambda: future(False),
        )

        with (
            caplog.at_level(logging.ERROR, logger='crawlee.autoscaling._autoscaled_pool'),
            pytest.raises(RuntimeError, match='Scheduled crash'),
        ):
            await asyncio.wait_for(pool.run(), timeout=5)

    assert 'Unpropagated exception in worker task orchestrator' in caplog.text
    assert 'Queue status unavailable' in caplog.text


async def test_propagates_exceptions_after_finished(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A task that fails once no work is left still fails the run."""
    is_finished = AsyncMock(return_value=True)

    async def run(_task_id: str) -> None:
        await asyncio.sleep(0.1)
        raise RuntimeError('Scheduled crash')

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=AsyncMock(side_effect=chain([True], repeat(False))),
            is_finished_function=is_finished,
        )

        with pytest.raises(RuntimeError, match=r'Scheduled crash'):
            await asyncio.wait_for(pool.run(), timeout=5)

    # The pool never asked whether it was finished while the failing task was still running.
    is_finished.assert_not_awaited()


@pytest.mark.parametrize(
    ('raised', 'expected_error', 'match'),
    [
        pytest.param(
            TimeoutError('Fetching a session from the pool timed out after 10 seconds'),
            TimeoutError,
            r'Fetching a session from the pool timed out',
            id='timeout-error-propagates',
        ),
        pytest.param(
            asyncio.CancelledError(),
            RuntimeError,
            r'nothing cancelled the task',
            id='cancelled-error-fails-run',
        ),
    ],
)
async def test_propagates_task_function_error(
    make_concurrency_system: type[ConcurrencySystem],
    raised: BaseException,
    expected_error: type[Exception],
    match: str,
) -> None:
    """A `TimeoutError` or `CancelledError` raised by the task function fails the run instead of being swallowed."""
    started_count = 0

    async def run(_task_id: str) -> None:
        nonlocal started_count
        started_count += 1
        raise raised

    async with make_concurrency_system(
        ConcurrencySettings(min_concurrency=1, max_concurrency=1, desired_concurrency=1)
    ) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(started_count == 0),
            is_finished_function=lambda: future(started_count > 0),
        )

        with pytest.raises(expected_error, match=match):
            await pool.run()


@pytest.mark.parametrize(
    ('is_task_ready', 'is_finished'),
    [
        pytest.param(
            AsyncMock(side_effect=asyncio.CancelledError()),
            AsyncMock(return_value=False),
            id='readiness-check',
        ),
        pytest.param(
            AsyncMock(return_value=False),
            AsyncMock(side_effect=asyncio.CancelledError()),
            id='finish-check',
        ),
    ],
)
async def test_predicate_cancelled_error_fails_run(
    make_concurrency_system: type[ConcurrencySystem],
    is_task_ready: AsyncMock,
    is_finished: AsyncMock,
) -> None:
    """A `CancelledError` that a predicate raises while nothing cancels the pool fails the run."""
    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=AsyncMock(),
            is_task_ready_function=is_task_ready,
            is_finished_function=is_finished,
        )

        with pytest.raises(RuntimeError, match='nothing cancelled the task'):
            await pool.run()


async def test_allows_multiple_run_calls(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A finished pool can be run again against the same system."""
    done_count = 0

    async def run(_task_id: str) -> None:
        nonlocal done_count
        done_count += 1
        await asyncio.sleep(0.1)

    async with make_concurrency_system(
        ConcurrencySettings(min_concurrency=4, max_concurrency=4, desired_concurrency=4)
    ) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(done_count < 4),
            is_finished_function=lambda: future(done_count >= 4),
        )

        await pool.run()
        assert done_count == 4

        done_count = 0

        await pool.run()
        assert done_count == 4


async def test_cancel_scope_resets_run(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A run ended by an anyio cancel scope releases a waiting abort and leaves the pool free to run again."""
    worker_started = asyncio.Event()
    worker_unwinding = asyncio.Event()
    never_set = asyncio.Event()
    is_finished = AsyncMock(return_value=False)

    async def run(_task_id: str) -> None:
        worker_started.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            # Hold the worker until cancelled again, so that the cancel scope fires while the pool is still cleaning up.
            worker_unwinding.set()
            await never_set.wait()
            raise

    settings = ConcurrencySettings(min_concurrency=1, max_concurrency=1, desired_concurrency=1)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(not worker_started.is_set()),
            is_finished_function=is_finished,
        )
        cancel_scope = anyio.CancelScope()

        async def run_in_scope() -> None:
            with cancel_scope:
                await pool.run()

        pool_run_task = asyncio.create_task(run_in_scope(), name='pool run task')
        await worker_started.wait()
        abort_task = asyncio.create_task(pool.abort(), name='pool abort task')
        await worker_unwinding.wait()
        cancel_scope.cancel()

        await asyncio.wait_for(abort_task, timeout=5)
        await pool_run_task

        is_finished.return_value = True
        await asyncio.wait_for(pool.run(), timeout=5)


@pytest.mark.parametrize(
    ('end_run', 'expected_error'),
    [
        pytest.param('cancel', asyncio.CancelledError, id='cancelled-run'),
        pytest.param('fail', RuntimeError, id='failed-run'),
    ],
)
async def test_cancel_in_cleanup_cancels_all(
    make_concurrency_system: type[ConcurrencySystem],
    caplog: pytest.LogCaptureFixture,
    end_run: str,
    expected_error: type[BaseException],
) -> None:
    """A cancellation during the cleanup cancels every task in progress, and an error of the run wins over it."""
    task_count = 4 if end_run == 'fail' else 3
    on_cancel = Mock()

    async def run(task_id: str) -> None:
        if task_id == '3':
            raise RuntimeError('Scheduled crash')

        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            on_cancel()
            raise

    run_task_function = AsyncMock(side_effect=run)
    settings = ConcurrencySettings(
        min_concurrency=task_count, max_concurrency=task_count, desired_concurrency=task_count
    )

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run_task_function,
            is_task_ready_function=lambda: future(run_task_function.call_count < task_count),
            is_finished_function=lambda: future(False),
        )

        with caplog.at_level(logging.DEBUG, logger='crawlee'):
            pool_run_task = asyncio.create_task(pool.run(), name='pool run task')

            if end_run == 'cancel':
                assert await poll_until_condition(lambda: pool.own_concurrency == task_count)
                pool_run_task.cancel()

            assert await poll_until_condition(lambda: 'Waiting for remaining tasks to finish' in caplog.text)
            pool_run_task.cancel()
            done, _ = await asyncio.wait([pool_run_task], timeout=5)

        assert pool_run_task in done
        with pytest.raises(expected_error):
            await pool_run_task

        assert on_cancel.call_count == 3


async def test_cancel_after_abort_raises(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A cancellation during the cleanup after an abort reaches the caller of `run`."""
    worker_started = asyncio.Event()
    worker_unwinding = asyncio.Event()
    never_set = asyncio.Event()

    async def run(_task_id: str) -> None:
        worker_started.set()
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            # Hold the worker until cancelled again, so that the cancellation of `run` lands during the cleanup.
            worker_unwinding.set()
            await never_set.wait()
            raise

    settings = ConcurrencySettings(min_concurrency=1, max_concurrency=1, desired_concurrency=1)

    async with make_concurrency_system(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=run,
            is_task_ready_function=lambda: future(not worker_started.is_set()),
            is_finished_function=lambda: future(False),
        )

        pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
        await worker_started.wait()
        abort_task = asyncio.create_task(pool.abort(), name='pool abort task')
        await worker_unwinding.wait()
        pool_run_task.cancel()

        await asyncio.wait([pool_run_task, abort_task], timeout=5)

        assert pool_run_task.cancelled()


async def test_fails_when_system_closes(
    make_concurrency_system: type[ConcurrencySystem],
) -> None:
    """Closing a system under a running pool is a lifecycle error, so the run fails instead of crawling blind."""
    settings = ConcurrencySettings(min_concurrency=1, max_concurrency=1, desired_concurrency=1)
    concurrency_system = make_concurrency_system(settings)

    async def run(_task_id: str) -> None:
        await asyncio.sleep(0.05)

    await concurrency_system.__aenter__()

    pool = AutoscaledPool(
        concurrency_system=concurrency_system,
        consumer=CONSUMER,
        run_task_function=run,
        is_task_ready_function=lambda: future(True),
        is_finished_function=lambda: future(False),
    )

    pool_run_task = asyncio.create_task(pool.run(), name='pool run task')
    await asyncio.sleep(0.1)
    await concurrency_system.__aexit__(None, None, None)

    with pytest.raises(RuntimeError, match='not active'):
        await asyncio.wait_for(pool_run_task, timeout=5)


@pytest.mark.parametrize(
    ('task_error', 'match', 'release_error_logged'),
    [
        pytest.param(None, 'Slot release failed', False, id='release-error-fails-run'),
        pytest.param(RuntimeError('Scheduled crash'), 'Scheduled crash', True, id='task-error-already-failed-run'),
    ],
)
async def test_release_error_fails_run_or_logs(
    caplog: pytest.LogCaptureFixture,
    task_error: Exception | None,
    match: str,
    *,
    release_error_logged: bool,
) -> None:
    """An error from returning a task's slot fails the run, or is logged when the task itself already failed it."""
    concurrency_system = Mock(spec=ConcurrencySystemInterface)
    concurrency_system.active = True
    concurrency_system.has_capacity_for_task.return_value = True
    concurrency_system.try_register_task_start.return_value = True
    concurrency_system.register_task_end.side_effect = RuntimeError('Slot release failed')

    pool = AutoscaledPool(
        concurrency_system=concurrency_system,
        consumer=CONSUMER,
        run_task_function=AsyncMock(side_effect=task_error),
        is_task_ready_function=AsyncMock(side_effect=chain([True], repeat(False))),
        is_finished_function=lambda: future(True),
    )

    with (
        caplog.at_level(logging.ERROR, logger='crawlee.autoscaling._autoscaled_pool'),
        pytest.raises(RuntimeError, match=match),
    ):
        await asyncio.wait_for(pool.run(), timeout=5)

    assert ('Unpropagated exception in `register_task_end`' in caplog.text) is release_error_logged


async def test_logs_to_given_logger(make_concurrency_system: type[ConcurrencySystem]) -> None:
    """A pool given a `logger` logs to it."""
    logger = Mock(spec=logging.Logger)

    async with make_concurrency_system() as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=CONSUMER,
            run_task_function=lambda _: future(None),
            is_task_ready_function=lambda: future(False),
            is_finished_function=lambda: future(True),
            logger=logger,
        )
        await pool.run()

    logger.debug.assert_any_call('Starting the pool')

from __future__ import annotations

import asyncio
from contextlib import suppress
from contextvars import ContextVar
from datetime import timedelta
from functools import partial
from logging import Logger, getLogger
from typing import TYPE_CHECKING

from crawlee._utils.docs import docs_group
from crawlee._utils.wait import as_error_unless_cancelled

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from ._types import ConcurrencyConsumer, ConcurrencySystemInterface


class AbortError(Exception):
    """Raised when an AutoscaledPool run is aborted. Not for direct use."""


class _AutoscaledPoolRun:
    def __init__(self) -> None:
        self.worker_tasks = list[asyncio.Task]()
        """A list of worker tasks currently in progress"""

        self.wake = asyncio.Event()
        """Set when a worker task finishes or `notify` is called, so that the orchestrator looks for work at once."""

        self.cleanup_done = asyncio.Event()
        self.result: asyncio.Future = asyncio.Future()

        self.aborted = False
        """Set by the first `abort`, so that a repeated one doesn't interrupt the tasks' own cleanup."""


_worker_run: ContextVar[_AutoscaledPoolRun | None] = ContextVar('_worker_run', default=None)
"""The run whose worker task the current context belongs to. The tasks a worker task starts inherit it."""


@docs_group('Autoscaling')
class AutoscaledPool:
    """Manages a pool of asynchronous resource-intensive tasks that are executed in parallel.

    The pool starts a new task only while the `ConcurrencySystemInterface` it borrows reports free capacity. That
    system is what monitors the load and scales the concurrency budget, so every concurrency option lives on it and
    the pool owns nothing but the task loop. If an exception is thrown in any of the tasks or in the pool's scheduling
    loop, it is propagated and the pool is stopped.
    """

    _TASK_TIMEOUT: timedelta | None = None
    """Timeout within which the `run_task_function` must complete."""

    _POLL_INTERVAL = timedelta(seconds=0.5)
    """How often the pool looks for a ready task when nothing wakes it up earlier."""

    def __init__(
        self,
        *,
        concurrency_system: ConcurrencySystemInterface,
        consumer: ConcurrencyConsumer,
        run_task_function: Callable[[str], Awaitable],
        is_task_ready_function: Callable[[], Awaitable[bool]],
        is_finished_function: Callable[[], Awaitable[bool]],
        logger: Logger | None = None,
    ) -> None:
        """Initialize a new instance.

        Args:
            concurrency_system: The concurrency system that decides whether there is free compute for one more task,
                usually a `ConcurrencySystem`. Share one instance between pools to cap their combined concurrency.
            consumer: The identity of this pool, passed to the concurrency system on every capacity check and booking
                so that a shared system can tell pools apart. A system that allocates per consumer reports its `id`.
            run_task_function: A function that performs an asynchronous resource-intensive task. It receives the id
                the task is booked under, so that the work done inside can be matched with what the system sees.
            is_task_ready_function: A function that indicates whether `run_task_function` should be called. This
                function is called every time there is free capacity for a new task and it should indicate whether
                it should start a new task or not by resolving to either `True` or `False`. Besides its obvious use,
                it is also useful for task throttling to save resources.
            is_finished_function: A function that is called only when there are no tasks to be processed and the
                pool is not paused. If it resolves to `True` then the pool's run finishes. Being called only when there
                are no tasks being processed means that as long as `is_task_ready_function` keeps resolving to `True`,
                `is_finished_function` will never be called. To abort a run, use the `abort` method.
            logger: The logger the pool logs to. Defaults to `crawlee.autoscaling._autoscaled_pool`.
        """
        self._concurrency_system = concurrency_system
        self._consumer = consumer
        self._run_task_function = run_task_function
        self._is_task_ready_function = is_task_ready_function
        self._is_finished_function = is_finished_function
        self._logger = logger or getLogger(__name__)

        self._is_paused = False
        self._current_run: _AutoscaledPoolRun | None = None
        self._next_task_id = 0

    async def run(self) -> None:
        """Start the autoscaled pool and return when all tasks are completed and `is_finished_function` returns True.

        If a task or the pool's scheduling loop raises an exception, it will be re-raised.

        A cancelled `run` waits for the tasks in progress, and a further cancellation while it waits cancels them all.

        Raises:
            RuntimeError: If the pool is already running, or if the concurrency system it borrows is not active.
        """
        if self._current_run is not None:
            raise RuntimeError('The pool is already running')

        if not self._concurrency_system.active:
            raise RuntimeError(
                'The concurrency system this pool borrows is not active, so the system load would not be monitored '
                'and the concurrency would never be adjusted. Whoever creates a concurrency system owns its '
                'lifecycle: keep it open with `async with` until every pool borrowing it has finished.'
            )

        run = _AutoscaledPoolRun()
        self._current_run = run

        self._logger.debug('Starting the pool')

        orchestrator = asyncio.create_task(
            self._worker_task_orchestrator(run), name='autoscaled pool worker task orchestrator'
        )

        cleanup_cancellation: asyncio.CancelledError | None = None

        try:
            await run.result
        except AbortError:
            orchestrator.cancel()
            for task in run.worker_tasks:
                if not task.done():
                    task.cancel()
        finally:
            if not orchestrator.done():
                orchestrator.cancel()
            elif not orchestrator.cancelled() and orchestrator.exception() is not None:
                self._logger.error('Exception in worker task orchestrator', exc_info=orchestrator.exception())

            self._logger.debug('Waiting for remaining tasks to finish')

            try:
                cleanup_cancellation = await self._wait_for_worker_tasks(run)
            finally:
                run.cleanup_done.set()
                self._current_run = None

            self._logger.debug('Pool cleanup finished')

        # An error of the run itself takes precedence over a cancellation during the cleanup, as in `asyncio.TaskGroup`.
        if cleanup_cancellation is not None:
            raise cleanup_cancellation

    async def abort(self) -> None:
        """Interrupt the autoscaled pool and all the tasks in progress, and wait until the run ends.

        Does nothing if the pool isn't running. A repeated call only waits. A call from the cancel cleanup of one of the
        pool's tasks returns without waiting, since the run waits for that task.
        """
        run = self._current_run
        if run is None:
            return

        current_task = asyncio.current_task()
        in_task_cleanup = _worker_run.get() is run and current_task is not None and current_task.cancelling() > 0

        if not run.aborted:
            run.aborted = True
            if run.result.done():
                # An error or a cancellation has already decided the run, and `run` waits for the tasks in progress
                # instead of cancelling them.
                for task in run.worker_tasks:
                    task.cancel()
            else:
                run.result.set_exception(AbortError())

        if not in_task_cleanup:
            await run.cleanup_done.wait()

    async def pause(self, *, timeout: timedelta | None = None) -> None:
        """Stop starting new tasks and wait until the pool's tasks in progress finish.

        Unlike `abort`, this doesn't end the run, which waits for `resume`. A call from inside `run_task_function` waits
        for its own task too, so without a `timeout` it never returns.

        Args:
            timeout: How long to wait for the tasks in progress. The pool stays paused if they don't finish in time.

        Raises:
            TimeoutError: If the tasks in progress don't finish within `timeout`.
        """
        self._is_paused = True

        run = self._current_run
        if run is None or not run.worker_tasks:
            return

        timeout_seconds = timeout.total_seconds() if timeout is not None else None
        _, pending = await asyncio.wait(run.worker_tasks, timeout=timeout_seconds)
        if pending:
            raise TimeoutError(
                f"The pool's running tasks did not finish within {timeout_seconds} seconds after `pause()` was called."
            )

    def resume(self) -> None:
        """Resume a paused autoscaled pool so that it continues starting new tasks."""
        self._is_paused = False
        self.notify()

    def notify(self) -> None:
        """Look for a ready task at once, instead of waiting for the next periodic check."""
        if self._current_run is not None:
            self._current_run.wake.set()

    @property
    def concurrency_system(self) -> ConcurrencySystemInterface:
        """The concurrency system backing this pool, as supplied to the constructor."""
        return self._concurrency_system

    @property
    def desired_concurrency(self) -> int:
        """The number of tasks the concurrency system currently allows to run in parallel."""
        return self._concurrency_system.desired_concurrency

    @property
    def current_concurrency(self) -> int:
        """The number of tasks in flight, as reported by the concurrency system.

        A shared system may count the tasks of every pool borrowing it, not just this one's.
        """
        return self._concurrency_system.current_concurrency

    @property
    def own_concurrency(self) -> int:
        """The number of this pool's own tasks in flight, as opposed to the possibly shared `current_concurrency`."""
        if self._current_run is None:
            return 0

        return len(self._current_run.worker_tasks)

    async def _wait_for_worker_tasks(self, run: _AutoscaledPoolRun) -> asyncio.CancelledError | None:
        """Wait until the tasks in progress finish, and pass every cancellation of the wait on to all of them.

        Returns the first cancellation, for the caller to raise once the cleanup is done.
        """
        # A copy, as the done callback of every task that finishes meanwhile removes it from the list.
        tasks = list(run.worker_tasks)
        cancellation: asyncio.CancelledError | None = None

        while not all(task.done() for task in tasks):
            try:
                await asyncio.wait(tasks)
            except asyncio.CancelledError as exc:
                cancellation = cancellation or exc
                for task in tasks:
                    task.cancel()

        # The done callbacks of tasks that just finished may not have run yet, so give the loop one tick.
        try:
            await asyncio.sleep(0)
        except asyncio.CancelledError as exc:
            cancellation = cancellation or exc

        return cancellation

    async def _worker_task_orchestrator(self, run: _AutoscaledPoolRun) -> None:
        """Launch worker tasks whenever there is free capacity and a task is ready.

        Exits when `is_finished_function` returns True.
        """
        finished = False
        orchestrator_error: Exception | None = None

        try:
            while not run.result.done():
                run.wake.clear()

                if self._is_paused:
                    pass
                elif not self._concurrency_system.has_capacity_for_task(self._consumer):
                    # Another pool can keep a shared system saturated indefinitely, so this pool still has to notice
                    # that it has run out of work.
                    if finished := await self._maybe_finish(run):
                        break
                elif not await self._is_task_ready_function():
                    if finished := await self._maybe_finish(run):
                        break
                elif not self._is_paused and not run.result.done():
                    # The pool may have been paused, or its run decided, while `is_task_ready_function` was awaited.
                    # `pause` waits only for the tasks that were already running, and a decided run starts no new ones.
                    task_id = str(self._next_task_id)
                    self._next_task_id += 1

                    # Booking is a separate step, because the capacity checked above may be gone by now - awaiting
                    # `is_task_ready_function` gave another pool sharing the system a chance to take the last slot.
                    if self._concurrency_system.try_register_task_start(self._consumer, task_id):
                        worker_task = asyncio.create_task(
                            self._worker_task(task_id, run), name='autoscaled pool worker task'
                        )
                        worker_task.add_done_callback(partial(self._reap_worker_task, run=run, task_id=task_id))
                        run.worker_tasks.append(worker_task)
                        # Let the booked task take its work before the next readiness check, which would otherwise
                        # still see that work as ready and book another task for it.
                        await asyncio.sleep(0)
                        continue

                with suppress(TimeoutError):
                    await asyncio.wait_for(run.wake.wait(), timeout=self._POLL_INTERVAL.total_seconds())
        except asyncio.CancelledError as exc:
            # A `CancelledError` that a predicate raised itself, such as by awaiting a future that something else
            # cancelled, has to end the run as a failure.
            if (error := as_error_unless_cancelled(exc)) is None:
                raise
            orchestrator_error = error
        except Exception as exc:
            # Surface the error through `run.result` only once the cleanup below has awaited the worker tasks,
            # so that the caller does not observe the failure while tasks are still in flight.
            orchestrator_error = exc
        finally:
            if finished:
                self._logger.debug('`is_finished_function` reports that we are finished')
            elif run.result.done() and not run.result.cancelled() and run.result.exception() is not None:
                self._logger.debug('Unhandled exception in `run_task_function`')

            # `run` cancels this task once a worker failure, an abort or a cancellation decides the run, which can
            # happen during the wait, so a held error is still logged in `finally`.
            try:
                if run.worker_tasks:
                    self._logger.debug('Terminating - waiting for tasks to complete')
                    await asyncio.wait(run.worker_tasks, return_when=asyncio.ALL_COMPLETED)
                    self._logger.debug('Worker tasks finished')
                else:
                    self._logger.debug('Terminating - no running tasks to wait for')
            finally:
                if not run.result.done():
                    if orchestrator_error is not None:
                        run.result.set_exception(orchestrator_error)
                    else:
                        run.result.set_result(object())
                elif orchestrator_error is not None:
                    # A worker failure, an abort or a cancellation decided the run, so this error has no way out.
                    self._logger.error(
                        'Unpropagated exception in worker task orchestrator', exc_info=orchestrator_error
                    )

    async def _maybe_finish(self, run: _AutoscaledPoolRun) -> bool:
        """Ask `is_finished_function` whether the run is over, but only while none of this pool's tasks is in flight.

        A running task can still produce new work, and with a shared system only this pool's own tasks count. A paused
        pool never finishes, even when it was paused while `is_task_ready_function` or `is_finished_function` was
        awaited.
        """
        if self._is_paused or run.worker_tasks:
            return False

        return await self._is_finished_function() and not self._is_paused

    def _reap_worker_task(self, task: asyncio.Task, *, run: _AutoscaledPoolRun, task_id: str) -> None:
        """Handle cleanup and tracking of a completed worker task.

        - Interrupt the run if the task encountered an exception, or log the exception if the run is already decided.
        - Update the list of tasks in progress.
        - Notify the orchestrator about the task completion.
        - Return the task's slot to the concurrency system.
        """
        run.wake.set()
        run.worker_tasks.remove(task)

        if not task.cancelled() and (exception := task.exception()):
            if not run.result.done():
                run.result.set_exception(exception)
            else:
                self._logger.error('Unpropagated exception in worker task', exc_info=exception)

        # This is a done callback, so an error it raises would reach only the event loop's exception handler and never
        # end the run.
        try:
            self._concurrency_system.register_task_end(self._consumer, task_id)
        except Exception as exc:
            if not run.result.done():
                run.result.set_exception(exc)
            else:
                self._logger.exception('Unpropagated exception in `register_task_end`')

    async def _worker_task(self, task_id: str, run: _AutoscaledPoolRun) -> None:
        _worker_run.set(run)
        try:
            await asyncio.wait_for(
                self._run_task_function(task_id),
                timeout=self._TASK_TIMEOUT.total_seconds() if self._TASK_TIMEOUT is not None else None,
            )
        except TimeoutError:
            if self._TASK_TIMEOUT is None:
                # Without a timeout, `wait_for` cannot time out - the error comes from the task function itself.
                raise
            self._logger.warning('Task timed out after %s seconds', self._TASK_TIMEOUT.total_seconds())
        except asyncio.CancelledError as exc:
            # The pool skips cancelled tasks, so a `CancelledError` that the task function raised itself, such as by
            # awaiting a future that something else cancelled, has to end the run as a failure.
            if (error := as_error_unless_cancelled(exc)) is not None:
                raise error from exc
            raise

from __future__ import annotations

import math
import statistics
import time
import warnings
from collections import Counter, deque
from dataclasses import dataclass
from datetime import timedelta
from logging import getLogger
from typing import TYPE_CHECKING, Literal

from cachetools import TTLCache
from typing_extensions import override

from crawlee._utils.docs import docs_group

from ._concurrency_system import ConcurrencySystem

if TYPE_CHECKING:
    from collections.abc import Callable
    from typing import Self

    from crawlee._types import ConcurrencySettings
    from crawlee.configuration import Configuration
    from crawlee.storage_backends import StorageBackend

    from ._snapshotter import LoadSignalsOptions
    from ._system_status import SystemStatus
    from ._types import ConcurrencyConsumer

logger = getLogger(__name__)

_DURATION_WINDOW = 50
"""Recent tasks the task duration is read from, as a median."""

_MAX_SETTLE_TICKS = 4
"""Most scaling ticks the system waits for the target to meet a new level before measuring it."""

_MAX_ENROL_SPANS = 4
"""Most window spans a window keeps enrolling for while it has too few members."""

_CHANGE_WINDOWS = 2
"""Consecutive held windows past `hold_change_margin` on one side that end a hold."""

_DECISIVE_DROP = 0.5
"""Fraction a held window's rate falls by that ends a hold on its own."""

_MIN_DURATION = 1e-6
"""Seconds a task is recorded as at least, for clocks too coarse to time a quick one."""

_SHARED = 'shared_controller'
"""Key of the one controller every consumer shares, unless the system runs one per consumer."""

_CONSUMER_TTL_TICKS = 10
"""Ticks a consumer may go without asking for capacity, with nothing in flight, before it counts as gone."""

_Phase = Literal['centre', 'climb', 'high', 'low']
_Stage = Literal['settle', 'enrol', 'wait']


@dataclass(slots=True)
class _Member:
    """One task: when it started and, once it has finished, how long it ran."""

    started_at: float
    duration: float | None = None
    """Seconds the task ran, at least `_MIN_DURATION`, or `None` while it is still running."""

    def finish(self, now: float) -> float:
        """Record the task as finished at `now` and return its duration."""
        self.duration = max(now - self.started_at, _MIN_DURATION)
        return self.duration


class _Cohort:
    """The tasks that started while one window was enrolling, and what has become of them."""

    def __init__(self) -> None:
        self.members = list[_Member]()
        self.concurrency_sum = 0

    def join(self, member: _Member, concurrency: int) -> None:
        """Enrol a task that started among `concurrency` running tasks."""
        self.members.append(member)
        self.concurrency_sum += concurrency

    @property
    def size(self) -> int:
        """Members enrolled, finished or not."""
        return len(self.members)

    @property
    def running_start_times(self) -> list[float]:
        """Start times of the members still running."""
        return [member.started_at for member in self.members if member.duration is None]

    @property
    def finished_durations(self) -> list[float]:
        """Durations of the members that have finished."""
        return [member.duration for member in self.members if member.duration is not None]

    @property
    def finished_total(self) -> float:
        """Seconds the finished members ran, together."""
        return sum(self.finished_durations)

    @property
    def concurrency(self) -> float:
        """Mean concurrency the members met when they started."""
        return self.concurrency_sum / self.size if self.size else 0.0

    def median_ceiling(self) -> float | None:
        """Get the finished members' duration at the median's rank, which the median can only fall below."""
        rank = self.size // 2 + 1
        return sorted(self.finished_durations)[rank - 1] if len(self.finished_durations) >= rank else None

    def median(self, now: float) -> float | None:
        """Get the median duration once no member still running can change it, else `None`."""
        if (upper := self.median_ceiling()) is None:
            return None

        if self.running_start_times and now - max(self.running_start_times) < upper:
            return None

        return upper if self.size % 2 else math.sqrt(sorted(self.finished_durations)[self.size // 2 - 1] * upper)


@docs_group('Autoscaling')
class ThroughputConcurrencySystem(ConcurrencySystem):
    """A `ConcurrencySystem` that settles near the concurrency at which its targets deliver the most.

    `ConcurrencySystem` climbs until a machine resource runs out, so against a target that stops answering faster under
    load it keeps adding concurrency, which costs throughput and strains the target. This system searches for the
    throughput peak instead. It measures how many tasks per second two concurrency levels around a centre deliver and
    moves the centre toward the better one. It climbs by doublings at the start and holds for a while once the two
    levels tie. Every load signal of the parent still applies.

    Crawlers sharing the system get one search over all their tasks, which suits crawlers against the same site. With
    `per_consumer` set, each crawler gets a search of its own and a fair share of `max_concurrency` instead.

    Each step waits for its tasks to finish, so on slow pages the system reaches a high concurrency later than
    `ConcurrencySystem` does. Every completion counts as delivered work, so a target that refuses requests quickly, or
    lets all of them time out, reads as one that can take more.

    Tune it by subclassing and overriding the class attributes below.

    Warning:
        This is an experimental feature. The behavior and interface may change in future versions.

    ### Usage

    ```python
    import asyncio

    from crawlee.autoscaling import ThroughputConcurrencySystem
    from crawlee.crawlers import ParselCrawler, ParselCrawlingContext


    async def handler(context: ParselCrawlingContext) -> None:
        context.log.info('Processing %s ...', context.request.url)


    async def main() -> None:
        async with ThroughputConcurrencySystem() as concurrency_system:
            crawler = ParselCrawler(concurrency_system=concurrency_system, request_handler=handler)
            await crawler.run(['https://crawlee.dev'])


    asyncio.run(main())
    ```
    """

    dither_min = 0.15
    """Fraction the two levels sit above and below the centre once it has converged."""

    dither_max = 0.5
    """Largest fraction the two levels spread to while the centre keeps moving one way."""

    margin = 0.10
    """Fraction one level's rate must exceed the other's by before the centre moves toward it."""

    startup_gain = 2.0
    """Factor the concurrency grows by per step of the opening climb."""

    climb_margin = 0.25
    """Fraction a climb step must deliver over the level before for the climb to go on."""

    retry_latency_margin = 0.5
    """Fraction a climb step's median latency may rise by and still be measured again when it delivered no more."""

    reentry_gain = 1.5
    """Factor the climb resumes by when the upper level keeps winning by the climb margin."""

    finished_fraction = 0.8
    """Share of a window's members that must finish before its rate is read."""

    min_members = 10
    """Members a window enrols before it closes."""

    patience_dead_times = 5.0
    """Task durations a window may take to finish before it counts as a level the target cannot serve.

    The duration is that of the last level that finished, or the recent one if that's longer, and never less than an
    autoscale interval.
    """

    hold_cycles_at_peak = 6
    """Windows the system holds its centre for once the two levels tie at the narrowest spread. Zero never holds."""

    hold_change_margin = 0.2
    """Fraction a held window's rate may drift from the first held window's before the hold ends."""

    hold_cycles_at_ceiling = 3
    """Windows the system holds at its concurrency limit after the limit won, before it looks below again."""

    def __init__(
        self,
        concurrency_settings: ConcurrencySettings | None = None,
        *,
        per_consumer: bool = False,
        desired_concurrency_ratio: float = 0.9,
        scale_up_step_ratio: float = 0.05,
        scale_down_step_ratio: float = 0.05,
        autoscale_interval: timedelta = timedelta(seconds=10),
        logging_interval: timedelta | None = timedelta(minutes=1),
        load_signals: LoadSignalsOptions | None = None,
        snapshot_history: timedelta = timedelta(seconds=30),
        current_history: timedelta = timedelta(seconds=5),
        configuration: Configuration | None = None,
        storage_backend: StorageBackend | None = None,
    ) -> None:
        """Initialize a new instance.

        With `per_consumer` set, every consumer gets its own peak search, and `max_concurrency` is shared between them
        max-min fair. Each consumer keeps at least `min_concurrency`, so with many consumers their total can exceed
        `max_concurrency`. A consumer that has not asked for capacity for ten autoscale intervals, with nothing running,
        starts its search over when it comes back. Without it, one search covers the tasks of all consumers. The other
        arguments are those of `ConcurrencySystem`.
        """
        super().__init__(
            concurrency_settings,
            desired_concurrency_ratio=desired_concurrency_ratio,
            scale_up_step_ratio=scale_up_step_ratio,
            scale_down_step_ratio=scale_down_step_ratio,
            autoscale_interval=autoscale_interval,
            logging_interval=logging_interval,
            load_signals=load_signals,
            snapshot_history=snapshot_history,
            current_history=current_history,
            configuration=configuration,
            storage_backend=storage_backend,
        )
        warnings.warn(
            'The `ThroughputConcurrencySystem` is experimental and may change or be removed in future releases.',
            category=UserWarning,
            stacklevel=2,
        )

        self._per_consumer = per_consumer
        self._start_concurrency = self._desired_concurrency
        self._controllers = dict[str, _ThroughputController]()
        self._consumer_concurrency = Counter[str]()
        # Consumers that asked for capacity recently, so that the ones that went away can be dropped.
        self._seen = TTLCache[str, bool](
            maxsize=math.inf, ttl=_CONSUMER_TTL_TICKS * autoscale_interval.total_seconds(), timer=time.monotonic
        )
        # The controller each booked task counts toward, and the task's record. Keyed by the consumer object rather
        # than its id, since crawlers sharing an id number their tasks alike.
        self._started = dict[tuple[int, str], tuple[_ThroughputController, _Member]]()

        if not per_consumer:
            self._controllers[_SHARED] = self._new_controller(lambda: self.current_concurrency)
        # The task gating of the parent reads `_desired_concurrency`, so it holds the controllers' total.
        self._sync_desired_concurrency()

    @property
    def _bounded_start_concurrency(self) -> int:
        """The concurrency a new controller starts at: the settings' value, inside bounds that may have moved since."""
        return min(self._max_concurrency, max(self._min_concurrency, self._start_concurrency))

    def _new_controller(self, current_concurrency: Callable[[], int]) -> _ThroughputController:
        return _ThroughputController(
            self,
            desired_concurrency=self._bounded_start_concurrency,
            current_concurrency=current_concurrency,
            status=self._system_status,
            tick=self._autoscale_interval.total_seconds(),
            desired_ratio=self._desired_concurrency_ratio,
            scale_up_step_ratio=self._scale_up_step_ratio,
            scale_down_step_ratio=self._scale_down_step_ratio,
        )

    @override
    async def __aenter__(self) -> Self:
        """Start the system, settling its concurrency from now and dropping any window a previous session left open."""
        entered = await super().__aenter__()
        for controller in self._controllers.values():
            controller.restart()
        return entered

    @override
    def has_capacity_for_task(self, consumer: ConcurrencyConsumer | None = None) -> bool:
        """Report whether one more task may start right now, for `consumer` alone in per-consumer mode."""
        if not self._per_consumer or consumer is None:
            return super().has_capacity_for_task(consumer)

        self._raise_if_inactive()
        self._seen[consumer.id] = True
        consumer_concurrency = self._consumer_concurrency[consumer.id]
        if consumer_concurrency >= self._controller_for(consumer.id).desired_concurrency:
            return False

        # Below its own minimum a consumer keeps going even on an overloaded machine, as a lone crawler would. Above
        # it, the tasks a share cut left running may still fill the budget, so the system total is checked too.
        if consumer_concurrency < self._min_concurrency:
            return True
        return self._current_concurrency < self._max_concurrency and self._get_current_load().is_system_idle

    @override
    def try_register_task_start(self, consumer: ConcurrencyConsumer, task_id: str) -> bool:
        """Book a task against the budget and start timing it under `task_id`, or report that there is no room."""
        if not super().try_register_task_start(consumer, task_id):
            return False

        if self._per_consumer:
            self._consumer_concurrency[consumer.id] += 1
        controller = self._controller_for(consumer.id)
        self._started[id(consumer), task_id] = (controller, controller.task_started())
        return True

    @override
    def register_task_end(self, consumer: ConcurrencyConsumer, task_id: str) -> None:
        """Return a task's slot to the budget and record how long it ran."""
        super().register_task_end(consumer, task_id)

        if (started := self._started.pop((id(consumer), task_id), None)) is None:
            return

        if self._per_consumer:
            self._consumer_concurrency[consumer.id] -= 1
        controller, member = started
        controller.task_ended(member)

    @override
    def _clamp_desired_concurrency(self) -> None:
        if self._per_consumer:
            self._share_budget()
        else:
            for controller in self._controllers.values():
                controller.clamp()
        self._sync_desired_concurrency()

    @override
    def _autoscale(self) -> None:
        if self._per_consumer:
            self._drop_gone_consumers()
            self._share_budget()

        for controller in self._controllers.values():
            controller.tick()
        if self._per_consumer:
            # A tick may move a controller to a higher phase, so the budget is split again before anyone books.
            self._share_budget()
        self._sync_desired_concurrency()

    def _controller_for(self, consumer_id: str) -> _ThroughputController:
        if not self._per_consumer:
            return self._controllers[_SHARED]

        if (controller := self._controllers.get(consumer_id)) is None:
            controller = self._new_controller(lambda: self._consumer_concurrency[consumer_id])
            self._controllers[consumer_id] = controller
            self._share_budget()
            self._sync_desired_concurrency()
        return controller

    def _drop_gone_consumers(self) -> None:
        gone = [key for key in self._controllers if key not in self._seen and not self._consumer_concurrency[key]]
        for consumer_id in gone:
            del self._controllers[consumer_id]
            self._consumer_concurrency.pop(consumer_id, None)

    def _share_budget(self) -> None:
        """Cap every consumer at an equal share of `max_concurrency`, giving the others what one does not want.

        While the wants of all consumers fit into `max_concurrency`, none of them is capped below it.
        """
        wants = sorted(controller.wanted for controller in self._controllers.values())
        budget, cap = self._max_concurrency, self._max_concurrency
        for index, want in enumerate(wants):
            equal_share = budget // (len(wants) - index)
            if want > equal_share:
                cap = equal_share
                break
            budget -= want

        for controller in self._controllers.values():
            controller.limit_to(min(self._max_concurrency, max(self._min_concurrency, cap)))

    def _sync_desired_concurrency(self) -> None:
        # With no consumer yet, the concurrency a newcomer would start at, since the contract needs it at least 1.
        self._desired_concurrency = (
            sum(c.desired_concurrency for c in self._controllers.values()) or self._bounded_start_concurrency
        )


class _ThroughputController:
    """Runs the peak search for one set of tasks: those of the whole system, or of one consumer."""

    def __init__(
        self,
        system: ThroughputConcurrencySystem,
        *,
        desired_concurrency: int,
        current_concurrency: Callable[[], int],
        status: SystemStatus,
        tick: float,
        desired_ratio: float,
        scale_up_step_ratio: float,
        scale_down_step_ratio: float,
    ) -> None:
        self._system = system
        self._current_concurrency = current_concurrency
        self._status = status
        self._tick = tick
        self._desired_ratio = desired_ratio
        self._scale_up_step_ratio = scale_up_step_ratio
        self._scale_down_step_ratio = scale_down_step_ratio
        self.desired_concurrency = desired_concurrency
        """The concurrency this controller currently asks for."""

        self._share: int | None = None

        self._durations = deque[float](maxlen=_DURATION_WINDOW)
        self._enrolling: _Cohort | None = None
        self._window: _Cohort | None = None

        self._centre = float(self.desired_concurrency)
        self._dither = self._system.dither_max
        self._phase: _Phase = 'centre'
        self._stage: _Stage = 'settle'
        self._stage_since = time.monotonic()
        self._dead_time_at_move = 0.0
        self._reference_duration = 0.0
        self._soft_ceiling = self.bound
        # The desired concurrency before the last raise, kept until a window at the raised level has been read.
        self._concurrency_before_raise: int | None = None
        self._filled = True
        self._rates = dict[str, float]()
        self._last_direction = 0

        # The opening climb, and a reading from its last step kept for the first comparison after it.
        self._startup = True
        self._climb_gain = self._system.startup_gain
        self._climb_retried = False
        self._reference: float | None = None
        self._reference_median: float | None = None
        self._reused = False

        # A hold at the ceiling or at a peak, and what a peak hold compares its windows with.
        self._hold_cycles = 0
        self._holding_peak = False
        self._hold_reference: float | None = None
        self._hold_streak = 0

        self._set_desired_concurrency()

    @property
    def bound(self) -> int:
        """The most this controller may ask for: its share of the budget, else the system's `max_concurrency`."""
        return self._system.max_concurrency if self._share is None else self._share

    @property
    def wanted(self) -> int:
        """The concurrency this controller asks for in its current phase, with the whole budget to itself."""
        return self._concurrency_for(self._phase, bound=self._system.max_concurrency)

    def limit_to(self, share: int) -> None:
        """Bound this controller by its share of the budget, clamping its desired concurrency at once."""
        self._share = share
        self.clamp()

    def clamp(self) -> None:
        """Bring the desired concurrency inside the system's bounds and this controller's share."""
        clamped = min(max(self.desired_concurrency, self._system.min_concurrency), self.bound)
        if self._concurrency_before_raise is not None and clamped <= self._concurrency_before_raise:
            # A cut down to the level before the raise leaves no raise to undo.
            self._concurrency_before_raise = None
        self.desired_concurrency = clamped

    def restart(self) -> None:
        """Settle the desired concurrency from now, dropping any window left open."""
        self._enrolling = None
        self._window = None
        self._stage, self._stage_since = 'settle', time.monotonic()

    def task_started(self) -> _Member:
        """Record a task that starts now, enrolling it in the window if one is enrolling, and return its record."""
        member = _Member(started_at=time.monotonic())
        if self._enrolling is not None:
            self._enrolling.join(member, self._current_concurrency())
        return member

    def task_ended(self, member: _Member) -> None:
        """Record a task as finished now."""
        self._durations.append(member.finish(time.monotonic()))

    @property
    def _dead_time(self) -> float | None:
        return statistics.median(self._durations) if self._durations else None

    @property
    def _window_span(self) -> float:
        """Seconds a window enrols the tasks that start during it: one task duration, never less than a tick."""
        return max(self._tick, self._dead_time or 0.0)

    @property
    def _patience_unit(self) -> float:
        """Least seconds patience is counted in: the duration of the last level that finished, else the recent one.

        It is never less than a tick. A window that runs out of patience raises it to a longer recent duration.
        """
        if math.isinf(self._dead_time_at_move) and self._dead_time is not None:
            return max(self._dead_time, self._tick)
        return self._dead_time_at_move

    def _open_window(self) -> None:
        self._window = self._enrolling = _Cohort()

    def _ceiling(self, bound: int | None = None) -> int:
        bound = self.bound if bound is None else bound
        return min(bound, max(self._system.min_concurrency, self._soft_ceiling))

    def _concurrency_for(self, phase: _Phase, *, bound: int | None = None) -> int:
        ceiling = self._ceiling(bound)
        if self._hold_cycles > 0:
            return (
                min(ceiling, max(self._system.min_concurrency, round(self._centre))) if self._holding_peak else ceiling
            )

        if phase == 'centre':
            factor = 1.0
        elif phase == 'climb':
            factor = self._climb_gain
        elif phase == 'high':
            factor = 1 + self._dither
        else:
            factor = 1 / (1 + self._dither)

        concurrency = round(self._centre * factor)
        # Near the floor both levels can round to the centre, and two windows at one level can only ever tie.
        if phase == 'high':
            concurrency = max(concurrency, round(self._centre) + 1)
        elif phase == 'low':
            concurrency = min(concurrency, round(self._centre) - 1)

        return min(ceiling, max(self._system.min_concurrency, concurrency))

    def _set_desired_concurrency(self) -> None:
        new_concurrency = self._concurrency_for(self._phase)
        if new_concurrency > self.desired_concurrency:
            self._concurrency_before_raise = self.desired_concurrency
        elif new_concurrency < self.desired_concurrency:
            self._concurrency_before_raise = None
        self.desired_concurrency = new_concurrency
        # Past the knee recent durations are the congested ones, so the settle time and the least patience come from the
        # last level that finished.
        fallback = self._dead_time if self._dead_time is not None else float('inf')
        self._dead_time_at_move = max(self._reference_duration or fallback, self._tick)

    @staticmethod
    def _rate(cohort: _Cohort) -> float:
        """Get tasks per second by Little's law, over the members that have finished."""
        return cohort.concurrency * len(cohort.finished_durations) / cohort.finished_total

    def _required(self, cohort: _Cohort) -> int:
        return max(1, math.floor(self._system.finished_fraction * cohort.size))

    def _finished(self, cohort: _Cohort) -> bool:
        return len(cohort.finished_durations) >= self._required(cohort)

    def _losing_bound(self, cohort: _Cohort, now: float) -> float | None:
        """Get the best rate the window can still be read at, if even that already loses its comparison."""
        if self._hold_reference is not None:
            other, margin = self._hold_reference, self._system.hold_change_margin
        elif self._phase == 'climb':
            other, margin = self._reference, self._system.climb_margin
        elif self._phase == 'high':
            other, margin = self._rates.get('low'), self._system.margin
        else:
            return None

        if other is None or not cohort.size:
            return None

        # The members still needed for a reading, and any more that would raise the rate, finish now at their ages,
        # youngest first. The rate is read over finished members only, so a slow tail left running cannot lower it.
        required = self._required(cohort)
        count, occupied = len(cohort.finished_durations), cohort.finished_total
        bound = 0.0
        for age in sorted(now - started for started in cohort.running_start_times):
            count += 1
            occupied += age
            if count >= required:
                bound = max(bound, cohort.concurrency * count / occupied if occupied > 0 else float('inf'))

        return bound if bound < other / (1 + margin) else None

    def _lift_soft_ceiling(self) -> None:
        if self._soft_ceiling < self.bound:
            lifted = math.ceil(self._soft_ceiling * (1 + self._scale_up_step_ratio))
            self._soft_ceiling = min(self.bound, lifted)

    def tick(self) -> None:
        """Take one scaling step."""
        now = time.monotonic()

        # A raise the machine objects to at once failed as a step, before the slower historical signal can tell.
        if self._concurrency_before_raise is not None and not self._status.get_current_system_info().is_system_idle:
            self._on_overload(now, cut_to=self._concurrency_before_raise)
            return

        if not self._status.get_historical_system_info().is_system_idle:
            self._on_overload(now)
            return

        self._lift_soft_ceiling()

        if self._stage == 'settle':
            self._settle(now)
        elif self._stage == 'enrol':
            self._enrol(now)
        else:
            self._wait(now)

    def _on_overload(self, now: float, *, cut_to: int | None = None) -> None:
        """Cut to `cut_to` or by the parent's step, cap this controller at the cut, and restart the cycle there."""
        self._enrolling = None
        self._window = None
        self._concurrency_before_raise = None
        previous_concurrency = self.desired_concurrency
        if cut_to is not None:
            # A raise recorded before `min_concurrency` was raised may sit below the new minimum.
            self.desired_concurrency = max(self._system.min_concurrency, cut_to)
        elif self.desired_concurrency > self._system.min_concurrency:
            step = math.ceil(self._scale_down_step_ratio * self.desired_concurrency)
            self.desired_concurrency = max(self._system.min_concurrency, self.desired_concurrency - step)

        if self.desired_concurrency < previous_concurrency:
            reason = 'right after a raise, undoing it' if cut_to is not None else 'cutting by the parent step'
            logger.debug('Machine overloaded %s; concurrency is now %s', reason, self.desired_concurrency)

        # The cut level becomes the lower level of the next cycle, so a burst is cut at the parent's pace. Near the
        # floor the centre sits a task above it, since the lower level is always at least a task below the centre.
        self._soft_ceiling = self.desired_concurrency
        self._centre = max(self.desired_concurrency * (1 + self._system.dither_min), self.desired_concurrency + 1.0)
        self._dither = self._system.dither_min
        if self._hold_cycles > 0:
            self._end_hold()
        self._rates.clear()
        self._reused = False
        self._last_direction = 0
        self._startup = False
        self._phase, self._stage, self._stage_since = 'low', 'settle', now
        self._set_desired_concurrency()

    def _settle(self, now: float) -> None:
        """Wait for the target to meet the level, then open a window on it."""
        # The climb only waits for the level to fill: a window enrolled during the fill reads its mean.
        filled = not self._startup or (self._current_concurrency() >= self._desired_ratio * self.desired_concurrency)
        settle = 0.0 if self._startup and filled else min(self._dead_time_at_move, _MAX_SETTLE_TICKS * self._tick)

        if now - self._stage_since < settle:
            return

        if not filled:
            # The request loader hands out less than this level takes, so nothing above it can be measured either.
            self._end_climb(0.0, measured=False)
            self._stage_since = now
            self._set_desired_concurrency()
            return

        self._open_window()
        self._stage, self._stage_since = 'enrol', now

    def _enrol(self, now: float) -> None:
        """Close the window once it has spanned a task duration with enough members."""
        elapsed = now - self._stage_since
        span = self._window_span
        size = self._window.size if self._window is not None else 0

        if elapsed >= _MAX_ENROL_SPANS * span and size == 0:
            # Nothing started because the tasks of a higher level still hold every slot. That is not a reading.
            self._open_window()
            self._stage_since = now
            return

        if elapsed >= span and (size >= self._system.min_members or elapsed >= _MAX_ENROL_SPANS * span):
            self._enrolling = None
            self._stage, self._stage_since = 'wait', now

    def _wait(self, now: float) -> None:
        """Read the window once enough of it has finished, or once it has already lost, or once patience runs out."""
        window = self._window
        if window is None:
            return

        # While a running member can still change the median, the most it can be stands in for it.
        median = window.median(now) or window.median_ceiling()
        recent = self._dead_time or 0.0
        if self._finished(window):
            rate = self._rate(window)
            self._reference_duration = median or self._reference_duration
        elif (bound := self._losing_bound(window, now)) is not None:
            rate = bound
        elif now - self._stage_since > self._system.patience_dead_times * max(self._patience_unit, recent):
            # Patience follows the recent task duration up, so tasks that slowed down for good still get measured. That
            # duration then stays the least one until a level finishes.
            self._reference_duration = max(self._reference_duration, recent)
            rate = 0.0
        else:
            return

        # The stage moves on first, so an error while reading cannot leave the system waiting on no window.
        self._window = None
        self._stage, self._stage_since = 'settle', now

        # A level counts as filled only if it was filled while the window enrolled and still is now.
        wanted = self._desired_ratio * self.desired_concurrency
        self._filled = window.concurrency >= wanted and self._current_concurrency() >= wanted

        self._read(rate, median)
        # The level this window measured has run without the machine objecting, so it no longer needs undoing.
        self._concurrency_before_raise = None
        self._set_desired_concurrency()

    def _end_climb(self, rate: float, *, measured: bool) -> None:
        cause = 'a step stopped paying off' if measured else 'the level could not be filled'
        logger.debug('Climb ended at concurrency %s: %s', self.desired_concurrency, cause)
        self._startup = False
        self._phase = 'low'
        self._climb_gain = self._system.startup_gain
        if measured:
            # The level the climb lost at stands in for the upper level of the first cycle.
            self._rates['high'] = rate
            self._reused = True

    def _read(self, rate: float, median: float | None) -> None:
        if self._startup:
            self._read_climb(rate, median)
            return

        if self._hold_cycles > 0:
            self._read_hold(rate)
            return

        self._rates[self._phase] = rate
        if 'high' not in self._rates or 'low' not in self._rates:
            self._phase = 'low' if self._phase == 'high' else 'high'
            return

        self._compare(median)

    def _read_climb(self, rate: float, median: float | None) -> None:
        # A first level the target cannot serve is no base to double from.
        if not self._filled or (self._reference is None and rate <= 0):
            self._end_climb(rate, measured=False)
            return

        if self._reference is None or rate > self._reference * (1 + self._system.climb_margin):
            self._reference = rate
            self._reference_median = median
            if self._phase == 'climb':
                self._centre = float(self.desired_concurrency)
            self._phase = 'climb'
            self._climb_retried = False
            return

        # A step that delivered as much once is as likely a small window reading low as the knee, unless its latency
        # rose with it, which is the plateau past the knee.
        inflated = (
            median is not None
            and self._reference_median is not None
            and median > self._reference_median * (1 + self._system.retry_latency_margin)
        )
        if not self._climb_retried and rate >= self._reference and not inflated:
            self._climb_retried = True
            return

        self._end_climb(rate, measured=True)

    def _read_hold(self, rate: float) -> None:
        self._rates.clear()
        self._phase = 'low'

        if not self._holding_peak:
            # The soft ceiling may lift during the hold, and the centre follows it so the next cycle starts from there.
            self._centre = float(self._ceiling())
        elif self._hold_reference is None:
            if rate <= 0:
                # The target could not serve the held level at all, so there is nothing to hold.
                self._end_hold()
                return
            self._hold_reference = rate
        else:
            reference, margin = self._hold_reference, self._system.hold_change_margin
            # The same thresholds as in `_losing_bound`, so a window read early always counts as a drop.
            side = 1 if rate > reference * (1 + margin) else -1 if rate < reference / (1 + margin) else 0
            self._hold_streak = side if side * self._hold_streak <= 0 else self._hold_streak + side
            if rate < reference * (1 - _DECISIVE_DROP):
                self._hold_streak = -_CHANGE_WINDOWS
            if abs(self._hold_streak) >= _CHANGE_WINDOWS:
                self._hold_cycles = 1

        self._hold_cycles -= 1
        if self._hold_cycles == 0:
            self._end_hold()

    def _end_hold(self) -> None:
        logger.debug('Hold ended; measuring around concurrency %s again', round(self._centre))
        self._hold_cycles = 0
        self._holding_peak = False
        self._hold_reference = None
        self._hold_streak = 0

    def _compare(self, median: float | None) -> None:
        high, low = self._rates['high'], self._rates['low']
        self._rates.clear()

        if high > low * (1 + self._system.margin) and self._filled:
            direction = 1
        elif low > high * (1 + self._system.margin):
            direction = -1
        else:
            direction = 0

        if self._reused and direction > 0:
            # The climb's reading is a phase old and from higher up, so it may lose or tie but never win.
            self._reused = False
            self._rates['low'] = low
            self._phase = 'high'
            return
        self._reused = False

        self._phase = 'low'
        if direction == 0:
            self._on_tie()
        else:
            self._on_win(direction, high, low, median)
        self._last_direction = direction

    def _on_tie(self) -> None:
        if self._dither <= self._system.dither_min and self._system.hold_cycles_at_peak > 0:
            # A step-down before the hold would have no way back up, so the hold sits between the two tied levels.
            logger.debug('Levels tied at the narrowest spread; holding concurrency %s', round(self._centre))
            self._hold_cycles = self._system.hold_cycles_at_peak
            self._holding_peak = True
            return

        # On a flat peak, or with an upper level the tasks could not fill, the lower concurrency delivers as much.
        self._centre = max(float(self._system.min_concurrency), self._centre / (1 + self._dither / 2))
        self._dither = max(self._system.dither_min, self._dither / 2)

    def _on_win(self, direction: int, high: float, low: float, median: float | None) -> None:
        """Move the centre toward the winning level, or resume the climb from it."""
        # The upper level was read last, so it is still the one set.
        clamped = direction > 0 and self.desired_concurrency >= self._ceiling()
        self._centre = float(self.desired_concurrency if direction > 0 else self._concurrency_for('low'))

        if direction > 0 and not clamped and high > low * (1 + self._system.climb_margin) and self._last_direction > 0:
            # Twice running the upper level delivered what a doubling would, so the climb ended early on noise.
            self._startup = True
            self._climb_gain = self._system.reentry_gain
            self._climb_retried = False
            self._reference = high
            self._reference_median = median
            self._phase = 'climb'
            logger.debug('Upper level kept winning by a climb step; climbing again from concurrency %.0f', self._centre)
            return

        if clamped:
            logger.debug('Upper level won at the concurrency limit; holding at %s', self.desired_concurrency)
            self._dither = self._system.dither_min
            self._hold_cycles = self._system.hold_cycles_at_ceiling
            self._holding_peak = False
        elif direction == self._last_direction:
            self._dither = min(self._system.dither_max, self._dither * 2)
        else:
            self._dither = max(self._system.dither_min, self._dither / 2)

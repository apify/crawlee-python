from __future__ import annotations

import ctypes
import logging
import mmap
import sys
from multiprocessing import get_context, resource_tracker, synchronize
from multiprocessing.shared_memory import SharedMemory
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast
from unittest.mock import Mock

import proclimits
import psutil
import pytest

from crawlee._utils import _macos_memory, system
from crawlee._utils.byte_size import ByteSize
from crawlee._utils.log import LoggerOnce
from crawlee._utils.system import get_cpu_info, get_memory_info

if sys.platform == 'win32':
    from crawlee._utils import _windows_memory

if TYPE_CHECKING:
    from collections.abc import Callable
    from ctypes import Array

    if sys.platform != 'win32':
        from multiprocessing.context import ForkContext, ForkServerContext, SpawnContext

HOST_TOTAL_BYTES = 8 * 1024**3
HOST_AVAILABLE_BYTES = 3 * 1024**3


class FakeProcess:
    """Stand-in for `psutil.Process` that lets a test decide what a child process reports as its memory usage."""

    def __init__(self, pid: int, used_memory: int | Exception) -> None:
        self.pid = pid
        self.used_memory = used_memory

    def memory_full_info(self) -> object:
        if isinstance(self.used_memory, Exception):
            raise self.used_memory
        # Mirrors psutil, whose full result carries the RSS alongside the PSS.
        return SimpleNamespace(rss=self.used_memory, pss=self.used_memory)

    def memory_info(self) -> object:
        if isinstance(self.used_memory, Exception):
            raise self.used_memory
        return SimpleNamespace(rss=self.used_memory)


def raise_access_denied(process: psutil.Process) -> object:
    """Stand in for `psutil.Process.memory_full_info` in an environment that refuses to expose PSS."""
    raise psutil.AccessDenied(pid=process.pid)


def raise_no_such_process(process: psutil.Process) -> object:
    """Stand in for a memory metric of a process that exits in the middle of being measured."""
    raise psutil.NoSuchProcess(pid=process.pid)


def fill_buffer(buffer: memoryview, size: int) -> None:
    """Fill the first `size` bytes of a shared memory buffer, one chunk at a time.

    Building the payload as a single object would double the peak memory usage of every process that fills a buffer,
    which is enough for the memory estimation below to be thrown off by page reclaim on a loaded machine.
    """
    chunk_size = 1024 * 1024
    chunk = b'\xff' * chunk_size

    for offset in range(0, size, chunk_size):
        end = min(offset + chunk_size, size)
        buffer[offset:end] = chunk[: end - offset]


@pytest.fixture(autouse=True)
def _isolated_module_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reset the process-wide state of the module, so that dedup keys and the latches do not leak between tests."""
    monkeypatch.setattr(system, 'logger_once', LoggerOnce(system.logger))
    monkeypatch.setattr(_macos_memory, 'logger_once', LoggerOnce(_macos_memory.logger))
    monkeypatch.setattr(system._PssAvailability, 'is_available', True)
    monkeypatch.setattr(system._ResourceLimits, 'is_pending', True)


@pytest.fixture(autouse=True)
def cpu_load(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Replace the CPU readings taken against a limit, so that no real limit is measured."""
    sampler = Mock(spec=proclimits.CpuLoad)
    # What all three report where nothing restricts the CPU, which sends `get_cpu_info` to the psutil fallback.
    sampler.sample.return_value = None
    monkeypatch.setattr(proclimits, 'get_cpu_used_ratio', Mock(return_value=None))
    monkeypatch.setattr(proclimits, 'get_cpu_limit', Mock(return_value=None))
    return sampler


@pytest.fixture
def cpu_limited(monkeypatch: pytest.MonkeyPatch) -> None:
    """Report a CPU limit, so that the load is measured against it rather than against the host machine."""
    monkeypatch.setattr(proclimits, 'get_cpu_limit', Mock(return_value=1.0))


@pytest.fixture
def measured_current_process(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the real current process report a fixed memory usage of 100 bytes, whichever metric is used."""
    monkeypatch.setattr(psutil.Process, 'memory_full_info', lambda _process: SimpleNamespace(pss=100))
    monkeypatch.setattr(psutil.Process, 'memory_info', lambda _process: SimpleNamespace(rss=100))
    if sys.platform == 'win32':
        monkeypatch.setattr(system, 'get_proportional_memory', lambda _pid, rss: rss)
    elif sys.platform == 'darwin':
        monkeypatch.setattr(_macos_memory, '_get_memory_footprint', lambda _pid: 0)


@pytest.fixture
def fixed_host_memory(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin the host memory `psutil` reports, so the expected values do not move with the machine running the tests."""
    monkeypatch.setattr(
        psutil,
        'virtual_memory',
        Mock(return_value=SimpleNamespace(total=HOST_TOTAL_BYTES, available=HOST_AVAILABLE_BYTES)),
    )


def fake_snapshot(
    *, memory_budget: proclimits.MemoryBudget | None = None, cpu_limit: float | None = None
) -> proclimits.Snapshot:
    """Stand in for `proclimits.snapshot()`, describing an unrestricted process unless told otherwise."""
    return proclimits.Snapshot(memory_budget=memory_budget, cpu_limit=cpu_limit, cpu_usage=None)


def test_get_memory_info_returns_valid_values() -> None:
    memory_info = get_memory_info()

    assert ByteSize(0) < memory_info.total_size < ByteSize.from_tb(1)
    assert memory_info.current_size < memory_info.total_size


@pytest.mark.skipif(sys.platform != 'linux', reason='This test covers Linux PSS readings from psutil')
@pytest.mark.parametrize(
    ('memory_full_info', 'expected_size', 'expected_warning', 'pss_stays_available'),
    [
        pytest.param(raise_access_denied, 2048, True, True, id='access-denied'),
        pytest.param(lambda _process: SimpleNamespace(rss=1024, pss=0), 1024, False, True, id='pss-reported-as-zero'),
        pytest.param(lambda _process: SimpleNamespace(rss=1024), 1024, True, False, id='pss-field-missing'),
    ],
)
def test_get_used_memory_falls_back_to_rss_when_pss_is_unavailable(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    memory_full_info: Callable[[psutil.Process], object],
    expected_size: int,
    *,
    expected_warning: bool,
    pss_stays_available: bool,
) -> None:
    """An unreadable PSS metric falls back to the RSS of the same process instead of raising or reporting zero."""
    monkeypatch.setattr(psutil.Process, 'memory_full_info', memory_full_info)
    # A value distinct from the RSS of the full result shows that the metric is re-read only when it has to be -
    # a full result that was read successfully already carries the RSS.
    monkeypatch.setattr(psutil.Process, 'memory_info', lambda _process: SimpleNamespace(rss=2048))

    with caplog.at_level(logging.WARNING, logger=system.logger.name):
        assert system._get_used_memory(psutil.Process()) == expected_size

    # Silently switching the metric would leave an overestimated memory usage unexplained, so both a denial and a
    # system without PSS are reported. An empty `smaps` parses to zero for a process on its way out, which is not.
    warnings = [record.getMessage() for record in caplog.records if 'PSS' in record.getMessage()]
    assert bool(warnings) == expected_warning
    # Only a system that has no PSS at all is latched - a single process denying it says nothing about the others.
    assert system._PssAvailability.is_available == pss_stays_available


@pytest.mark.skipif(sys.platform != 'linux', reason='This test covers Linux PSS readings from psutil')
def test_get_used_memory_does_not_report_a_vanished_process_as_a_pss_denial(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A process that exits mid-measurement propagates rather than being reported as refusing to expose PSS."""
    monkeypatch.setattr(psutil.Process, 'memory_full_info', raise_no_such_process)
    monkeypatch.setattr(psutil.Process, 'memory_info', raise_no_such_process)

    with caplog.at_level(logging.WARNING, logger=system.logger.name), pytest.raises(psutil.NoSuchProcess):
        system._get_used_memory(psutil.Process())

    assert not [record.getMessage() for record in caplog.records if 'PSS' in record.getMessage()]


@pytest.mark.skipif(sys.platform != 'linux', reason='This test covers Linux PSS readings from psutil')
def test_get_used_memory_stops_asking_for_pss_once_it_is_known_to_be_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A system without PSS is asked for it only once, not on every sample of every process."""
    memory_full_info = Mock(return_value=SimpleNamespace(rss=1024))
    monkeypatch.setattr(psutil.Process, 'memory_full_info', memory_full_info)
    monkeypatch.setattr(psutil.Process, 'memory_info', lambda _process: SimpleNamespace(rss=1024))

    for _ in range(3):
        assert system._get_used_memory(psutil.Process()) == 1024

    memory_full_info.assert_called_once()


@pytest.mark.skipif(sys.platform != 'win32', reason='Windows working set API')
@pytest.mark.parametrize(
    'working_set_grows',
    [pytest.param(False, id='fits'), pytest.param(True, id='grows')],
)
def test_windows_working_set_counts_only_a_share_of_each_shared_page(
    monkeypatch: pytest.MonkeyPatch, *, working_set_grows: bool
) -> None:
    """Private pages count in full and shared pages count according to their share count."""
    # Two pages have the same sharing flags but different virtual addresses and protection bits.
    working_set = [5, 0, 0x100 | (2 << 5), 0x100 | (4 << 5), 0x100, 0x1104 | (2 << 5)]
    monkeypatch.setattr(_windows_memory, '_PAGES_PER_BATCH', 2)
    rss_pages = 1 if working_set_grows else 5

    def read_working_set(_handle: int, entries: Array[ctypes.c_size_t], _size: int) -> int:
        if len(entries) < len(working_set):
            entries[0] = working_set[0]
            return 0
        entries[: len(working_set)] = working_set
        return 1

    monkeypatch.setattr(_windows_memory, '_open_process', Mock(return_value=42))
    query_working_set = Mock(side_effect=read_working_set)
    monkeypatch.setattr(_windows_memory, '_query_working_set', query_working_set)
    monkeypatch.setattr(ctypes, 'get_last_error', Mock(return_value=_windows_memory._ERROR_BAD_LENGTH))
    close_handle = Mock()
    monkeypatch.setattr(_windows_memory, '_close_handle', close_handle)
    process = Mock(spec=psutil.Process)
    process.pid = 1234
    process.memory_info.return_value.rss = rss_pages * mmap.PAGESIZE

    assert system._get_used_memory(process) == 13 * mmap.PAGESIZE // 4
    assert query_working_set.call_count == (2 if working_set_grows else 1)
    close_handle.assert_called_once_with(42)


@pytest.mark.skipif(sys.platform != 'win32', reason='Windows working set API')
@pytest.mark.parametrize(
    ('handle', 'buffer_too_small', 'expected_queries'),
    [
        pytest.param(0, False, 0, id='open-process-failed'),
        pytest.param(42, False, 1, id='query-failed'),
        pytest.param(42, True, 3, id='retry-limit'),
    ],
)
def test_windows_working_set_errors_fall_back_to_rss(
    monkeypatch: pytest.MonkeyPatch, handle: int, expected_queries: int, *, buffer_too_small: bool
) -> None:
    """A failed working set read falls back to RSS and closes the process handle if it was opened."""
    access_denied = 5
    error = _windows_memory._ERROR_BAD_LENGTH if buffer_too_small else access_denied
    monkeypatch.setattr(ctypes, 'get_last_error', Mock(return_value=error))
    monkeypatch.setattr(_windows_memory, '_open_process', Mock(return_value=handle))
    query_working_set = Mock(return_value=0)
    monkeypatch.setattr(_windows_memory, '_query_working_set', query_working_set)
    close_handle = Mock()
    monkeypatch.setattr(_windows_memory, '_close_handle', close_handle)
    process = Mock(spec=psutil.Process)
    process.pid = 1234
    process.memory_info.return_value.rss = 2048

    assert system._get_used_memory(process) == 2048
    assert query_working_set.call_count == expected_queries
    if handle:
        close_handle.assert_called_once_with(handle)
    else:
        close_handle.assert_not_called()


@pytest.mark.skipif(sys.platform != 'win32', reason='Windows working set API')
@pytest.mark.parametrize(
    'working_set_result',
    [
        pytest.param(Mock(side_effect=PermissionError), id='access-denied'),
        pytest.param(Mock(return_value=0), id='empty-working-set'),
    ],
)
def test_windows_memory_falls_back_to_rss(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, working_set_result: Mock
) -> None:
    """An unreadable or empty working set falls back to the process's RSS."""
    monkeypatch.setattr(system, 'get_proportional_memory', working_set_result)
    process = Mock(spec=psutil.Process)
    process.pid = 1234
    process.memory_info.return_value.rss = 2048

    with caplog.at_level(logging.WARNING, logger=system.logger.name):
        for _ in range(2):
            assert system._get_used_memory(process) == 2048

    assert sum('falling back to RSS' in message for message in caplog.messages) == 1


@pytest.mark.parametrize(
    ('result', 'footprint', 'exit_time', 'expected_size'),
    [
        pytest.param(0, 2048, 0, 2048, id='footprint-available'),
        pytest.param(0, 0, 0, 4096, id='empty-footprint'),
        pytest.param(-1, 2048, 0, 4096, id='read-failed'),
        pytest.param(0, 2048, 1, 4096, id='process-exited'),
    ],
)
def test_macos_memory_uses_the_footprint_when_available(
    monkeypatch: pytest.MonkeyPatch, result: int, footprint: int, exit_time: int, expected_size: int
) -> None:
    """Use the live process footprint and fall back to RSS if the reading cannot be used."""
    process = Mock(spec=psutil.Process)
    process.pid = 1234
    process.memory_info.return_value.rss = 4096

    def read_usage(pid: int, flavor: int, buffer: ctypes.c_void_p) -> int:
        assert pid == process.pid
        assert flavor == 0
        usage = ctypes.cast(buffer, ctypes.POINTER(_macos_memory._RUsageInfoV0)).contents
        usage.ri_phys_footprint = footprint
        usage.ri_proc_exit_abstime = exit_time
        return result

    monkeypatch.setattr(_macos_memory, '_load_libproc', lambda: SimpleNamespace(proc_pid_rusage=read_usage))

    assert _macos_memory.get_used_memory(process) == expected_size
    assert process.memory_info.called == (expected_size == 4096)


def test_macos_memory_falls_back_to_rss_if_libproc_cannot_load(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """RSS remains available when the macOS process accounting library cannot be loaded."""
    process = Mock(spec=psutil.Process)
    process.pid = 1234
    process.memory_info.return_value.rss = 4096
    monkeypatch.setattr(_macos_memory, '_load_libproc', Mock(side_effect=OSError))

    with caplog.at_level(logging.WARNING, logger=_macos_memory.logger.name):
        for _ in range(2):
            assert _macos_memory.get_used_memory(process) == 4096

    assert sum('falling back to RSS' in message for message in caplog.messages) == 1


@pytest.mark.parametrize(
    ('parent_pages', 'child_pages', 'child_object', 'child_offset', 'expected_pages'),
    [
        pytest.param(4, 4, 1, 0, 4, id='fully-shared'),
        pytest.param(4, 0, 1, 0, 0, id='idle-child'),
        pytest.param(2, 2, 1, 0, 0, id='possibly-disjoint-pages'),
        pytest.param(3, 3, 1, 0, 2, id='partial-overlap'),
        pytest.param(4, 4, 2, 0, 0, id='different-objects'),
        pytest.param(4, 4, 1, 4, 0, id='different-offsets'),
        pytest.param(4, None, 1, 0, 0, id='inaccessible-child'),
    ],
)
def test_macos_shared_memory_counts_only_known_overlap(
    monkeypatch: pytest.MonkeyPatch,
    *,
    parent_pages: int,
    child_pages: int | None,
    child_object: int,
    child_offset: int,
    expected_pages: int,
) -> None:
    """Only charges exceeding the size of the same four-page mapping are known to overlap."""
    sysctl = Mock(return_value=0)
    monkeypatch.setattr(_macos_memory, '_get_sysctl', Mock(return_value=sysctl))
    addresses = {11: {0x10000}, 22: {0x20000}}
    monkeypatch.setattr(_macos_memory, '_shared_memory_addresses', addresses.__getitem__)

    def read_region(pid: int, address: int) -> _macos_memory._RegionInfo | None:
        sysctl.assert_called_once()
        assert address in addresses[pid]
        pages = parent_pages if pid == 11 else child_pages
        if pages is None:
            return None
        return _macos_memory._RegionInfo(
            pri_address=address,
            pri_obj_id=1 if pid == 11 else child_object,
            pri_offset=0 if pid == 11 else child_offset * mmap.PAGESIZE,
            pri_size=4 * mmap.PAGESIZE,
            pri_pages_resident=pages,
            pri_share_mode=_macos_memory._SM_TRUESHARED,
        )

    monkeypatch.setattr(_macos_memory, '_read_region', read_region)
    sizes = {11: 10 * mmap.PAGESIZE, 22: 12 * mmap.PAGESIZE}
    assert _macos_memory.get_shared_memory_overcount(sizes) == expected_pages * mmap.PAGESIZE

    enable, restore = sysctl.call_args_list
    assert ctypes.cast(enable.args[3], ctypes.POINTER(ctypes.c_int)).contents.value == 1
    assert ctypes.cast(restore.args[3], ctypes.POINTER(ctypes.c_int)).contents.value == 0


def test_macos_shared_memory_skips_unavailable_footprint_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without per-process page counts, even an idle mapper could appear to use the whole region."""
    monkeypatch.setattr(_macos_memory, '_shared_memory_addresses', Mock(return_value={0x10000}))
    monkeypatch.setattr(_macos_memory, '_get_sysctl', Mock(return_value=Mock(return_value=-1)))
    read_region = Mock()
    monkeypatch.setattr(_macos_memory, '_read_region', read_region)

    assert _macos_memory.get_shared_memory_overcount({11: 10 * mmap.PAGESIZE, 22: 12 * mmap.PAGESIZE}) == 0
    read_region.assert_not_called()


def test_macos_restores_existing_footprint_mode_if_region_read_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """An interrupted sample preserves an already enabled footprint mode."""

    def sysctl(
        _name: bytes, previous: ctypes.c_void_p | None, _length: object, new: ctypes.c_void_p, _size: int
    ) -> int:
        if previous is not None:
            ctypes.cast(previous, ctypes.POINTER(ctypes.c_int)).contents.value = 1
        assert ctypes.cast(new, ctypes.POINTER(ctypes.c_int)).contents.value == 1
        return 0

    set_mode = Mock(side_effect=sysctl)
    monkeypatch.setattr(_macos_memory, '_get_sysctl', Mock(return_value=set_mode))
    monkeypatch.setattr(_macos_memory, '_shared_memory_addresses', Mock(return_value={0x10000}))
    monkeypatch.setattr(_macos_memory, '_read_region', Mock(side_effect=RuntimeError))
    with pytest.raises(RuntimeError):
        _macos_memory.get_shared_memory_overcount({11: 10 * mmap.PAGESIZE, 22: 12 * mmap.PAGESIZE})
    assert set_mode.call_count == 2


@pytest.mark.skipif(sys.platform != 'darwin', reason='macOS process accounting API')
def test_macos_reads_the_current_process_footprint() -> None:
    """The native call returns the memory footprint of a live process."""
    assert _macos_memory._get_memory_footprint(psutil.Process().pid) > 0


@pytest.mark.parametrize(
    ('error', 'expected_warning'),
    [
        pytest.param(psutil.AccessDenied(pid=1001), True, id='access-denied'),
        pytest.param(psutil.NoSuchProcess(pid=1001), False, id='no-such-process'),
        pytest.param(psutil.ZombieProcess(pid=1001), False, id='zombie-process'),
        pytest.param(FileNotFoundError('/proc/1001/smaps'), True, id='proc-entry-missing'),
    ],
)
@pytest.mark.usefixtures('measured_current_process')
def test_get_memory_info_skips_children_that_cannot_be_measured(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    error: Exception,
    *,
    expected_warning: bool,
) -> None:
    """A child that cannot be measured is left out of the sum without hiding the children measured after it."""
    children = [FakeProcess(pid=1001, used_memory=error), FakeProcess(pid=1002, used_memory=40)]
    monkeypatch.setattr(psutil.Process, 'children', lambda *_args, **_kwargs: children)

    with caplog.at_level(logging.WARNING, logger=system.logger.name):
        memory_info = get_memory_info()

    assert memory_info.current_size == ByteSize(140)

    # A child that exits mid-iteration is business as usual, an uninspectable one hides its memory usage.
    warnings = [record.getMessage() for record in caplog.records if 'child process' in record.getMessage()]
    assert bool(warnings) == expected_warning


@pytest.mark.parametrize(
    'error',
    [
        pytest.param(psutil.AccessDenied(), id='access-denied'),
        pytest.param(psutil.NoSuchProcess(pid=1), id='no-such-process'),
        pytest.param(FileNotFoundError('/proc/1/stat'), id='proc-entry-missing'),
    ],
)
@pytest.mark.usefixtures('measured_current_process')
def test_get_memory_info_handles_failure_to_list_children(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, error: Exception
) -> None:
    """Failure to list the child processes does not abort the whole memory snapshot, but is reported."""

    def raise_error(*_args: object, **_kwargs: object) -> list[psutil.Process]:
        raise error

    monkeypatch.setattr(psutil.Process, 'children', raise_error)

    with caplog.at_level(logging.WARNING, logger=system.logger.name):
        memory_info = get_memory_info()

    assert memory_info.current_size == ByteSize(100)
    assert [record.getMessage() for record in caplog.records if 'child processes' in record.getMessage()]


def test_get_cpu_info_returns_valid_values(cpu_load: Mock) -> None:
    cpu_info = get_cpu_info(cpu_load)
    assert 0 <= cpu_info.used_ratio <= 1


@pytest.mark.usefixtures('fixed_host_memory', 'measured_current_process')
def test_get_memory_info_reports_the_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    """A limit applying to the process replaces the memory of the host machine."""
    budget = proclimits.MemoryBudget(limit=512 * 1024**2, used=100 * 1024**2, available=412 * 1024**2)
    monkeypatch.setattr(proclimits, 'get_memory_budget', Mock(return_value=budget))

    memory_info = get_memory_info()

    assert memory_info.total_size == ByteSize(budget.limit)
    assert memory_info.system_wide_used_size == ByteSize(budget.used)


@pytest.mark.usefixtures('fixed_host_memory', 'measured_current_process')
def test_get_memory_info_falls_back_to_the_host(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unrestricted process is measured against the memory of the host machine."""
    monkeypatch.setattr(proclimits, 'get_memory_budget', Mock(return_value=None))

    memory_info = get_memory_info()

    assert memory_info.total_size == ByteSize(HOST_TOTAL_BYTES)
    assert memory_info.system_wide_used_size == ByteSize(HOST_TOTAL_BYTES - HOST_AVAILABLE_BYTES)


@pytest.mark.usefixtures('cpu_limited')
def test_get_cpu_info_measures_against_the_limit(monkeypatch: pytest.MonkeyPatch, cpu_load: Mock) -> None:
    """A sampled load is reported as it is, without measuring the host machine as well."""
    cpu_load.sample.return_value = 0.5
    cpu_percent = Mock(return_value=42.0)
    monkeypatch.setattr(psutil, 'cpu_percent', cpu_percent)

    assert get_cpu_info(cpu_load).used_ratio == 0.5
    cpu_percent.assert_not_called()


@pytest.mark.usefixtures('cpu_limited')
def test_get_cpu_info_measures_a_window_when_the_sampler_has_no_reading(
    monkeypatch: pytest.MonkeyPatch, cpu_load: Mock
) -> None:
    """A sampler with nothing to report yet is covered by a short measurement against the same limit."""
    get_cpu_used_ratio = Mock(return_value=0.25)
    monkeypatch.setattr(proclimits, 'get_cpu_used_ratio', get_cpu_used_ratio)
    cpu_percent = Mock(return_value=42.0)
    monkeypatch.setattr(psutil, 'cpu_percent', cpu_percent)

    assert get_cpu_info(cpu_load).used_ratio == 0.25
    get_cpu_used_ratio.assert_called_once_with(system._CPU_SAMPLE_INTERVAL_SECS)
    # The measurement is refused below 0.01 seconds and nothing on the path catches that, so a window this short
    # would raise in every limited container while a mocked measurement stays happy with it.
    assert system._CPU_SAMPLE_INTERVAL_SECS >= 0.01
    cpu_percent.assert_not_called()
    cpu_load.sample.assert_called_once()


@pytest.mark.usefixtures('cpu_limited')
def test_get_cpu_info_measures_a_window_without_a_sampler(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without a sampler, the load is still measured against the limit."""
    get_cpu_used_ratio = Mock(return_value=0.25)
    monkeypatch.setattr(proclimits, 'get_cpu_used_ratio', get_cpu_used_ratio)
    cpu_percent = Mock(return_value=42.0)
    monkeypatch.setattr(psutil, 'cpu_percent', cpu_percent)

    assert get_cpu_info().used_ratio == 0.25
    get_cpu_used_ratio.assert_called_once_with(system._CPU_SAMPLE_INTERVAL_SECS)
    cpu_percent.assert_not_called()


@pytest.mark.parametrize(
    ('sampled', 'measured'),
    [
        pytest.param(0.0, None, id='sampled'),
        pytest.param(None, 0.0, id='measured-over-a-window'),
    ],
)
@pytest.mark.usefixtures('cpu_limited')
def test_get_cpu_info_reports_an_idle_limit_as_no_load(
    monkeypatch: pytest.MonkeyPatch, cpu_load: Mock, sampled: float | None, measured: float | None
) -> None:
    """An idle limited container reports no load, which is a reading of zero rather than a missing one."""
    cpu_load.sample.return_value = sampled
    monkeypatch.setattr(proclimits, 'get_cpu_used_ratio', Mock(return_value=measured))
    cpu_percent = Mock(return_value=42.0)
    monkeypatch.setattr(psutil, 'cpu_percent', cpu_percent)

    assert get_cpu_info(cpu_load).used_ratio == 0.0
    cpu_percent.assert_not_called()


@pytest.mark.usefixtures('cpu_limited')
def test_get_cpu_info_falls_back_to_the_host_without_a_rate(monkeypatch: pytest.MonkeyPatch, cpu_load: Mock) -> None:
    """A limit that no rate can be measured against is covered by the load of the host machine."""
    monkeypatch.setattr(psutil, 'cpu_percent', Mock(return_value=42.0))

    assert get_cpu_info(cpu_load).used_ratio == 0.42


def test_get_cpu_info_measures_the_host_without_a_limit(monkeypatch: pytest.MonkeyPatch, cpu_load: Mock) -> None:
    """Without a limit the process competes for the whole machine, and nothing is measured against a limit."""
    get_cpu_used_ratio = Mock(return_value=0.5)
    monkeypatch.setattr(proclimits, 'get_cpu_used_ratio', get_cpu_used_ratio)
    monkeypatch.setattr(psutil, 'cpu_percent', Mock(return_value=42.0))

    assert get_cpu_info(cpu_load).used_ratio == 0.42
    cpu_load.sample.assert_not_called()
    get_cpu_used_ratio.assert_not_called()


@pytest.mark.parametrize(
    ('memory_budget', 'cpu_limit', 'expected_message'),
    [
        pytest.param(None, None, None, id='unrestricted'),
        pytest.param(
            proclimits.MemoryBudget(limit=512 * 1024**2, used=100 * 1024**2, available=412 * 1024**2),
            1.0,
            'memory 512.00 MB, CPU 1 core.',
            id='single-core',
        ),
        pytest.param(None, 2.5, 'memory unrestricted, CPU 2.5 cores.', id='fractional-cores'),
        pytest.param(
            proclimits.MemoryBudget(limit=512 * 1024**2, used=100 * 1024**2, available=412 * 1024**2),
            None,
            'memory 512.00 MB, CPU unrestricted.',
            id='memory-only',
        ),
    ],
)
@pytest.mark.usefixtures('measured_current_process')
def test_log_resource_limits_reports_what_applies(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    memory_budget: proclimits.MemoryBudget | None,
    cpu_limit: float | None,
    expected_message: str | None,
) -> None:
    """A limit that applies is reported as one line, and an unrestricted process is not reported at all."""
    snapshot = fake_snapshot(memory_budget=memory_budget, cpu_limit=cpu_limit)
    monkeypatch.setattr(proclimits, 'snapshot', Mock(return_value=snapshot))

    with caplog.at_level(logging.INFO, logger=system.logger.name):
        get_memory_info()

    reported = [record.getMessage() for record in caplog.records if 'Resource limits' in record.getMessage()]

    if expected_message is None:
        assert not reported
    else:
        assert any(expected_message in message for message in reported)


@pytest.mark.usefixtures('measured_current_process')
def test_log_resource_limits_reports_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """The limits are reported on the first sample only, not on every one."""
    snapshot = Mock(return_value=fake_snapshot())
    monkeypatch.setattr(proclimits, 'snapshot', snapshot)

    get_memory_info()
    get_memory_info()

    snapshot.assert_called_once()


@pytest.mark.usefixtures('measured_current_process')
def test_log_resource_limits_lets_a_failing_sensor_surface(monkeypatch: pytest.MonkeyPatch) -> None:
    """A sensor that raises is not swallowed, and the latch keeps it to the first sample."""
    snapshot = Mock(side_effect=RuntimeError('Nothing to read here.'))
    monkeypatch.setattr(proclimits, 'snapshot', snapshot)

    with pytest.raises(RuntimeError):
        get_memory_info()

    # The latch is consumed first, so the next sample reports as usual.
    assert get_memory_info().current_size >= ByteSize(100)
    snapshot.assert_called_once()


EXTRA_MEMORY_SIZE = 1024 * 1024 * 100  # 100 MB


@pytest.mark.run_alone
@pytest.mark.skipif(sys.platform != 'darwin', reason='macOS process accounting API')
def test_macos_footprint_includes_shared_memory_in_the_creator() -> None:
    """Check the native footprint directly so an RSS fallback cannot hide an uncounted allocation."""
    pid = psutil.Process().pid
    before = _macos_memory._get_memory_footprint(pid)
    assert before > 0
    memory = SharedMemory(size=EXTRA_MEMORY_SIZE, create=True)
    try:
        assert memory.buf is not None
        fill_buffer(memory.buf, EXTRA_MEMORY_SIZE)
        after = _macos_memory._get_memory_footprint(pid)
        assert after - before == pytest.approx(EXTRA_MEMORY_SIZE, rel=0.3)
    finally:
        memory.close()
        memory.unlink()


# The children of the estimation test below live at module level, so that every start method can pickle them.
def no_extra_memory_child(ready: synchronize.Barrier, measured: synchronize.Barrier) -> None:
    ready.wait()
    measured.wait()


def extra_memory_child(ready: synchronize.Barrier, measured: synchronize.Barrier) -> None:
    memory = SharedMemory(size=EXTRA_MEMORY_SIZE, create=True)
    assert memory.buf is not None
    fill_buffer(memory.buf, EXTRA_MEMORY_SIZE)
    print(f'Using the memory... {memory.buf[-1]}')
    ready.wait()
    measured.wait()
    memory.close()
    memory.unlink()


def shared_extra_memory_child(ready: synchronize.Barrier, measured: synchronize.Barrier, memory: SharedMemory) -> None:
    assert memory.buf is not None
    # Fault every page in: untouched pages never enter the RSS (hiding the overcount this test guards
    # against) and are reclaimed first under memory pressure, which drops them from every mapper's PSS.
    page_sum = sum(memory.buf[::4096])
    print(f'Using the memory... {page_sum}')
    ready.wait()
    measured.wait()


# The estimation is asserted on absolute memory readings, which hold only as long as nothing else on the machine makes
# the kernel reclaim the pages allocated below. Running alongside the other test workers is enough to break that.
@pytest.mark.run_alone
# The start methods differ in how much memory the children share with the rest of the process tree, which is what the
# estimation has to account for. The default is `fork` up to Python 3.13 and `forkserver` from 3.14 on.
@pytest.mark.parametrize(
    'start_method',
    [
        pytest.param('fork', id='fork'),
        pytest.param('forkserver', id='forkserver'),
        pytest.param('spawn', id='spawn'),
    ],
)
def test_memory_estimation_does_not_overestimate_due_to_shared_memory(start_method: str) -> None:
    """Test that memory usage estimation is not overestimating memory usage by counting shared memory multiple times.

    In this test, the parent process is started and its memory usage is measured in situations where it is running
    child processes without additional memory, with shared additional memory and with own unshared additional memory.
    Child process without additional memory are used to estimate baseline memory usage of any child process.
    The following estimation is asserted by the test:
    additional_memory_size_estimate_per_shared_memory_child * number_of_sharing_children_processes is approximately
    equal to additional_memory_size_estimate_per_unshared_memory_child where the additional shared memory is exactly
    the same as the unshared memory.
    """

    if sys.platform not in {'linux', 'darwin'}:
        pytest.skip('Requires Linux or macOS process accounting')

    # The measuring process is a closure, which only `fork` can start. The children are started by `start_method`.
    fork_ctx = get_context('fork')
    estimated_memory_expectation = fork_ctx.Value('b', False)  # noqa: FBT003  # Common usage pattern for multiprocessing.Value

    def parent_process() -> None:
        ctx = cast('ForkContext | ForkServerContext | SpawnContext', get_context(start_method))
        children_count = 4
        # Memory calculation is not exact, so allow for some tolerance.
        test_tolerance = 0.3
        expected_mb = pytest.approx(ByteSize(EXTRA_MEMORY_SIZE).to_mb(), rel=test_tolerance)
        measurement_rounds = 3

        def get_additional_memory_estimation_while_running_processes(
            *, target: Callable, count: int = 1, use_shared_memory: bool = False
        ) -> float:
            processes = []
            ready = ctx.Barrier(parties=count + 1)
            measured = ctx.Barrier(parties=count + 1)
            shared_memory: SharedMemory | None = None
            memory_before = get_memory_info().current_size

            if use_shared_memory:
                shared_memory = SharedMemory(size=EXTRA_MEMORY_SIZE, create=True)
                assert shared_memory.buf is not None
                fill_buffer(shared_memory.buf, EXTRA_MEMORY_SIZE)
                extra_args = [shared_memory]
            else:
                extra_args = []

            for _ in range(count):
                p = ctx.Process(target=target, args=[ready, measured, *extra_args])
                p.start()
                processes.append(p)

            ready.wait()
            memory_during = get_memory_info().current_size
            measured.wait()

            for p in processes:
                p.join()

            if shared_memory:
                shared_memory.close()
                shared_memory.unlink()

            return (memory_during - memory_before).to_mb() / count

        # Some start methods launch long-lived helper processes (the fork server, the resource tracker) on first use.
        # They belong to the process tree and so to the estimate, but started inside a round they would inflate its
        # baseline. Start them ahead of the measurements, keeping the barriers referenced until the child is done. The
        # resource tracker is started explicitly: under `fork` no barrier registers with it, and every child creating
        # shared memory would start one of its own.
        resource_tracker.ensure_running()
        ready, measured = ctx.Barrier(parties=1), ctx.Barrier(parties=1)
        warm_up = ctx.Process(target=no_extra_memory_child, args=[ready, measured])
        warm_up.start()
        warm_up.join()
        assert warm_up.exitcode == 0

        # Under memory pressure the kernel reclaims cold pages, which silently leave the PSS readings and skew a
        # round's deltas, so a distorted round is re-measured. A genuine overcount of shared memory misses the
        # expectation several times over in every round, so the retries cannot mask it.
        for _ in range(measurement_rounds):
            additional_memory_simple_child = get_additional_memory_estimation_while_running_processes(
                target=no_extra_memory_child, count=children_count
            )
            additional_memory_extra_memory_child = (
                get_additional_memory_estimation_while_running_processes(
                    target=extra_memory_child, count=children_count
                )
                - additional_memory_simple_child
            )
            additional_memory_shared_extra_memory_child = (
                get_additional_memory_estimation_while_running_processes(
                    target=shared_extra_memory_child, count=children_count, use_shared_memory=True
                )
                - additional_memory_simple_child
            )

            # Both estimates could agree even if the OS charged the allocation to no process at all.
            shared_total = additional_memory_shared_extra_memory_child * children_count
            if (
                additional_memory_extra_memory_child == expected_mb
                and shared_total == expected_mb
                and shared_total == pytest.approx(additional_memory_extra_memory_child, rel=test_tolerance)
            ):
                estimated_memory_expectation.value = True
                break

            print(
                f'{additional_memory_shared_extra_memory_child=}\n'
                f'{children_count=}\n'
                f'{additional_memory_extra_memory_child=}\n'
                f'{shared_total=}'
            )

    process = fork_ctx.Process(target=parent_process)
    process.start()
    process.join()

    assert estimated_memory_expectation.value, (
        f'Estimated memory usage for process with shared memory does not meet the expectation under {start_method}.'
    )

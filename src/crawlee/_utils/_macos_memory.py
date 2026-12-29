from __future__ import annotations

import ctypes
import mmap
import os
import sys
from functools import cache
from logging import WARNING, getLogger
from threading import Lock
from typing import TYPE_CHECKING

from crawlee._utils.log import LoggerOnce

if TYPE_CHECKING:
    from collections.abc import Callable

    from psutil import Process

logger = getLogger(__name__)
logger_once = LoggerOnce(logger)

_RUSAGE_INFO_V0 = 0
_PROC_PIDLISTFDS = 1
_PROC_PIDREGIONINFO = 7
_PROX_FDTYPE_PSHM = 3
_PROC_PIDFDPSHMINFO = 5
_SM_TRUESHARED = 5
_REGION_FOOTPRINT = b'vm.self_region_footprint'
_region_lock = Lock()


def _reset_region_lock() -> None:
    """Keep a forked child from waiting for a sampling thread that only exists in the parent."""
    global _region_lock  # noqa: PLW0603
    _region_lock = Lock()


if sys.platform == 'darwin':
    os.register_at_fork(after_in_child=_reset_region_lock)


class _FdInfo(ctypes.Structure):
    """A file descriptor and its type, from Darwin's `sys/proc_info.h`."""

    _fields_ = (('fd', ctypes.c_int32), ('kind', ctypes.c_uint32))


class _PshmFdInfo(ctypes.Structure):
    """Layout of `pshm_fdinfo` in `sys/proc_info.h`. Only the mapped address is needed."""

    _fields_ = (
        ('file_info', ctypes.c_byte * 24),
        ('stat', ctypes.c_byte * 136),
        ('pshm_mappaddr', ctypes.c_uint64),
        ('name', ctypes.c_char * 1024),
    )


class _RegionInfo(ctypes.Structure):
    """Layout of `proc_regioninfo` in `sys/proc_info.h`, grouping fields we don't read."""

    _fields_ = (
        ('protection_and_flags', ctypes.c_uint32 * 4),
        ('pri_offset', ctypes.c_uint64),
        ('behavior_wiring_and_tag', ctypes.c_uint32 * 3),
        ('pri_pages_resident', ctypes.c_uint32),
        ('page_and_reference_counts', ctypes.c_uint32 * 5),
        ('pri_share_mode', ctypes.c_uint32),
        ('private_and_shared_pages', ctypes.c_uint32 * 2),
        ('pri_obj_id', ctypes.c_uint32),
        ('pri_depth', ctypes.c_uint32),
        ('pri_address', ctypes.c_uint64),
        ('pri_size', ctypes.c_uint64),
    )


class _RUsageInfoV0(ctypes.Structure):
    """Layout of Apple's `rusage_info_v0` in `sys/resource.h`."""

    _fields_ = (
        ('ri_uuid', ctypes.c_uint8 * 16),
        ('ri_user_time', ctypes.c_uint64),
        ('ri_system_time', ctypes.c_uint64),
        ('ri_pkg_idle_wkups', ctypes.c_uint64),
        ('ri_interrupt_wkups', ctypes.c_uint64),
        ('ri_pageins', ctypes.c_uint64),
        ('ri_wired_size', ctypes.c_uint64),
        ('ri_resident_size', ctypes.c_uint64),
        ('ri_phys_footprint', ctypes.c_uint64),
        ('ri_proc_start_abstime', ctypes.c_uint64),
        ('ri_proc_exit_abstime', ctypes.c_uint64),
    )


@cache
def _load_libproc() -> ctypes.CDLL:
    """Load the process accounting API once per process."""
    libproc = ctypes.CDLL('/usr/lib/libproc.dylib')
    libproc.proc_pid_rusage.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_void_p)
    libproc.proc_pid_rusage.restype = ctypes.c_int
    libproc.proc_pidinfo.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int)
    libproc.proc_pidfdinfo.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_void_p, ctypes.c_int)
    return libproc


@cache
def _get_sysctl() -> Callable[..., int]:
    sysctl = ctypes.CDLL(None).sysctlbyname
    sysctl.argtypes = (
        ctypes.c_char_p,
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_size_t),
        ctypes.c_void_p,
        ctypes.c_size_t,
    )
    return sysctl


def _shared_memory_addresses(pid: int) -> set[int]:
    """Find POSIX shared mappings without walking every virtual memory region in the process."""
    libproc = _load_libproc()
    capacity = libproc.proc_pidinfo(pid, _PROC_PIDLISTFDS, 0, None, 0)
    if capacity <= 0:
        return set()
    entries = (_FdInfo * (capacity // ctypes.sizeof(_FdInfo)))()
    length = libproc.proc_pidinfo(pid, _PROC_PIDLISTFDS, 0, entries, ctypes.sizeof(entries))
    if not 0 < length <= ctypes.sizeof(entries):
        return set()

    addresses = set()
    info = _PshmFdInfo()
    for i in range(length // ctypes.sizeof(_FdInfo)):
        entry = entries[i]
        if entry.kind != _PROX_FDTYPE_PSHM:
            continue
        size = libproc.proc_pidfdinfo(pid, entry.fd, _PROC_PIDFDPSHMINFO, ctypes.byref(info), ctypes.sizeof(info))
        if size == ctypes.sizeof(info) and info.pshm_mappaddr:
            # mmap can keep a second descriptor for the same mapping.
            addresses.add(info.pshm_mappaddr)
    return addresses


def _read_region(pid: int, address: int) -> _RegionInfo | None:
    region = _RegionInfo()
    size = _load_libproc().proc_pidinfo(pid, _PROC_PIDREGIONINFO, address, ctypes.byref(region), ctypes.sizeof(region))
    if size != ctypes.sizeof(region) or region.pri_address != address:
        return None
    return region


def get_shared_memory_overcount(sizes: dict[int, int]) -> int:
    """Return the bytes charged more than once for matching POSIX mappings within this sample."""
    try:
        mappings = {pid: _shared_memory_addresses(pid) for pid, size in sizes.items() if size}
        if sum(bool(addresses) for addresses in mappings.values()) <= 1:
            return 0
        sysctl = _get_sysctl()
    except (OSError, AttributeError):
        return 0

    # By default a region reports every resident page in the backing object, even for a reader that touched none.
    # Request per-process charges only during the region reads. This setting belongs to the calling process.
    previous = ctypes.c_int()
    length = ctypes.c_size_t(ctypes.sizeof(previous))
    enabled = ctypes.c_int(1)
    charges: dict[tuple[int, int, int], int] = {}
    with _region_lock:
        if sysctl(_REGION_FOOTPRINT, ctypes.byref(previous), ctypes.byref(length), ctypes.byref(enabled), length.value):
            return 0
        try:
            for pid, addresses in mappings.items():
                remaining = sizes[pid]
                for address in addresses:
                    region = _read_region(pid, address)
                    if not region or region.pri_share_mode != _SM_TRUESHARED or not region.pri_obj_id:
                        continue
                    charged = region.pri_pages_resident * mmap.PAGESIZE
                    if not 0 < charged <= min(region.pri_size, remaining):
                        continue
                    remaining -= charged
                    key = (region.pri_obj_id, region.pri_offset, region.pri_size)
                    charges[key] = charges.get(key, 0) + charged
        finally:
            if sysctl(_REGION_FOOTPRINT, None, None, ctypes.byref(previous), ctypes.sizeof(previous)):
                logger_once.log(
                    'Unable to restore macOS region accounting.', key='region_restore_failed', level=WARNING
                )

    # Two partial readers may have touched disjoint pages. Only subtract charges beyond the size of the mapping.
    return sum(max(0, charged - size) for (_, _, size), charged in charges.items())


def _get_memory_footprint(pid: int) -> int:
    """Return the memory charged to a live process, or zero if no reading is available."""
    usage = _RUsageInfoV0()
    result = _load_libproc().proc_pid_rusage(pid, _RUSAGE_INFO_V0, ctypes.byref(usage))
    if result != 0 or usage.ri_proc_exit_abstime:
        return 0
    return int(usage.ri_phys_footprint)


def get_used_memory(process: Process) -> int:
    """Use the macOS footprint, which excludes clean mappings such as shared libraries.

    Raises:
        psutil.Error: If the process refuses inspection or is gone.
    """
    try:
        footprint = _get_memory_footprint(process.pid)
    except OSError:
        footprint = 0
    if footprint:
        return footprint

    rss = int(process.memory_info().rss)
    logger_once.log(
        'Unable to read the macOS memory footprint of a process, falling back to RSS for it - shared memory may be '
        'counted repeatedly.',
        key='footprint_unavailable',
        level=WARNING,
    )
    return rss

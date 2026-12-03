from __future__ import annotations

import ctypes
from functools import cache
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from psutil import Process

_RUSAGE_INFO_V0 = 0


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
    return libproc


def _get_memory_footprint(pid: int) -> int:
    """Return the memory charged to a live process, or zero if no reading is available."""
    usage = _RUsageInfoV0()
    result = _load_libproc().proc_pid_rusage(pid, _RUSAGE_INFO_V0, ctypes.byref(usage))
    if result != 0 or usage.ri_proc_exit_abstime:
        return 0
    return int(usage.ri_phys_footprint)


def get_used_memory(process: Process) -> int:
    """Use the macOS footprint, which excludes clean mappings such as shared libraries."""
    try:
        footprint = _get_memory_footprint(process.pid)
    except OSError:
        footprint = 0
    return footprint or int(process.memory_info().rss)

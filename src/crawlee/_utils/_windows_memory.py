from __future__ import annotations

import ctypes
import mmap
import sys
from ctypes import wintypes

_PROCESS_QUERY_INFORMATION = 0x0400
_PROCESS_VM_READ = 0x0010
_ERROR_BAD_LENGTH = 24
_SHARED_PAGE = 1 << 8
_SHARE_COUNT_MASK = 0b111

if sys.platform == 'win32':
    _kernel32 = ctypes.WinDLL('kernel32', use_last_error=True)
    _open_process = _kernel32.OpenProcess
    _open_process.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    _open_process.restype = wintypes.HANDLE
    _close_handle = _kernel32.CloseHandle
    _close_handle.argtypes = (wintypes.HANDLE,)
    _close_handle.restype = wintypes.BOOL
    _query_working_set = _kernel32.K32QueryWorkingSet
    _query_working_set.argtypes = (wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD)
    _query_working_set.restype = wintypes.BOOL

    def get_proportional_memory(pid: int, rss: int) -> int:
        """Return the process's private resident memory plus its share of shared pages."""
        handle = _open_process(_PROCESS_QUERY_INFORMATION | _PROCESS_VM_READ, 0, pid)
        if not handle:
            raise ctypes.WinError(ctypes.get_last_error())

        try:
            # The working set can grow between the RSS read and the query.
            capacity = rss // mmap.PAGESIZE + 1
            for _ in range(3):
                entries = (ctypes.c_size_t * (capacity + 1))()
                if _query_working_set(handle, entries, ctypes.sizeof(entries)):
                    break
                error = ctypes.get_last_error()
                if error != _ERROR_BAD_LENGTH:
                    raise ctypes.WinError(error)
                capacity = max(capacity * 2, entries[0])
            else:
                raise ctypes.WinError(error)
        finally:
            _close_handle(handle)

        # QueryWorkingSet writes the entry count first, followed by one pointer-sized word per page.
        pages = memoryview(entries).cast('B').cast('P')[1 : entries[0] + 1]
        page_count = 0.0
        for flags in pages:
            # Windows exposes at most seven sharers, so heavily shared pages can still be overcounted.
            share_count = (flags >> 5) & _SHARE_COUNT_MASK if flags & _SHARED_PAGE else 1
            page_count += 1 / max(share_count, 1)
        return round(page_count * mmap.PAGESIZE)

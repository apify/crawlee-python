from __future__ import annotations

from crawlee.statistics import Statistics


async def test_discarded_request_not_counted() -> None:
    """A discarded request isn't counted when it's reported as finished afterwards."""
    async with Statistics.with_default_state() as statistics:
        statistics.record_request_processing_start('request')
        statistics.discard_request_record('request')
        statistics.record_request_processing_success('request', retry_count=0)

    assert statistics.state.requests_succeeded == 0

from __future__ import annotations

from crawlee.events import EventStatusMessageData


def test_status_message_data_wire_names() -> None:
    """`EventStatusMessageData` reads and writes the camelCase names that Crawlee for JS uses."""
    event_data = EventStatusMessageData.model_validate(
        {'crawlerId': 'my-crawler', 'message': 'Done.', 'isStatusMessageTerminal': True, 'level': 'INFO'}
    )

    assert event_data.crawler_id == 'my-crawler'
    assert event_data.is_status_message_terminal is True
    assert event_data.model_dump(by_alias=True) == {
        'crawlerId': 'my-crawler',
        'message': 'Done.',
        'isStatusMessageTerminal': True,
        'level': 'INFO',
    }

from __future__ import annotations

import json
from typing import Any


def json_snapshot(value: Any) -> Any:
    """Return an independent copy of `value`, round-tripped through JSON.

    The memory backend copies the items it returns with it, so that changing a returned item doesn't change the stored
    one.
    """
    return json.loads(json.dumps(value, ensure_ascii=False))

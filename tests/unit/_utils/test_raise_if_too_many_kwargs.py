from contextlib import nullcontext
from typing import Any

import pytest

from crawlee._utils.raise_if_too_many_kwargs import raise_if_too_many_kwargs


@pytest.mark.parametrize(
    ('kwargs', 'should_raise'),
    [
        pytest.param({'alias': 'alias', 'name': None, 'id': None}, False, id='alias-only'),
        pytest.param({'alias': None, 'name': 'name', 'id': None}, False, id='name-only'),
        pytest.param({'alias': None, 'name': None, 'id': 'id'}, False, id='id-only'),
        pytest.param({'alias': 'alias', 'name': 'name', 'id': None}, True, id='alias-and-name'),
        pytest.param({'alias': 'alias', 'name': None, 'id': 'id'}, True, id='alias-and-id'),
        pytest.param({'alias': None, 'name': 'name', 'id': 'id'}, True, id='name-and-id'),
        pytest.param({'alias': 'alias', 'name': 'name', 'id': 'id'}, True, id='all-three'),
        pytest.param({'alias': None, 'name': None, 'id': None}, False, id='none'),
    ],
)
def test_limit_kwargs_default(kwargs: dict[str, Any], *, should_raise: bool) -> None:
    context = pytest.raises(ValueError, match=r'^Only one of .*') if should_raise else nullcontext()
    with context:
        raise_if_too_many_kwargs(**kwargs)


@pytest.mark.parametrize(
    ('kwargs', 'should_raise'),
    [
        pytest.param({'alias': 'alias', 'name': 'name', 'id': 'id'}, True, id='all-three'),
        pytest.param({'alias': 'alias', 'name': 'name', 'id': None}, False, id='alias-and-name'),
    ],
)
def test_limit_kwargs(kwargs: dict[str, Any], *, should_raise: bool) -> None:
    context = pytest.raises(ValueError, match=r'^Only one of .*') if should_raise else nullcontext()
    with context:
        raise_if_too_many_kwargs(max_kwargs=2, **kwargs)

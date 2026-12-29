from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any

from crawlee.errors import BrowserLaunchError

if TYPE_CHECKING:
    from collections.abc import Mapping


def create_launch_error(launch_options: Mapping[str, Any]) -> BrowserLaunchError:
    """Create an error for a failed Playwright launch that names the likely fixes."""
    message = ['Failed to launch the browser.']

    if executable_path := launch_options.get('executable_path'):
        message.append(f'Check that the executable path "{executable_path}" is correct.')

    if os.environ.get('APIFY_IS_AT_HOME'):
        message.append(
            'Make sure your Dockerfile extends an `apify/actor-python-playwright` image with the right browser.'
        )

    # Without a channel, the command installs only the browsers bundled with Playwright, not Google Chrome or Edge.
    install_command = 'playwright install --with-deps'
    if channel := launch_options.get('channel'):
        install_command += f' {channel}'
    message.append(f'Try installing the browser and its dependencies with `{install_command}`.')
    message.append('The original error is available as `__cause__`.')

    return BrowserLaunchError(' '.join(message))

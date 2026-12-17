import asyncio
import secrets

from crawlee.crawlers import ParselCrawler, ParselCrawlingContext
from crawlee.proxy_configuration import ProxyInfo


class StickyProxyConfiguration:
    """Give each session its own IP address of a provider that keeps one per username."""

    def __init__(self, *, username: str, password: str) -> None:
        self._username = username
        self._password = password

    async def new_proxy_info(self, proxy_info: ProxyInfo | None, /) -> ProxyInfo | None:
        if proxy_info is not None:
            # A restored session keeps its username, and with it its IP address.
            username = proxy_info.username
        else:
            username = f'{self._username}-session-{secrets.token_hex(4)}'

        # The persisted state doesn't store the password, so put it back.
        return ProxyInfo(
            url=f'http://{username}:{self._password}@proxy.example.com:8000',
            scheme='http',
            hostname='proxy.example.com',
            port=8000,
            username=username,
            password=self._password,
        )


async def main() -> None:
    proxy_configuration = StickyProxyConfiguration(username='user', password='secret')
    crawler = ParselCrawler(proxy_configuration=proxy_configuration)

    @crawler.router.default_handler
    async def default_handler(context: ParselCrawlingContext) -> None:
        context.log.info('Proxy for the current request: %s', context.proxy_info)

    await crawler.run(['https://crawlee.dev/'])


if __name__ == '__main__':
    asyncio.run(main())

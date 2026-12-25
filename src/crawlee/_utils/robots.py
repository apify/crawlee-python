from __future__ import annotations

from logging import getLogger
from typing import TYPE_CHECKING

from protego import Protego
from yarl import URL

from crawlee._utils.docs import docs_group
from crawlee._utils.sitemap import Sitemap
from crawlee._utils.urls import filter_url
from crawlee._utils.web import is_status_code_client_error, is_status_code_server_error

if TYPE_CHECKING:
    from typing import Self

    from crawlee._types import EnqueueStrategy
    from crawlee.http_clients._types import IHttpClient
    from crawlee.proxy_configuration import ProxyInfo
    from crawlee.sessions import SessionCookies
    from crawlee.sessions._types import ISession


logger = getLogger(__name__)


@docs_group('Other')
class RobotsTxtFile:
    """A parsed robots.txt file.

    Create an instance with `find`, `load`, or `from_content`. It checks whether a URL may be crawled, returns the crawl
    delay, and lists the sitemaps declared in the file.
    """

    def __init__(
        self,
        url: str,
        robots: Protego,
        *,
        http_client: IHttpClient | None = None,
        proxy_info: ProxyInfo | None = None,
    ) -> None:
        """Initialize a new instance.

        In most cases, use `find`, `load`, or `from_content` to create an instance.

        Args:
            url: The URL of the robots.txt file. The rules apply to URLs of the same origin.
            robots: The parsed content of the robots.txt file.
            http_client: The `IHttpClient` instance used to fetch the sitemaps listed in the file.
            proxy_info: Optional `ProxyInfo` to be used when fetching the sitemaps.
        """
        self._robots = robots
        self._original_url = URL(url).origin()
        self._http_client = http_client
        self._proxy_info = proxy_info

    @classmethod
    async def from_content(
        cls,
        url: str,
        content: str,
        *,
        http_client: IHttpClient | None = None,
        proxy_info: ProxyInfo | None = None,
    ) -> Self:
        """Create a `RobotsTxtFile` instance from the given content.

        Args:
            url: The URL associated with the robots.txt file.
            content: The raw string content of the robots.txt file to be parsed.
            http_client: The `IHttpClient` instance used to fetch the sitemaps listed in the file. Required for
                `parse_sitemaps` and `parse_urls_from_sitemaps`.
            proxy_info: Optional `ProxyInfo` to be used when fetching the sitemaps. If None, no proxy is used.
        """
        robots = Protego.parse(content)
        return cls(url, robots, http_client=http_client, proxy_info=proxy_info)

    @classmethod
    async def load(
        cls,
        url: str,
        http_client: IHttpClient,
        *,
        proxy_info: ProxyInfo | None = None,
        session: ISession | None = None,
        cookies: SessionCookies | None = None,
    ) -> Self:
        """Load the robots.txt file for a given URL.

        Args:
            url: The direct URL of the robots.txt file to be loaded.
            http_client: The HTTP client used to perform the network request for fetching the robots.txt file.
            proxy_info: The proxy to fetch the robots.txt file and its sitemaps through, instead of the proxy of
                `session`.
            session: The session whose cookies the robots.txt request sends and stores, and whose proxy the file and its
                sitemaps are fetched through. The sitemaps are fetched without the cookies of the session.
            cookies: The cookies the robots.txt request sends and stores instead of the cookies of `session`.
        """
        if proxy_info is None and session is not None:
            proxy_info = session.proxy_info

        try:
            response = await http_client.send_request(url, session=session, cookies=cookies, proxy_info=proxy_info)

            async with response:
                status_code = response.status_code
                if is_status_code_client_error(status_code):
                    # A 4xx response means the file is unavailable, so crawling is unrestricted (RFC 9309, section
                    # 2.3.1.3).
                    body = b'User-agent: *\nAllow: /'
                elif is_status_code_server_error(status_code):
                    # A 5xx response means the file is unreachable, so assume complete disallow (RFC 9309, section
                    # 2.3.1.4).
                    body = b'User-agent: *\nDisallow: /'
                else:
                    body = await response.read()
            # `utf-8-sig` drops a leading byte order mark, which would otherwise hide the first rule line from Protego.
            # Bytes that are not UTF-8 become U+FFFD. Protego decodes the same bytes in a URL to U+FFFD too, so a rule
            # path that holds such a byte matches the URL it is written for.
            robots = Protego.parse(body.decode('utf-8-sig', errors='replace'))

        except Exception as e:
            logger.warning('Failed to fetch from robots.txt from "%s" with error: "%s"', url, e)
            raise

        return cls(url, robots, http_client=http_client, proxy_info=proxy_info)

    @classmethod
    async def find(
        cls,
        url: str,
        http_client: IHttpClient,
        *,
        proxy_info: ProxyInfo | None = None,
        session: ISession | None = None,
        cookies: SessionCookies | None = None,
    ) -> Self:
        """Determine the location of a robots.txt file for a URL and fetch it.

        Args:
            url: The URL whose domain will be used to find the corresponding robots.txt file.
            http_client: The HTTP client used to perform the network request for fetching the robots.txt file.
            proxy_info: The proxy to fetch the robots.txt file and its sitemaps through, instead of the proxy of
                `session`.
            session: The session whose cookies the robots.txt request sends and stores, and whose proxy the file and its
                sitemaps are fetched through. The sitemaps are fetched without the cookies of the session.
            cookies: The cookies the robots.txt request sends and stores instead of the cookies of `session`.
        """
        robots_url = URL(url).with_path('/robots.txt')
        return await cls.load(str(robots_url), http_client, proxy_info=proxy_info, session=session, cookies=cookies)

    def is_allowed(self, url: str, *, user_agent: str = '*') -> bool:
        """Check if the given URL is allowed for the given user agent.

        The rules apply only to the origin (scheme, host and port) of the robots.txt file. For a URL of any other
        origin, including the `www.` or `http://` version of the same site, the file has no rules and the result is
        always `True`. To check such a URL, load the robots.txt file of its own origin.

        Args:
            url: The URL to check against the robots.txt rules.
            user_agent: The user-agent string to check permissions for. Defaults to '*' which matches any user-agent.
        """
        check_url = URL(url)
        # Compare string forms, because `URL` equality treats an explicit default port as another origin.
        if str(check_url.origin()) != str(self._original_url):
            return True
        return bool(self._robots.can_fetch(str(check_url), user_agent))

    def get_sitemaps(self, *, enqueue_strategy: EnqueueStrategy) -> list[str]:
        """Get the list of sitemap URLs from the robots.txt file, filtered by enqueue strategy.

        Args:
            enqueue_strategy: Strategy used to filter sitemap entries relative to the robots.txt URL's host.
                Pass `'same-hostname'` to match the sitemap protocol's same-host expectation, or `'all'` to
                disable host filtering. Regardless of the strategy, entries with non-`http(s)` schemes are
                always filtered out.
        """
        sitemaps: list[str] = []
        for sitemap_url in self._robots.sitemaps:
            ok, reason = filter_url(target=sitemap_url, strategy=enqueue_strategy, origin=self._original_url)
            if not ok:
                logger.warning(
                    'Skipping sitemap %r listed in robots.txt at %r: %s.', sitemap_url, str(self._original_url), reason
                )
                continue
            sitemaps.append(sitemap_url)
        return sitemaps

    def get_crawl_delay(self, *, user_agent: str = '*') -> float | None:
        """Get the crawl delay for the given user agent.

        Args:
            user_agent: The user-agent string to check the crawl delay for. Defaults to '*' which matches any
                user-agent.
        """
        return self._robots.crawl_delay(user_agent)

    async def parse_sitemaps(self, *, enqueue_strategy: EnqueueStrategy) -> Sitemap:
        """Parse the sitemaps from the robots.txt file and return a `Sitemap` instance.

        Args:
            enqueue_strategy: Forwarded to `get_sitemaps`; see that method for details.
        """
        sitemaps = self.get_sitemaps(enqueue_strategy=enqueue_strategy)
        if not self._http_client:
            raise ValueError('HTTP client is required to parse sitemaps.')

        return await Sitemap.load(
            sitemaps,
            self._http_client,
            proxy_info=self._proxy_info,
            parse_sitemap_options={'enqueue_strategy': enqueue_strategy},
        )

    async def parse_urls_from_sitemaps(self, *, enqueue_strategy: EnqueueStrategy) -> list[str]:
        """Parse the sitemaps in the robots.txt file and return a list of URLs.

        Args:
            enqueue_strategy: Forwarded to `get_sitemaps`; see that method for details.
        """
        sitemap = await self.parse_sitemaps(enqueue_strategy=enqueue_strategy)
        return sitemap.urls

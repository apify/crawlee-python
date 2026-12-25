import asyncio

from crawlee.crawlers import BasicCrawlingContext, HttpCrawler, HttpCrawlingContext
from crawlee.errors import SessionError


async def main() -> None:
    crawler = HttpCrawler()

    @crawler.router.default_handler
    async def handler(context: HttpCrawlingContext) -> None:
        # First attempt: establish cookies, then raise to trigger a retry.
        if not context.session.cookies:
            await context.send_request('https://httpbingo.org/cookies/set?logged_in=1')
            raise RuntimeError('retry with cookies')

        # The retry is pinned to the same session, so the cookies are still here.
        context.log.info('Cookies: %s', context.session.cookies.get_cookies_as_dicts())

    @crawler.error_handler
    async def pin_session(context: BasicCrawlingContext, error: Exception) -> None:
        if isinstance(error, SessionError) or not context.session.is_usable:
            # The session is retired or gone, so let the pool pick another one.
            context.request.session_id = None
        else:
            context.request.session_id = context.session.id

    await crawler.run(['https://httpbingo.org/cookies'])


if __name__ == '__main__':
    asyncio.run(main())

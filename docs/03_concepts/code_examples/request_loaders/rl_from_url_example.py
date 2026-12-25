import asyncio
import re

from crawlee.http_clients import ImpitHttpClient
from crawlee.request_loaders import RequestList, requests_from_url


async def main() -> None:
    # Load the requests from a remote list of URLs.
    request_list = RequestList(
        requests_from_url(
            'https://crawlee.dev/llms.txt',
            ImpitHttpClient(),
            # Only include URLs of the Python documentation.
            regex=re.compile(r'https://crawlee\.dev/python/[^\s)]*'),
            label='docs',
        )
    )

    # Fetch and process requests from the list.
    while request := await request_list.fetch_next_request():
        # Do something with it...
        print(f'Processing {request.url}')

        # And mark it as handled.
        await request_list.mark_request_as_handled(request)


if __name__ == '__main__':
    asyncio.run(main())

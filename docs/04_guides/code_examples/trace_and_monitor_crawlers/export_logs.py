import asyncio

from opentelemetry.logs import set_logger_provider
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import (
    BatchLogRecordProcessor,
    ConsoleLogRecordExporter,
)

from crawlee.crawlers import ParselCrawler, ParselCrawlingContext
from crawlee.otel import CrawlerInstrumentor


async def main() -> None:
    # Set up the OpenTelemetry logger provider and exporter
    provider = LoggerProvider()
    provider.add_log_record_processor(BatchLogRecordProcessor(ConsoleLogRecordExporter()))
    set_logger_provider(provider)
    # The instrumentor forwards the logs by default
    CrawlerInstrumentor().instrument()

    crawler = ParselCrawler(max_requests_per_crawl=10)

    @crawler.router.default_handler
    async def handler(context: ParselCrawlingContext) -> None:
        context.log.info('Processing %s ...', context.request.url)

    await crawler.run(['https://crawlee.dev/'])
    provider.shutdown()


if __name__ == '__main__':
    asyncio.run(main())

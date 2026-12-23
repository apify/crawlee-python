---
id: upgrading-to-v2
title: Upgrading to v2
description: Breaking changes and migration guide for upgrading from Crawlee for Python v1 to v2.
---

This page summarizes the breaking changes between Crawlee for Python v1 and v2.

## Python version support

We drop support for Python 3.10, which reached its end of life in October 2026. The minimum supported version is now Python 3.11.

## Storage clients are renamed to storage backends

The pluggable storage implementations are called storage backends, and the `crawlee.storage_clients` package is now `crawlee.storage_backends`. The v1 names don't exist in v2, so update your imports and arguments:

- `StorageClient`, `MemoryStorageClient`, `FileSystemStorageClient`, `SqlStorageClient` and `RedisStorageClient` are now `StorageBackend`, `MemoryStorageBackend`, `FileSystemStorageBackend`, `SqlStorageBackend` and `RedisStorageBackend`.
- `DatasetClient`, `KeyValueStoreClient` and `RequestQueueClient` are now `DatasetBackend`, `KeyValueStoreBackend` and `RequestQueueBackend`. Their built-in implementations follow the same pattern, for example `FileSystemDatasetClient` is now `FileSystemDatasetBackend`.
- The `storage_client` argument is now `storage_backend`. The rename covers `BasicCrawler`, `ServiceLocator`, `Dataset.open`, `KeyValueStore.open` and `RequestQueue.open`. The `to_kvs_storage_client` argument of `Dataset.export_to` is now `to_kvs_storage_backend`. A custom request manager opener passed to `ThrottlingRequestManager` must accept `storage_backend`.
- `ServiceLocator.get_storage_client` and `ServiceLocator.set_storage_client` are now `get_storage_backend` and `set_storage_backend`.

A custom storage backend has more names to update. The `StorageBackend` methods `create_dataset_client`, `create_kvs_client`, `create_rq_client` and `get_storage_client_cache_key` are now `create_dataset_backend`, `create_kvs_backend`, `create_rq_backend` and `get_storage_backend_cache_key`. In a subclass of a built-in backend, rename your overrides too, since a method under its old name is never called. The `client` argument of the `Dataset`, `KeyValueStore` and `RequestQueue` constructors is now `backend`. The `storage_client` argument of `Storage.open` and of the SQL dataset, key-value store and request queue backends is now `storage_backend`. The Redis dataset, key-value store and request queue backends take the `RedisStorageBackend` as `storage_backend` instead of a Redis client as `redis`. `StorageInstanceManager.open_storage_instance` takes `backend_opener_coro` and `storage_backend_cache_key` instead of `client_opener_coro` and `storage_client_cache_key`. It also requires a new `register_close_callback` argument. Pass it the `on_close` method of your storage backend.

**Before (v1):**

```python
from crawlee import service_locator
from crawlee.crawlers import ParselCrawler
from crawlee.storage_clients import MemoryStorageClient

service_locator.set_storage_client(MemoryStorageClient())
crawler = ParselCrawler(storage_client=MemoryStorageClient())
```

**Now (v2):**

```python
from crawlee import service_locator
from crawlee.crawlers import ParselCrawler
from crawlee.storage_backends import MemoryStorageBackend

storage_backend = MemoryStorageBackend()
service_locator.set_storage_backend(storage_backend)
crawler = ParselCrawler(storage_backend=storage_backend)
```

## Protocols start with `I`

A protocol starts with `I`, a callable protocol ends with `Function`, and an abstract class that only helps implement a protocol starts with `Base`. Update your imports:

- `HttpClient` is now `BaseHttpClient`. For details, see [HTTP clients](#http-clients).
- `PydanticAiHtmlExtractor` and `PydanticAiHtmlDistiller` are now `IPydanticAiHtmlExtractor` and `IPydanticAiHtmlDistiller`. Their base classes `BasePydanticAiHtmlExtractor` and `BasePydanticAiHtmlDistiller` keep their names.

The protocols that public signatures use are now exported, so you can type your own code against them without importing from private modules:

- `crawlee.crawlers` exports the protocols of the crawling context helpers: `AddRequestsFunction`, `EnqueueLinksFunction`, `ExtendTimeoutFunction`, `ExtractLinksFunction`, `GetKeyValueStoreFunction`, `PushDataFunction`, `SendRequestFunction` and `UseStateFunction`, plus `BlockRequestsFunction` of `PlaywrightPreNavCrawlingContext` and `ExtractFunction` of `PydanticAiCrawlingContext`.
- `crawlee.request_loaders` exports `OpenRequestManagerFunction`, the type of the `request_manager_opener` argument of `ThrottlingRequestManager`.
- `crawlee.proxy_configuration` exports `NewUrlFunction`, the type of the `new_url_function` argument of `ProxyConfiguration`. In v1, it was the private `_NewUrlFunction`.

## Keyword-only arguments

Secondary arguments of the public API are now keyword-only. The main argument of each call, such as a key, a value, a selector or a path, stays positional. In the following signatures, the arguments after `*` are keyword-only. Passing one of them positionally raises `TypeError`, so pass it by name:

- `context.push_data(data, *, dataset_id, dataset_name, dataset_alias)`.
- `context.add_requests(requests, *, rq_id, rq_name, rq_alias)`.
- `BasicCrawler.get_data(*, dataset_id, dataset_name, dataset_alias, ...)` and `BasicCrawler.export_data(path, *, dataset_id, dataset_name, dataset_alias, ...)`.
- `KeyValueStore.set_value(key, value, *, content_type)`, also on the key-value store returned by `context.get_key_value_store()`.
- `KeyValueStore.iterate_keys`, `iterate_values`, `iterate_entries` and `list_keys`, which take `exclusive_start_key` and `limit` by keyword only.
- `Dataset.export_to(key, *, content_type, to_kvs_id, ...)`.
- `ConcurrencySettings(*, min_concurrency, max_concurrency, max_tasks_per_minute, desired_concurrency)`.
- `ServiceLocator(*, configuration, storage_backend)`.
- `RequestList(requests, *, name, persist_state_key, persist_requests_key, ...)`.
- `AdaptivePlaywrightCrawler.with_beautifulsoup_static_parser(*, ...)` and `with_parsel_static_parser(*, ...)`.
- `AdaptivePlaywrightCrawlingContext.wait_for_selector`, `query_selector_one`, `query_selector_all` and `parse_with_static_parser`, which take `timeout` by keyword only.
- `HeaderGenerator.get_specific_headers(header_names, *, browser_type)`.
- `BrowserController.new_page(*, browser_new_context_options, proxy_info)`, including the Playwright and Stagehand controllers.
- `context.block_requests(*, url_patterns, extra_url_patterns)`, and `block_requests(page, *, url_patterns, extra_url_patterns)`.
- `PlaywrightPersistentBrowser(browser_type, user_data_dir, *, browser_launch_options)`.
- `AbstractHttpParser.find_links(parsed_content, selector, *, attribute)`, including the built-in parsers. Custom parsers keep working, since the crawler passes `attribute` by keyword.

**Before (v1):**

```python
from datetime import timedelta

from crawlee.crawlers import (
    AdaptivePlaywrightCrawler,
    AdaptivePlaywrightCrawlingContext,
)


async def main() -> None:
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        kvs = await context.get_key_value_store()
        # highlight-next-line
        await kvs.set_value('url', context.request.url, 'text/plain')
        # highlight-next-line
        h2 = await context.query_selector_one('h2', timedelta(seconds=5))

    await crawler.run(['https://crawlee.dev/'])
```

**Now (v2):**

```python
from datetime import timedelta

from crawlee.crawlers import (
    AdaptivePlaywrightCrawler,
    AdaptivePlaywrightCrawlingContext,
)


async def main() -> None:
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser()

    @crawler.router.default_handler
    async def request_handler(context: AdaptivePlaywrightCrawlingContext) -> None:
        kvs = await context.get_key_value_store()
        # highlight-next-line
        await kvs.set_value('url', context.request.url, content_type='text/plain')
        # highlight-next-line
        h2 = await context.query_selector_one('h2', timeout=timedelta(seconds=5))

    await crawler.run(['https://crawlee.dev/'])
```

## `Configuration` is immutable

`Configuration` instances are frozen, as in Crawlee JS v4. Assigning to a setting raises a `ValidationError`. Pass the value to the constructor instead, and register the instance before you create a crawler or open a storage:

**Before (v1):**

```python
from crawlee import service_locator

service_locator.get_configuration().purge_on_start = False
```

**Now (v2):**

```python
from crawlee import service_locator
from crawlee.configuration import Configuration

service_locator.set_configuration(Configuration(purge_on_start=False))
```

To get a modified copy of an existing instance, use `model_copy(update=...)`. It takes field names, not the `CRAWLEE_` aliases, and doesn't validate the values.

## Crawler methods use the crawler's services

While a public method of a crawler runs, such as `run()` or `add_requests()`, `service_locator` returns the crawler's configuration and storage backend, also in the request handlers. In v1, it always returned the global ones. A storage opened in a request handler without a `storage_backend` now uses the crawler's storage backend, and `service_locator.get_configuration()` and `Configuration.get_global_configuration()` return the crawler's configuration there. The components a crawler creates use its services too, such as the log level it applies when it configures logging, the browser launch defaults of its browser pool and the storage backend that its load signals watch. For details, see [Service locator](../concepts/service-locator#services-in-crawler-methods).

Note that:

- `service_locator.set_configuration()` and `service_locator.set_storage_backend()` called within a crawler method act on the crawler's services. Once the crawler has a service, because you passed it or the crawler used it, as in a request handler, setting another instance raises a `ServiceConflictError`. In v1, they acted on the global services.
- A crawler created within a method of another crawler takes that crawler's services for the ones you don't pass. In v1, it took the global ones.
- An event listener registered within a crawler method, such as in a request handler, runs with the crawler's services, whoever emits the event. A listener registered elsewhere runs with the global services, as in v1, also for the events that a crawler emits.
- A crawler takes a storage backend you don't pass from the global services when it first uses one, so you can still register a global storage backend after you create the crawler. In v1, creating the crawler took the global storage backend, so registering one afterwards raised a `ServiceConflictError`.
- `Configuration.get_global_configuration()` called on a subclass of `Configuration` within a crawler method checks the crawler's configuration. With a `MyConfiguration` registered globally and a plain `Configuration` passed to the crawler, it raises a `TypeError` in a request handler.
- A `ThrottlingRequestManager` without a `service_locator`, or with the public `service_locator`, keeps the service locator active when you create it. A `RequestList`, `SitemapRequestLoader`, `Statistics` or `SessionPool` without its own key-value store keeps it for the store it persists to, and `Statistics` for its error snapshots. Created at the top level of a script, they use the global services, also when you pass them to a crawler with services of its own. In v1, they opened their stores through the global services when they first used them.
- The default event manager takes its intervals from the configuration active where something first uses it, such as the configuration of the first crawler that runs. In v1, it took them from the global configuration.
- `HttpxHttpClient` sets the level of the `httpx2` logger whenever it opens a connection pool, as for its first request, from the configuration active there. In v1, it set the level when it was created, from the global configuration.

`service_locator` raises an `AttributeError` on attribute writes. To drop the services between tests, call `service_locator.reset()`, which also drops the event manager and the cached storages. To replace a service in a test, set it with `service_locator.set_*()` after the reset.

**Before (v1):**

```python
from crawlee import service_locator

service_locator._configuration = None
service_locator._storage_client = None
service_locator._event_manager = None
service_locator.storage_instance_manager.clear_cache()
```

**Now (v2):**

```python
from crawlee import service_locator

service_locator.reset()
```

## `STATUS_MESSAGE` replaces `CRAWLER_STATUS`

The `Event.CRAWLER_STATUS` event is replaced by `Event.STATUS_MESSAGE`, whose value is `'statusMessage'`, the same as in Crawlee JS. Its payload model `EventCrawlerStatusData` is replaced by `EventStatusMessageData`, which keeps `crawler_id` and `message` and adds two fields:

- `is_status_message_terminal` is `True` for the final status message of a run, and `False` for the periodic ones.
- `level` is the log level the message was logged with.

When a `status_message_callback` returns `None`, the crawler neither logs nor emits that status message. In v1, it still emitted the event with the default message. The terminal message is emitted with or without a callback.

When a run finishes, the crawler logs and emits a terminal message at INFO, such as `Finished! Total 3 requests: 2 succeeded, 1 failed.` Integrations such as the Apify SDK can use it as the final status of the run.

A crawl that fails or is cancelled also ends with the terminal message, while a run that fails to start doesn't send it. `run()` waits for the listeners of the terminal message, up to the `close_timeout` of the event manager. With the default `close_timeout` of `None`, the wait has no limit.

**Before (v1):**

```python
from crawlee import service_locator
from crawlee.events import Event, EventCrawlerStatusData


def on_status(event_data: EventCrawlerStatusData) -> None:
    print(event_data.message)


service_locator.get_event_manager().on(event=Event.CRAWLER_STATUS, listener=on_status)
```

**Now (v2):**

```python
from crawlee import service_locator
from crawlee.events import Event, EventStatusMessageData


def on_status(event_data: EventStatusMessageData) -> None:
    print(event_data.message, event_data.is_status_message_terminal)


service_locator.get_event_manager().on(event=Event.STATUS_MESSAGE, listener=on_status)
```

## A zero timeout cancels right away

A zero `close_timeout` of an event manager, or a zero `timeout` passed to `EventManager.wait_for_all_listeners_to_complete()`, cancels the running listeners right away. A zero `wait_for_all_requests_to_be_added_timeout` in `add_requests()` with `wait_for_all_requests_to_be_added=True` does the same for the requests still being added. In v1, a zero timeout meant no limit. To wait without a limit, pass `None`.

## `tiered_proxy_urls` is removed from `ProxyConfiguration`

The `tiered_proxy_urls` option is removed, together with `ProxyInfo.proxy_tier`, `Request.last_proxy_tier` and the `proxy_tier` argument of `ProxyConfiguration.new_url` and `ProxyConfiguration.new_proxy_info`. Crawlee JS v4 removed proxy tiers too. An override of `new_proxy_info` in your subclass no longer gets `proxy_tier` and can't pass it to `super()`, so remove it from the override.

A session now gets its proxy once, when it's created, as described in [Sessions carry their proxy](#sessions-carry-their-proxy). A blocked request is retried with another session, which can have another proxy, but nothing moves it from a cheap proxy to a more reliable one.

## `Request.forefront` is removed

The `Request.forefront` property is removed. In v1, only proxy tiers set it, and a request on which you set it yourself was retried at the front of the queue. The crawler now reclaims a failed request for a retry at the back of the queue, and a request deferred by a `RequestThrottledError` at the front. To enqueue a request at the front, pass `forefront=True` to `crawler.add_requests()`, or to `add_requests` or `reclaim_request` of the request manager.

## Crawler properties move to `CrawlingRequest`

`Request` is the request that request loaders and storages keep. Its crawler properties move to a new subclass, `CrawlingRequest`: `crawl_depth`, `state`, `max_retries`, `session_id`, `enqueue_strategy` and `crawlee_data`. In request handlers, hooks and error handlers, `context.request` is a `CrawlingRequest`, so code that reads these properties there needs no change.

The change affects code that reads the properties from a `Request` it created itself or fetched from a request manager:

- To read the properties, use `CrawlingRequest.from_request(request)`. It returns a copy.
- To set them on a new request, create it with `CrawlingRequest.from_url()`.
- `Request.from_url()` takes the same arguments as before. It stores `max_retries`, `session_id` and `enqueue_strategy` under the `__crawlee` key of `user_data`, and the stored format doesn't change.

**Before (v1):**

```python
request = await request_queue.fetch_next_request()
print(request.crawl_depth)
```

**Now (v2):**

```python
from crawlee import CrawlingRequest

request = await request_queue.fetch_next_request()
print(CrawlingRequest.from_request(request).crawl_depth)
```

The crawler makes a `CrawlingRequest` copy of every request it fetches from its request manager. A custom request manager gets that copy back in `reclaim_request` and `mark_request_as_handled`, so it has to match requests by `unique_key`, not by identity. The crawler also copies the `Request` objects that you pass to `context.add_requests`. On the copies, it sets the crawl depth and the `strategy` you pass, if any, and your objects stay unchanged. A `CrawlingRequest` that you pass is not copied, so the crawler sets these properties on your object.

A crawling context that you build yourself, such as in a test of a router, needs a `CrawlingRequest` as its `request`. The router sets `request.state`, so with a plain `Request` it raises `ValueError`. A `Request` and a `CrawlingRequest` with the same data are equal. The crawler changes the crawler data of `context.request`, such as `state`, so to check whether `context.request` is a request that you added, compare their `unique_key` values.

`RequestOptions` no longer has the `id` key. `Request` has no `id` field, and `Request.from_url()` ignored the value.

## `on_skipped_request` receives the `Request`

The callback registered with `on_skipped_request` gets the skipped `Request` as its first argument, so it can read the request's `user_data` and `label`. In v1, it got only the URL string. Update the callback's signature and read the URL from `request.url`.

For links that `enqueue_links` skips because of `robots.txt`, the `Request` carries the `label` and `user_data` passed to `enqueue_links`. The `transform_request_function` isn't applied to these links.

The callback now also gets the requests left out by `max_requests_per_crawl` or by the `limit` argument of `enqueue_links` and `context.add_requests`. The reason is then `'limit'`. If your callback handles only the robots.txt skips, check that the reason is `'robots_txt'`. For details, see [Adding requests stops at `max_requests_per_crawl`](#adding-requests-stops-at-max_requests_per_crawl) and [`limit` counts the new requests](#limit-counts-the-new-requests).

**Before (v1):**

```python
from crawlee import SkippedReason
from crawlee.crawlers import ParselCrawler

crawler = ParselCrawler(respect_robots_txt_file=True)


@crawler.on_skipped_request
async def on_skipped(url: str, reason: SkippedReason) -> None:
    crawler.log.info('Skipped %s: %s', url, reason)
```

**Now (v2):**

```python
from crawlee import Request, SkippedReason
from crawlee.crawlers import ParselCrawler

crawler = ParselCrawler(respect_robots_txt_file=True)


@crawler.on_skipped_request
async def on_skipped(request: Request, reason: SkippedReason) -> None:
    crawler.log.info('Skipped %s: %s', request.url, reason)
```

## `error_handler` doesn't replace the request

In v1, a request with a different `unique_key` returned from the `error_handler` replaced the failed one. The crawler added the returned request to the request queue and marked the failed one as handled. In v2, the error handler returns `None`, the same as `errorHandler` in Crawlee JS, and the crawler ignores a returned value. The failed request is retried as usual.

When the error handler sets `context.request.no_retry`, the request now fails right away and goes to the failed request handler. In v1, the crawler still tried it once more.

In the error handler, `context.request.retry_count` is the number of retries before the failed attempt. In v1, for errors other than `SessionError`, the crawler increased it before it called the error handler.

## A timeout in the error handling retries the request

The crawler gives the handling of a failed request `internal_timeout` to finish, which `context.extend_timeout()` extends. The handling covers the `error_handler`, the `failed_request_handler`, and giving the request back to the request manager or marking it as failed. When the time runs out for a request that can still be retried, the crawler now logs a warning and retries the request. The attempt counts towards `max_request_retries`, and a `SessionError` retires the session. When the time runs out in the `failed_request_handler`, the request stays failed, and the crawler logs a warning and goes on. In v1, both timeouts ended the crawl, and the handling of a `SessionError` had no time limit. Any other timeout for a request with no retries left, or one whose error handler has set `no_retry`, still ends the crawl, such as a timeout in marking it as failed.

## The crawler makes fewer attempts at request manager and session pool calls

The crawler now makes one attempt at each call to its request manager and its session pool: fetching the next request, giving it back, and taking a session. Marking a request as handled gets a second attempt, since a mark can take effect and still fail, such as a database call that commits and then times out. A mark of a failed request gets no second attempt when the time for handling that request runs out first. Each call gets `internal_timeout` to finish, which now also covers giving back a request deferred by a `RequestThrottledError`. In v1, the crawler made up to 3 attempts at fetching a request, marking it as handled or taking a session when the call raised an error other than a timeout. The storage backends retry transient errors on their own, the same as in Crawlee JS. `SqlStorageBackend` and `RedisStorageBackend` make up to 3 attempts at a call that fails with a transient error, such as a lost connection, and up to 6 attempts at adding requests. A custom request manager, request queue backend or session pool that can fail for a moment, such as over the network, should retry such errors itself. Otherwise, a single error ends the crawl, and so does a failure of both attempts at a mark. Only an error in taking a session or in adding the requests from the request handler fails just that request. A custom request manager or request queue backend should also accept marking a request that's already handled without raising, since the second attempt can repeat a mark that took effect.

## Storage writes of a failed request are dropped

The crawler runs each request in a storage transaction. Items pushed to a `Dataset` and records set or deleted in a `KeyValueStore` are stored only once the request handler succeeds, and dropped when the request fails. The transaction covers every storage that the handler or a navigation hook writes to, also one it opens itself, such as with `Dataset.open()`. In v1, only `context.push_data` and the key-value store from `context.get_key_value_store()` waited for the handler, and a storage opened in the handler was written right away. Error handlers, failed request handlers, the `on_skipped_request` callback and event listeners write right away, and changes to the state from `use_state` stay when the request fails, as in v1. `enqueue_links` in an error handler or a failed request handler now adds its links. In v1, it added nothing.

In the handler, `get_value`, `get_record` and `record_exists` see the records that the handler has set or deleted. Listing the keys of a key-value store and reading the items of a dataset, such as with `iterate_keys`, `get_data` or `export_to`, return only the stored data, without the writes of the handler. `context.get_key_value_store()` now returns a `KeyValueStore`, so all of its methods are available.

For a storage that the handler opens itself, an error of the storage backend, such as a size limit, now comes when the writes are stored after the handler. A `try`/`except` around `push_data` or `set_value` no longer catches it, and the request is retried. Invalid data still raises at the call. The recorded items and records also stay in memory until the handler succeeds. To store a large amount of data, or to handle the error of the backend yourself, write inside `direct_storage_access()`. For details, see [Operations that can't be rolled back raise](#operations-that-cant-be-rolled-back-raise).

### Requests are added right away

`context.add_requests`, `enqueue_links` and `RequestQueue.add_requests` add the requests when you call them, and the requests stay in the queue when the request fails. In v1, the crawler added the requests from the context helpers after the handler succeeded. A retry adds the requests again, and the queue skips the ones it already has. Requests created with `always_enqueue=True` get a new unique key on each attempt, so each failed attempt leaves its own copies in the queue.

`context.add_requests` and `enqueue_links` now return once every batch is processed, and add the batches without a pause between them. Requests that the storage backend still doesn't take after the retries are logged as a warning and left out. A batch that fails raises its error, which fails the request and marks its session as bad, like any other error in the handler. In an error handler or a failed request handler, the error ends the crawl, as does any other error raised there. In v1, the requests past the first batch were added in the background.

### Operations that can't be rolled back raise

Inside a request handler, these operations raise a `RuntimeError`:

- `drop()` and `purge()` of a `Dataset`, `KeyValueStore` or `RequestQueue`.
- `fetch_next_request()`, `mark_request_as_handled()` and `reclaim_request()` of a `RequestQueue`.

To run them, or to write to a storage right away, wrap the code in the new `direct_storage_access()` context manager from `crawlee.storages`:

```python
from crawlee.storages import Dataset, direct_storage_access


@crawler.router.default_handler
async def handler(context: BasicCrawlingContext) -> None:
    with direct_storage_access():
        dataset = await Dataset.open(name='scratch')
        await dataset.drop()
```

To make an operation of your own raise the same way in a request handler, call the new `reject_in_storage_transaction()` from `crawlee.storages` at its start.

A crawler run from the request handler of another crawler isn't part of that request, so its writes stay when that request fails.

### `result_checker` and `result_comparator` get the storage writes

`AdaptivePlaywrightCrawler` records the storage writes of each sub crawler run, and commits only those of the run it keeps. The recorded writes include the requests added to a request queue, which are added only with the kept run. In v1, it recorded per run only the writes made through `context.push_data`, `context.add_requests` and the key-value store from `context.get_key_value_store()`.

The `result_checker` and `result_comparator` now get a `StorageTransactionView` in place of `RequestHandlerRunResult`, and an `AdaptiveResultContext` with the request as the last argument:

```python
from crawlee.crawlers import AdaptiveResultContext
from crawlee.storages import StorageTransactionView


def result_checker(
    result: StorageTransactionView, context: AdaptiveResultContext
) -> bool:
    return bool(result.dataset_items)


def result_comparator(
    result_1: StorageTransactionView,
    result_2: StorageTransactionView,
    context: AdaptiveResultContext,
) -> bool:
    return result_1.dataset_items == result_2.dataset_items
```

`dataset_items` holds the pushed items by dataset ID, `key_value_store_changes` the records by store ID and key, and `enqueued_requests` the added requests by queue ID.

### The result buffer types are removed

`RequestHandlerRunResult`, `KeyValueStoreInterface`, `GetKeyValueStoreFromRequestHandlerFunction` and the other types of the result buffer are removed from `crawlee._types`, and so is `BasicCrawlingContext.create_modified_copy()`. To type `context.get_key_value_store`, use `GetKeyValueStoreFunction` from `crawlee.crawlers`. To create a context with other fields, use `dataclasses.replace()`.

## An error in taking a session or storing the results retries the request

An error in taking a session for a request or in storing the results of its request handler now fails only that request. The crawler retries the request up to `max_request_retries` times and then passes it to the `failed_request_handler`, the same as Crawlee JS. In v1, such an error ended the crawl. A failure of both attempts at marking the request as handled after the handler succeeded still ends the crawl. The request manager then can't record finished requests, and a retry would run the handler and push its items again. Crawlee JS retries the request after a failed mark. The results are the storage writes of the request handler. For what they cover, see [Storage writes of a failed request are dropped](#storage-writes-of-a-failed-request-are-dropped). Storing them now gets `internal_timeout` to finish, and a timeout retries the request like any other error.

The `error_handler` and the `failed_request_handler` get a `BasicCrawlingContext`. When taking the session failed, its session is a retired one without a proxy, which isn't in the session pool, and `context.send_request` raises a `RuntimeError`. An error in storing the results doesn't mark the session as bad, since the session didn't cause it. Crawlee JS marks the session as bad for it. An error from a session pool that is no longer active, such as one exited during the run, still ends the crawl.

The crawler now writes the key-value store records first and pushes the dataset items last. In v1, it wrote the records last. A retry after a failed commit runs the request handler again. Its records overwrite the ones already written. The dataset items go last, so they're pushed again only when pushing them failed after some of them were stored.

An outage of the session pool, the key-value store or the dataset now fails every request that needs it while the outage lasts. A failed request is marked as handled, so a later `run()` doesn't retry it. `run()` returns as usual, so check `requests_failed` in the statistics it returns. With `abort_on_error=True`, the crawler stops at the first such error.

## An error in a middleware cleanup retries the request

An error in the cleanup of a context pipeline middleware, the code after its `yield`, now fails only that request. The crawler retries the request up to `max_request_retries` times and then passes it to the `failed_request_handler`. In v1, such an error ended the crawl, and in Crawlee JS it still does. The results of the request handler are stored only after the cleanups, so the failed attempt's results are dropped and the retry runs the handler again. The `error_handler` and the `failed_request_handler` get a `BasicCrawlingContext`. The error doesn't mark the session as bad, since the session didn't cause it. A middleware that yields again or interrupts the pipeline in its cleanup still ends the crawl, the same as one that never yields.

The pipeline also runs the remaining cleanups after one fails, while Crawlee JS stops at the first failed cleanup. A cleanup error doesn't replace a cancellation or an error that the request handler or a middleware has already raised. The crawler handles the earlier error or cancellation as usual and logs the cleanup error as a warning. The same goes for every cleanup error after the first one. A cancellation, a second `yield`, an interruption of the pipeline, or a `BaseException` that isn't an `Exception` in a later cleanup also propagates in place of the cleanup error, which is then logged as a warning. In v1, the remaining cleanups didn't run, and the cleanup error replaced the earlier error or cancellation.

Unlike other cleanup errors, a `CriticalError` from a cleanup takes the place of an earlier error, which is then logged as a warning, and ends the crawl. It doesn't take the place of a cancellation, another `BaseException` that isn't an `Exception`, an earlier `CriticalError` or the error of a middleware that never yields.

## `PersistentRateLimitError` is a `CriticalError`

`PersistentRateLimitError` now extends the new `CriticalError`, which the request handler, a navigation hook, the error handler or the failed request handler can raise to end the crawl. `run()` logs the final statistics before it raises either of them.

## A request with no matching handler fails without a retry

When no handler matches the label of a request and the router has no default handler, the router raises the new `MissingRouteError` instead of a `RuntimeError`. It's a `NonRetryableError`, so the request fails right away without calling the `error_handler`, and the crawl goes on. It counts as a good use of the session, the same as a handled request, since the router looks up the route after the navigation. In `AdaptivePlaywrightCrawler`, a `MissingRouteError` from the static run fails the request without the browser run and without calling `should_propagate_error`. In v1, the crawler retried the request up to `max_request_retries` times and marked the session of every attempt as bad. Crawlee JS ends the crawl instead.

## `BasicCrawlingContext` requires `extend_timeout`

`BasicCrawlingContext` has a new required field, `extend_timeout`. If you build a crawling context yourself, such as in a test, pass it as well.

## `context.html_to_text()` breaks lines at more elements and skips more content

The `context.html_to_text()` helper of `BeautifulSoupCrawler` and `ParselCrawler` now follows the rules of `htmlToText` in Crawlee JS, so it can return different text for the same page:

- When the document has a `<body>`, only the `<body>` is converted. Text after `</body>` is left out, except with `BeautifulSoupCrawler(parser='html5lib')`, because `html5lib` moves that text into the `<body>`.
- `<th>` cells end with a tab, like `<td>` cells.
- More block elements start a new line: `article`, `aside`, `caption`, `details`, `dialog`, `dd`, `dt`, `figcaption`, `figure`, `footer`, `header`, `hgroup`, `hr`, `legend`, `main`, `menu`, `nav`, `section` and `summary`.
- Whitespace is kept in elements nested in `<pre>`, such as `<pre><code>`, and the newline right after `<pre>` is dropped.
- The content of `template`, `iframe`, `noembed` and `noframes` is skipped.

## Storage backends

### Storage data uses camelCase keys

The storage backends now write their JSON data with camelCase keys, the same as Crawlee JS. The change covers the metadata, request and record metadata files of `FileSystemStorageBackend`, the request and record metadata JSON stored by `RedisStorageBackend`, and the request JSON stored by `SqlStorageBackend`. For example, `item_count` in a dataset's `__metadata__.json` becomes `itemCount`. The storage metadata documents and request locks of `RedisStorageBackend` keep their snake_case keys. So does the `CRAWLEE_REQUEST_QUEUE_STATE_<id>` record that `FileSystemStorageBackend` keeps for each request queue in the default key-value store.

Data written by v1 still loads, so an existing storage directory or Redis instance keeps working. Any tooling that reads these files directly needs to handle both snake_case and camelCase keys, since v2 rewrites data written by v1 only when it changes it.

### Each SQL and Redis backend opens its own storages

In v1, all `SqlStorageClient` instances in a process shared the storages opened through any of them, even when they connected to different databases, and all `RedisStorageClient` instances did the same. Now each `SqlStorageBackend` and `RedisStorageBackend` instance opens its own storages. With `purge_on_start` enabled, a new instance purges the unnamed storages, such as the default dataset, when it opens them. When it connects to the same database as an earlier instance, the data the earlier one wrote to these storages is lost. To read what a crawler stored in them, open them through the crawler's backend.

Use both backends as async context managers, or call their `close()` when you're done. Storages opened through a closed backend stop working. On exit or `close()`:

- `RedisStorageBackend` closes the Redis client it created from the connection string. In v1, nothing closed that client. A client you pass in stays open, so close it yourself.
- `SqlStorageBackend` disposes the engine it created from the connection string or for the default SQLite database. In v1, it also disposed an engine you passed in. Now it leaves that engine open, so dispose it yourself. In v1, storages opened through a closed SQL storage client silently opened a new connection pool that nobody closed.

For example, with Redis:

**Before (v1):**

```python
from crawlee.crawlers import ParselCrawler
from crawlee.storage_clients import RedisStorageClient
from crawlee.storages import Dataset


async def main() -> None:
    storage_client = RedisStorageClient(connection_string='redis://localhost:6379')
    crawler = ParselCrawler(storage_client=storage_client)
    await crawler.run(['https://crawlee.dev/'])

    dataset = await Dataset.open(
        storage_client=RedisStorageClient(connection_string='redis://localhost:6379'),
    )
```

**Now (v2):**

```python
from crawlee.crawlers import ParselCrawler
from crawlee.storage_backends import RedisStorageBackend
from crawlee.storages import Dataset


async def main() -> None:
    async with RedisStorageBackend(
        connection_string='redis://localhost:6379',
    ) as storage_backend:
        crawler = ParselCrawler(storage_backend=storage_backend)
        await crawler.run(['https://crawlee.dev/'])

        dataset = await Dataset.open(storage_backend=storage_backend)
```

And with SQL and an engine you pass in:

**Before (v1):**

```python
from sqlalchemy.ext.asyncio import create_async_engine

from crawlee.crawlers import ParselCrawler
from crawlee.storage_clients import SqlStorageClient
from crawlee.storages import Dataset


async def main() -> None:
    engine = create_async_engine('postgresql+asyncpg://localhost/crawlee')

    async with SqlStorageClient(engine=engine) as storage_client:
        crawler = ParselCrawler(storage_client=storage_client)
        await crawler.run(['https://crawlee.dev/'])

        dataset = await Dataset.open(storage_client=SqlStorageClient(engine=engine))
```

**Now (v2):**

```python
from sqlalchemy.ext.asyncio import create_async_engine

from crawlee.crawlers import ParselCrawler
from crawlee.storage_backends import SqlStorageBackend
from crawlee.storages import Dataset


async def main() -> None:
    engine = create_async_engine('postgresql+asyncpg://localhost/crawlee')

    try:
        async with SqlStorageBackend(engine=engine) as storage_backend:
            crawler = ParselCrawler(storage_backend=storage_backend)
            await crawler.run(['https://crawlee.dev/'])

            dataset = await Dataset.open(storage_backend=storage_backend)
    finally:
        await engine.dispose()
```

### Each memory backend opens its own storages

In v1, all `MemoryStorageClient` instances in a process shared the storages opened through any of them. Now each `MemoryStorageBackend` instance opens its own storages, so two crawlers that each get a new `MemoryStorageBackend()` no longer write to the same default dataset, key-value store and request queue. To read what a crawler stored, open the storage through the crawler's backend or use `crawler.get_data()`.

The storages stay in memory until you drop them or call the backend's `close()`. If your code creates a backend per crawl in a long-running process, close each one once you've read the results. A closed backend can't open storages.

### SQL and Redis lock fetched requests for 3 minutes

`SqlStorageBackend` and `RedisStorageBackend` now lock a fetched request for 3 minutes by default, the same as Crawlee JS. In v1, the lock lasted 5 minutes. When a lock expires before the request is handled or reclaimed, another client sharing the queue can fetch the request and process it again. A reclaim by the first client then returns `None` and leaves the request to the client that holds it. In v1, both backends reclaimed the request anyway, so two clients could end up processing it at the same time. The SQL backend also reclaimed a request that was already handled.

A crawler keeps the lock at least as long as its longest request handler timeout, counting the timeouts of its router handlers, plus 1 minute for the error handling. HTTP and Playwright crawlers add their navigation timeout, and `AdaptivePlaywrightCrawler` counts the request handler timeout twice, since it can run both sub crawlers on one request. The crawler caps this lock time at a day and logs a warning when its timeouts add up to more. Both backends lock up to 10 requests at once when they fetch them from the database, for at least 1 minute longer than this lock time. A request that the crawler gets more than 1 minute after the fetch is locked again, so it always has at least this lock time left when the crawler starts processing it. In v1, both backends handed out a request from the batch however little of its lock was left, so another client could fetch the request and process it at the same time. If processing a request can take longer, call `RequestQueue.set_expected_request_processing_time()` with the longest time you expect. Every request locked after that call stays locked at least that long, until the queue is purged. To give a single request that's still being processed more time, await `context.extend_timeout()` from the request handler. Outside a crawler, call `RequestQueue.extend_request_processing_time()`. A custom request queue backend that locks fetched requests gets the crawler's lock time and these extensions through the new `set_expected_request_processing_time` and `extend_request_processing_time` methods, which do nothing by default.

### `MemoryStorageBackend` stores copies of requests

The request queue of `MemoryStorageBackend` stores a copy of each request it gets, and `fetch_next_request` and `get_request` return a new copy, the same way as its datasets and key-value stores. Changing a request after you add it, fetch it or give it back doesn't change the stored request. In v1, `MemoryStorageClient` kept the request objects themselves. The copies are made through JSON, the same way as `SqlStorageBackend` and `RedisStorageBackend` store requests, so a request that JSON can't hold behaves the same as on those backends. Adding a request with a `user_data` value that JSON doesn't support, or with a binary `payload` that isn't valid UTF-8, raises an error, and the queue doesn't change.

### `RequestQueueBackend.is_finished` is abstract

`RequestQueueBackend.is_finished` is now an abstract method. In v1, it fell back to `is_empty`, which ignores requests still being processed and could report the queue as finished too early. A subclass that doesn't implement it raises `TypeError` on instantiation. If you have a custom request queue backend, implement `is_finished` so that it returns `True` only when the queue is empty and no requests are in progress. The built-in backends already implement it.

### `RequestQueueMetadata.had_multiple_clients` is removed

`RequestQueueMetadata` no longer has the `had_multiple_clients` field, the same as in Crawlee JS. In v1, only `SqlStorageClient` set it to `True`, and the other built-in storage clients always reported `False`. A custom request queue backend can stop setting it. `SqlStorageBackend` no longer creates the `had_multiple_clients` column of the `request_queues` table and the `client_id` column of the `request_queue_metadata_buffer` table, so request queues don't work in a database created by v1. Datasets and key-value stores in such a database keep working.

### SQL table changes

`SqlStorageBackend` creates its tables with these changes:

- The `datasets`, `key_value_stores` and `request_queues` tables no longer have the `buffer_locked_until` column, which v2 doesn't use.
- On MySQL and MariaDB, the `data` column of the `request_queue_records` table is `LONGTEXT` instead of `TEXT`, so a request larger than 64 KB is stored in full. In v1, such a request was cut short and couldn't be read back, or came back unprocessed when added at the front.
- On MySQL and MariaDB, the `value` column of the `key_value_store_records` table is `LONGBLOB` instead of `BLOB`, so a value larger than 64 KB can be stored. In v1, setting such a value failed.
- The `content_type` column of the `key_value_store_records` table holds 255 characters instead of 50. In v1, a longer content type, such as the 65-character type of an `.xlsx` file, failed on PostgreSQL, MySQL and MariaDB.
- The `key` column of the `key_value_store_records` table and the `name` and `internal_name` columns of the storage tables compare text by code point. In v1, MySQL and MariaDB ignored the case, so keys or storage names that differed only in case pointed to the same record or storage, and `list_keys` ordered the keys and compared them with `exclusive_start_key` without the case. On PostgreSQL, `list_keys` followed the collation of the database.
- On MySQL and MariaDB, the timestamp columns keep microseconds. In v1, they kept whole seconds.
- On PostgreSQL, MySQL and MariaDB, the `item_id` column of the `dataset_records` table and the `id` column of the metadata buffer tables are 64-bit. In v1, they were 32-bit, so they ran out after about 2.1 billion dataset items or metadata updates.

On MySQL, creating the tables requires MySQL 8.0.17 or newer.

A database created by v1 keeps its old columns, since `SqlStorageBackend` creates only the tables that are missing. When the database was created by another version of Crawlee, `SqlStorageBackend` issues a `UserWarning` that the versions don't match. To get the new columns, use a new database.

### `SqlStorageBackend` retries only transient errors

`SqlStorageBackend` now makes up to 3 attempts at a database call only when it fails with a transient error, such as a lost or refused connection, a deadlock or a full connection pool. Transient errors are SQLAlchemy's `OperationalError`, `InterfaceError` and `TimeoutError`, and `OSError`, which asyncpg raises for a refused connection. Any other error, such as an `IntegrityError` or a `ProgrammingError`, is raised after the first attempt. In v1, the backend retried every `SQLAlchemyError` but not an `OSError`.

When adding requests fails with a transient error, the backend tries them again up to 5 times and then returns them as unprocessed. For details, see [`RequestQueue.add_requests` no longer retries unprocessed requests](#requestqueueadd_requests-no-longer-retries-unprocessed-requests). Any other error is now raised. In v1, only a `ProgrammingError` was raised, and the other database errors returned the requests as unprocessed.

### The `sql_postgres` extra requires SQLAlchemy 2.1.10

The `sql_postgres` extra requires SQLAlchemy 2.1.10 or newer. Older versions raise some transient PostgreSQL errors, such as too many connections, as a plain `DBAPIError` or an asyncpg exception, so `SqlStorageBackend` can't tell them from a permanent error. In v1, the extra accepted 2.0.0 and newer. If you pin SQLAlchemy to an older version, raise the pin.

### `RedisStorageBackend` retries only transient errors

`RedisStorageBackend` now makes up to 3 attempts at a Redis call only when it fails with a transient error, such as a lost or refused connection, a full connection pool, a server that's still loading its data or a write to a server that a failover turned into a replica. Transient errors are redis-py's `ConnectionError`, `TimeoutError` and `ReadOnlyError`. Any other error, such as an error reply for a key of the wrong type, is raised after the first attempt. In v1, the backend retried every `RedisError`.

### `RedisStorageBackend` keeps the request queue in a sorted set

`RedisStorageBackend` keeps the queued requests of each request queue in a sorted set, `request_queues:{name}:queue`. In v1, it kept them in a list. When v2 opens a request queue written by v1, it converts the list and keeps the order. Don't use the same request queue from v1 and v2 at the same time, since v1 can't read the sorted set.

Adding a request that's already queued with `forefront=True` now moves it to the front of the queue, the same as with the other built-in storage backends. In v1, the Redis backend left it in place.

When the connection to Redis keeps failing while the backend adds requests, the backend tries the requests it didn't add again up to 5 times. If they're still not added, `RequestQueue.add_requests` logs a warning. For a request handler, the requests it added are then dropped, and its request is still marked as handled. In v1, the error was raised, even when part of the batch was already added.

### `FileSystemStorageBackend` retries only transient write errors

`FileSystemStorageBackend` now makes up to 3 attempts at writing a file only when the write fails with a transient error: too many open files, a timeout, or, on Windows, a file that another process, such as a virus scanner, holds open. It waits half a second before the second attempt and a second before the third. Any other error, such as a full disk, a missing directory or a denied permission outside Windows, is raised after the first attempt. In v1, it tried a write that failed with a `FileNotFoundError` or a `PermissionError` 3 more times without a pause, and raised any other error at once.

### Metadata timestamps are approximate

`FileSystemStorageBackend`, `SqlStorageBackend` and `RedisStorageBackend` now write `accessed_at` and `modified_at` to the storage metadata less often, so the stored timestamps can trail the last access or modification by a few seconds. In v1, they were written at once, and `MemoryStorageBackend` still writes them that way. A purge writes them at once on every backend.

## Datasets

`Dataset` now checks each pushed item and passes a JSON copy of it to the storage backend, and reads the items from the backend a page at a time. In v1, each storage backend did both on its own. The rules are the same for every storage backend.

### Pushed items are checked and copied

Changing an object after you push it doesn't change the stored data, and pushing the same object twice stores two independent items. `MemoryStorageBackend` returns fresh copies too, so changing a returned item doesn't change the dataset. In v1, `MemoryStorageClient` kept the objects themselves.

The items are copied as JSON:

- A value that JSON doesn't support, such as a `datetime`, a `set` or `bytes`, raises `TypeError`. In v1, the file-system backend stored such a value as its `str()` form, `MemoryStorageClient` kept it as it was, the SQL backend raised `StatementError` after three attempts, and the Redis backend raised `TypeError`.
- A mapping that isn't a dict, such as a `MappingProxyType`, is stored as a dict, and a sequence that isn't a list, such as a `deque`, as a list, also when they're nested in an item. Number, boolean and `None` dict keys become strings, such as `'1'`, `'true'` and `'null'`.
- `NaN` and infinite numbers are stored as `None`, the same as in Crawlee JS. In v1, the memory, file-system and SQLite backends kept `NaN`, and the Redis, PostgreSQL, MySQL and MariaDB backends raised an error.
- A circular reference raises `ValueError`, and a dict key that JSON can't represent, such as a tuple, raises `TypeError`.
- A string with an unpaired surrogate, such as an emoji cut in half, raises `UnicodeEncodeError`, since it can't be stored as UTF-8.
- Data that isn't a dict or another mapping raises `TypeError`, including a string or bytes value. In v1, the storage backends stored such an item as it was, and split a string or bytes value into one item per character or byte. The file-system, SQL and Redis backends now skip such a stored item with a warning when they read it. In v1, `get_data` raised `ValidationError` for it with the memory, file-system and SQL backends, the Redis backend left it out, and `iterate_items` yielded it.
- Pushing an empty list does nothing. In v1, it updated `modified_at` in the dataset metadata.

Convert such a value before you push the item, for example a `datetime` with `isoformat()`, or a Pydantic model with `model_dump(mode='json')` instead of `model_dump()`:

**Before (v1):**

```python
from datetime import UTC, datetime
from typing import Any

from crawlee.storages import Dataset


async def main() -> None:
    dataset = await Dataset.open()

    # highlight-next-line
    item: dict[str, Any] = {'scraped_at': datetime.now(UTC)}
    await dataset.push_data(item)
```

**Now (v2):**

```python
from datetime import UTC, datetime
from typing import Any

from crawlee.storages import Dataset


async def main() -> None:
    dataset = await Dataset.open()

    # highlight-next-line
    item: dict[str, Any] = {'scraped_at': datetime.now(UTC).isoformat()}
    await dataset.push_data(item)
```

### Iteration reads the items a page at a time

`Dataset.iterate_items`, `Dataset.list_items`, `Dataset.export_to`, `BasicCrawler.export_data` and `async for` over a dataset read the items from the storage backend a page at a time. In v1, an iteration yielded only the items the dataset held when it started. An item pushed while the iteration is in progress may now be yielded. With `desc=True`, such an item shifts the following pages, so an item already yielded may be yielded again. With `SqlStorageBackend` on PostgreSQL, MySQL or MariaDB, the items of pushes running at the same time may become visible out of order, so an item may also be yielded twice and another one skipped. A page holds 1000 items by default, and the new `chunk_size` argument of `iterate_items` and `list_items` changes that. With a `chunk_size` larger than the dataset, the items are read in a single page, so the iteration yields only the items the dataset held when it started, as in v1. To keep your own pushes out of an iteration, read the items first, for example with `items = await dataset.list_items()`, and push after that.

`Dataset.get_data`, `Dataset.iterate_items` and `Dataset.list_items` raise `ValueError` for a negative `offset` or `limit`. In v1, each storage backend handled them differently.

`Dataset.get_data` on a dropped dataset returns an empty page with every storage backend, and the iteration yields nothing. In v1, `get_data` raised `ValueError` with the SQL and Redis backends, and so did the iteration with the Redis backend.

### List options

`Dataset` applies `skip_empty` to the items it reads, so `offset`, `limit` and the `count` of the page count the empty items too, the same as on the Apify platform, and fewer than `limit` items may be returned. In v1, `count` was the number of items returned. `clean` leaves out the empty items the same way, since it includes `skip_empty`. In v1, the built-in storage backends ignored `clean`.

`Dataset` passes the other list options, such as `fields` and `unwind`, to the storage backend on every page, as in v1. The built-in storage backends don't support them and log a warning, and the Apify platform applies them.

### Items pushed in a request handler

`context.push_data` checks and copies the items when you call it, the same way as `Dataset.push_data`. Changes made to an item afterwards aren't stored when the crawler commits the results of the handler. In v1, the crawler kept the items themselves until the commit, so those changes were stored. An item that can't be serialized now raises from `push_data` in the handler, so only that request fails. In v1, an item that the storage backend couldn't store raised during the commit and ended the crawler run.

### Custom dataset backends

A custom `DatasetBackend` no longer filters the items or iterates over them:

- `push_data(items)` always receives a sequence of items, never an empty one. Each item is a new dict that holds only JSON data.
- `get_data(*, offset, limit, desc, ...)` returns a single `DatasetItemsListPage`:
  - The page holds `limit` items from position `offset`, counted from the last item pushed when `desc` is set. A `limit` of `None` means all the remaining items, and the page then reports their number as `limit`.
  - It holds fewer items only at the end of the dataset, or when the backend skips an item it can't read. `Dataset` keeps reading after a short page until `offset + limit` reaches `total`, the number of items in the dataset. `count` is the number of stored items the page covers, including the skipped ones.
  - It also receives the other list options of `Dataset.get_data`, such as `fields` and `unwind`, to apply them if it can. `Dataset` leaves out the empty items itself when `skip_empty` is set.
  - For a dataset that no longer exists, the page is empty.
- `iterate_items` is removed. `Dataset` iterates over the items by calling `get_data`.
- The `_is_sequence_of_items` helper is removed.

### `FileSystemStorageBackend` reads item files by number

`FileSystemStorageBackend` reads the item files of a page by their numbers, up to the item count in the dataset metadata. In v1, it listed the item files in the directory, so an item file added by hand was read and a deleted one wasn't counted. Now an item file beyond the item count isn't read, and a missing one is skipped with a warning and counted in `total`. A dataset directory without a metadata file, such as one written by Crawlee JS, gets its item count from the highest item file number when it's opened.

## Key-value stores

`KeyValueStore` now serializes a value before passing it to the storage backend, and parses the stored bytes after reading them. In v1, each storage backend did both on its own. The rules are the same for every storage backend. Where this section describes the v1 behavior, it's that of the file-system, SQL and Redis backends. `MemoryStorageClient` kept each value as it was set and reported its `sys.getsizeof()` as the record size. Now the size of a memory record is the byte length of the stored value, as with the other backends.

### Keys are checked

`set_value` raises `ValueError` for a key that's empty, longer than 256 characters, or contains a character other than `a-zA-Z0-9!-_.'()`. In v1, any key was accepted, and whether a record could be stored under it depended on the storage backend. Reading and deleting, including `set_value` with `None`, accept any key except an empty one, so the records that v1 stored under other keys stay reachable. To build a key from a URL or a file name, use `sanitize_key` from `crawlee.storages`, which replaces every other character with `_`.

`get_auto_saved_value` and the standalone `use_state` check the key the same way. In a request handler, `set_value` on the store from `context.get_key_value_store()` raises the error right away, and the request fails.

The keys of persisted state are checked when the component is created. A `persist_state_key`, a `RequestList` `persist_requests_key` or a `PydanticAiSelectorExtractor` `kvs_cache_key` that isn't a valid key, or a `RequestList` `name` that makes one, raises `ValueError` from the constructor.

`SqlStorageBackend` creates the `key` column of the `key_value_store_records` table for 256 characters. In a database that v1 created, the column holds only 255, so PostgreSQL, MySQL and MariaDB can't store a 256-character key there.

### `set_value` with `None` deletes the record

`set_value(key, None)` deletes the record, the same as `delete_value(key)`, so a later `get_value` returns its `default_value`. In v1, it stored a record with the `application/x-none` content type, so `record_exists` returned `True` for it, and `get_value` returned `None`. A record stored that way by v1 still reads as `None`, and `record_exists` still returns `True` for it.

### Values without a content type

Without `content_type`, `bytes`, `bytearray` and `memoryview` values are stored as `application/octet-stream`, `str` values as `text/plain`, and any other value as JSON. In v1, only `dict` and `list` values were stored as JSON. Numbers and booleans were stored as text and read back as `str`, and other objects were stored as the bytes of their `str()` form. A number or boolean that v1 stored still reads back as `str`.

**Before (v1):**

```python
from crawlee.storages import KeyValueStore


async def main() -> None:
    kvs = await KeyValueStore.open()
    await kvs.set_value('count', 5)

    # highlight-next-line
    count = await kvs.get_value('count')  # '5'
```

**Now (v2):**

```python
from crawlee.storages import KeyValueStore


async def main() -> None:
    kvs = await KeyValueStore.open()
    await kvs.set_value('count', 5)

    # highlight-next-line
    count = await kvs.get_value('count')  # 5
```

### Values with a content type

A JSON content type means `application/json`, with or without parameters such as `charset`. Types such as `application/jsonl` or `application/ld+json` count as other content types. In v1, any content type that contained `application/json`, such as `application/jsonl`, counted as JSON. A value that v1 stored as JSON under such a content type now reads back as `bytes`.

A `str` or bytes value is stored as it is under the given `content_type`. In v1, a value with a JSON content type was always serialized, so a string that already held JSON was encoded twice and read back as a string. In v2, it's read back parsed. A string that isn't valid JSON is stored too, and reading it raises `ValueError`. Store such a string without the JSON content type. `Dataset.export_to` with the JSON content type now writes the items as a JSON array, where v1 wrote that array wrapped in a JSON string.

A value that isn't bytes, including one stored as JSON, is encoded with the charset of its content type. A charset that Python doesn't know raises `LookupError`, and a character that the charset can't encode raises `UnicodeEncodeError`. In v1, such values were always encoded as UTF-8. A text or JSON record that v1 stored under a content type with another charset is now decoded with that charset, so its text can come back wrong. To read its text, decode the bytes from the new `KeyValueStore.get_record` as UTF-8.

Any other value can only be stored as JSON. Passing it with a content type that isn't JSON raises `TypeError`. In v1, such a value was stored as the bytes of its `str()` form.

### Objects that JSON doesn't support

An object that JSON doesn't support is converted with `pydantic_core.to_jsonable_python` before the value is stored as JSON. A `datetime` becomes an ISO 8601 string, a Pydantic model a `dict` keyed by its field aliases, a `set` a list, and `bytes` inside the value a UTF-8 string. An object of a type that Pydantic can't serialize, or such `bytes` that aren't valid UTF-8, raises `TypeError`. In v1, such objects were stored as their `str()` form, so a `datetime` was stored as `'2026-01-01 00:00:00+00:00'` instead of `'2026-01-01T00:00:00Z'`.

### Reading values

`get_value` parses a record by its content type. `application/json` is parsed, `text/*` and `application/*xml` are decoded to `str` with the charset of the content type, or with UTF-8 when it has none, and a record with any other content type is returned as `bytes`. A JSON or text record with a charset that Python doesn't know is returned as `bytes` too. In v1, `application/*xml` content types were returned as `bytes`, and the charset was ignored.

A record with a JSON content type that isn't valid JSON raises `ValueError` from `get_value`, `iterate_values` and `iterate_entries`. In a text or JSON record, the bytes that its charset can't decode are replaced with the Unicode replacement character. In v1, the storage backend logged a warning in both cases, and the record was reported as missing. To read the stored bytes of such a record, use `KeyValueStore.get_record`.

### Iteration lists the keys a page at a time

`iterate_keys`, `iterate_values`, `iterate_entries` and `async for` over a store list the keys a page at a time, so a key set during the iteration can show up in it. In v1, `iterate_keys` listed all the keys when the iteration started, and so did `iterate_values` and `iterate_entries` with every storage client except the SQL one. A page holds 1000 keys by default, and the new `chunk_size` argument of `iterate_keys`, `iterate_values` and `iterate_entries` changes that. With a `chunk_size` larger than the store, the keys are listed at once, as in v1. To keep your own writes out of an iteration, collect the keys first, for example with `keys = [key async for key in kvs]`, and write after that.

### Values set in a request handler

The key-value store from `context.get_key_value_store()` serializes a value when you call `set_value`. Changes made to the object afterwards aren't stored when the crawler commits the results of the handler, and `get_value` in the same handler returns a new copy of the value. In v1, the store kept the object itself until the commit, so those changes were stored, and `get_value` returned the same object. A value that can't be stored now raises from `set_value` and fails the request like any other error in the handler. In v1, it raised during the commit and ended the crawler run.

### `KeyValueStore.purge` drops autosaved values

`KeyValueStore.purge()` now also drops the values that `get_auto_saved_value()` and `use_state()` keep in memory for the store, the same as `drop()`. Their later changes aren't saved, and the next `get_auto_saved_value()` or `use_state()` call starts from the default value. In v1, a later save could write them back into the purged store.

### Custom key-value store backends

A custom `KeyValueStoreBackend` no longer serializes or parses the values:

- `set_value(*, key, value, content_type)` receives the value as `bytes`, and `content_type` is always set.
- `get_value(*, key)` returns a `KeyValueStoreRecord` whose `value` is the stored `bytes`. `KeyValueStoreRecord` is no longer generic.
- `list_keys(*, prefix, exclusive_start_key, limit)` replaces `iterate_keys` and `iterate_entries`. It returns a single `KeyValueStoreKeysListPage`, whose `items` are ordered by key. Its `next_exclusive_start_key` is where the next page starts, or `None` on the last page. A page before the last one may hold fewer than `limit` keys, or none. The page also carries `count`, the number of keys on it, and the `limit` and `exclusive_start_key` it was requested with. A backend that doesn't implement `list_keys` raises `TypeError` on instantiation.
- `get_values(*, keys)` is optional. Override it if the backend can read several records in a single call. It returns a mapping from each key that has a record to that record. The default implementation calls `get_value` for each key. The built-in file-system, SQL and Redis backends override it, so a subclass of one of them that changes `get_value` must change `get_values` the same way.

### `RedisStorageBackend` indexes the record keys

`RedisStorageBackend` keeps the keys of each key-value store in a sorted set, `key_value_stores:{name}:keys`, so it lists them a page at a time. When v2 opens a store written by v1, it builds the set from the existing records. Don't write to the same store from v1 and v2 at the same time, since v2 doesn't list the keys that v1 adds after the set exists.

## Crawler runs

### Only the first crawler uses the default request queue

Only the first crawler created in a process opens the default request queue, the same as Crawlee JS. Every later crawler without a `request_manager` opens its own queue under the alias `__default_{id}__`. A crawler without an `id` uses its generated ID there, such as `__default_1__`. In v1, all these crawlers shared the default queue, so a URL one crawler handled was skipped by the others.

To reach a crawler's queue, call `crawler.get_request_manager()` instead of `RequestQueue.open()`. If your crawlers relied on the shared queue, open it yourself and pass it to each of them.

**Before (v1):**

```python
from crawlee.crawlers import BasicCrawler

crawler_1 = BasicCrawler()
crawler_2 = BasicCrawler()
```

**Now (v2):**

```python
from crawlee.crawlers import BasicCrawler
from crawlee.storages import RequestQueue


async def main() -> None:
    queue = await RequestQueue.open()

    crawler_1 = BasicCrawler(request_manager=queue)
    crawler_2 = BasicCrawler(request_manager=queue)
```

### Repeated `run()` calls continue the crawl

In v1, calling `crawler.run()` again on the same instance purged the request queue, unless the queue was named or the previous run had failed. In v2, the request queue isn't purged between runs, the same as Crawlee JS. A repeated `run()` continues with the same request manager and skips the requests an earlier run handled, failed ones included.

The statistics and the session pool carry over too. A repeated `run()` adds to the statistics of the earlier runs, error trackers included, and keeps the sessions. In v1, it reset both. The `max_requests_per_crawl` limit counts the requests in the statistics, so it includes the earlier runs. A repeated `run()` that starts with the limit already reached adds none of the requests passed to it and stops right away. In v1, a `stop()` call, including the one made when the limit was reached, also stopped every later `run()` on the instance. Now it stops only the run in progress, or the next run when none is in progress. To count from zero, call `crawler.statistics.reset()` before the next `run()`. It doesn't bring back the links that the earlier run left out at the limit. To keep them, see [Requests over the limit aren't added later](#requests-over-the-limit-arent-added-later). To start with fresh sessions, pass your own `SessionPool` and call its `reset()` between runs.

The `purge_request_queue` argument of `run()` is removed. If you passed `purge_request_queue=False`, drop the argument. To crawl the same requests again, purge the request manager yourself. To also count from zero, as v1 did, call `reset()` and `reset_store()` on the statistics.

**Before (v1):**

```python
from crawlee.crawlers import ParselCrawler


async def main() -> None:
    crawler = ParselCrawler()

    await crawler.run(['https://crawlee.dev/'])
    await crawler.run(['https://crawlee.dev/'])
```

**Now (v2):**

```python
from crawlee.crawlers import ParselCrawler


async def main() -> None:
    crawler = ParselCrawler()

    await crawler.run(['https://crawlee.dev/'])

    # highlight-start
    request_manager = await crawler.get_request_manager()
    await request_manager.purge()
    crawler.statistics.reset()
    await crawler.statistics.reset_store()
    # highlight-end

    await crawler.run(['https://crawlee.dev/'])
```

`RequestManagerTandem.purge()` now purges the manager it wraps, where v1 did nothing. The loader isn't purged, so requests it has already passed to the manager don't come back.

Instead of purging, you can create a new crawler for each crawl. Every crawler after the first opens a request queue of its own, as described in [Only the first crawler uses the default request queue](#only-the-first-crawler-uses-the-default-request-queue). Leave `id` unset or give each crawler a different one. A crawler created with the `id` of a destroyed one continues that crawl instead of starting a new one: without a `request_manager`, it reopens the `__default_{id}__` request queue, and its default statistics continue the persisted ones.

**Now (v2):**

```python
from crawlee.crawlers import ParselCrawler


async def main() -> None:
    batches = [['https://crawlee.dev/'], ['https://crawlee.dev/python/']]

    for urls in batches:
        crawler = ParselCrawler()
        await crawler.run(urls)
```

`Configuration.purge_on_start` isn't affected. Unnamed storages are still purged once per process, when they're first opened, or once per instance with SQL and Redis, as described in [Each SQL and Redis backend opens its own storages](#each-sql-and-redis-backend-opens-its-own-storages).

### A timeout or cancellation around `run()` raises

In v1, `crawler.run()` caught the cancellation of the task that awaited it and returned the final statistics. A timeout around `run()`, such as `asyncio.wait_for()` or `asyncio.timeout()`, that expired during the crawl didn't raise `TimeoutError`, and a task running `run()` returned the statistics even after `task.cancel()`. In v2, `run()` lets the requests in progress finish and then raises `CancelledError`, which a timeout turns into `TimeoutError`. A further cancellation cancels the requests in progress. A cancelled request goes back to the request manager, and the next `run()` processes it again. A cancelled run doesn't log the final statistics or the error analysis, the same as a run that fails with an error other than a `CriticalError`. Ctrl+C still ends the crawl gracefully and returns the statistics, but it gives the requests in progress at most 20 seconds to finish and then cancels them. A second Ctrl+C cancels them right away, where v1 cancelled one request with each further press. The crawler doesn't handle a third Ctrl+C, where v1 handled every press.

To limit how long a crawl runs and still get the statistics, stop the crawler when the time is up. The requests in progress still finish, so the crawl can end after the limit.

**Before (v1):**

```python
import asyncio

from crawlee.crawlers import ParselCrawler


async def main() -> None:
    crawler = ParselCrawler()
    stats = await asyncio.wait_for(crawler.run(['https://crawlee.dev/']), timeout=600)
```

**Now (v2):**

```python
import asyncio

from crawlee.crawlers import ParselCrawler


async def main() -> None:
    crawler = ParselCrawler()
    stop_handle = asyncio.get_running_loop().call_later(600, crawler.stop)

    try:
        stats = await crawler.run(['https://crawlee.dev/'])
    finally:
        # A stop called after the run ends would stop the next run.
        stop_handle.cancel()
```

### Crawler `id` is a string

The `id` argument of `BasicCrawler` and its subclasses is now a `str`, so pass a string wherever you passed an integer. `StatisticsState.stats_id` and `EventStatusMessageData.crawler_id` are strings too, and `crawler_id` holds the crawler's `id`. In v1, it held the Python object ID of the crawler.

The crawler `id` is part of key-value store keys, such as `CRAWLEE_STATE_{id}`, so the constructor now raises `ValueError` for an `id` that can't be part of a valid key. The `id` must be at most 217 characters long and contain only the characters `a-zA-Z0-9!-_.'()`. The limit leaves room for the longest key prefix, `CRAWLEE_RENDERING_TYPE_PREDICTOR_STATE_`, within the 256-character key limit. Crawlee JS checks the same characters but allows 256 characters. A non-string `id`, such as an `int` from v1, raises `TypeError`. `SessionPool`, `Statistics` and `DefaultRenderingTypePredictor` check an explicit `id` the same way.

The statistics a crawler creates by default now use the `id` you pass to the crawler. A later crawler with the `id` of a destroyed one continues its persisted statistics, so its `max_requests_per_crawl` counts their requests too.

Two crawlers can't share an `id` anymore: the `id` also names their statistics and session pool records, so creating a crawler with the `id` of a live one raises `ValueError`. This covers the IDs generated for crawlers without an `id` too. A finished `run()` doesn't free the `id`; `crawler.destroy()` or leaving an `async with crawler:` block does. Entering a crawler is optional. In v1, crawlers with the same `id` shared the state returned by `use_state`. To share state between crawlers, call the standalone `use_state` function from `crawlee.storages` with an explicit key.

A crawler without an `id` gets its creation index, such as `'0'`, and crawlers with an explicit `id` now count towards that index too. If you resume a v1 run with `purge_on_start=False` and mix both kinds of crawlers, a generated `id` can differ from the one v1 assigned, and the crawler won't find the state that `use_state` stored under the old one. The default statistics of a crawler without an `id` get their `id` from a per-process counter of the `Statistics` instances created without one. v2 doesn't read the statistics that v1 persisted, as described in [Internal key-value store records are renamed](#internal-key-value-store-records-are-renamed).

### Crawlers manage only what they create

A crawler now enters and exits only the objects it creates, the same as Crawlee JS. An object you pass is yours to enter and exit. `Statistics` is the exception, since the crawler enters it on every run. In v1, the crawler entered a passed object that wasn't active yet and exited it when its run finished, even while another crawler still used it.

What you do with an object you pass depends on its type:

- `SessionPool`, `BrowserPool`, an HTTP client and the `rendering_type_predictor` of `AdaptivePlaywrightCrawler`: enter it with `async with` before you run the crawler, or `run()` raises a `RuntimeError`. Keep it open until every crawler using it has finished.
- The `extractor` of `PydanticAiCrawler`: enter it the same way. `PydanticAiDirectExtractor` is now an async context manager, like `PydanticAiSelectorExtractor`. Used on its own, either extractor has to be entered before `extract()` too, or it raises a `RuntimeError`. A selector extractor enters and exits its `fallback` itself, so don't enter the fallback yourself, and don't share one fallback between selector extractors that are entered at the same time. If your subclass of `BasePydanticAiHtmlExtractor` overrides `__aenter__` or `__aexit__`, call `super()`. A custom extractor that implements the `IPydanticAiHtmlExtractor` protocol directly needs the new `active` property, `__aenter__` and `__aexit__`.
- `Statistics`: don't enter it yourself, or `run()` raises a `RuntimeError`. In v1, the crawler left entered statistics alone. Crawlers that run one after another can share an instance, including another crawler's statistics. The instance adds up their runs, so the `max_requests_per_crawl` of the second crawler counts the requests of the first one too. Two crawlers can't run with the same instance at the same time.

**Before (v1):**

```python
from crawlee.crawlers import ParselCrawler
from crawlee.sessions import SessionPool


async def main() -> None:
    crawler = ParselCrawler(session_pool=SessionPool(max_pool_size=10))
    await crawler.run(['https://crawlee.dev/'])
```

**Now (v2):**

```python
from crawlee.crawlers import ParselCrawler
from crawlee.sessions import SessionPool


async def main() -> None:
    session_pool = SessionPool(max_pool_size=10)
    crawler = ParselCrawler(session_pool=session_pool)

    async with session_pool:
        await crawler.run(['https://crawlee.dev/'])
```

`RenderingTypePredictor` has a new `active` property, which `initialize()` and `clear()` of the base class keep up to date. If your predictor overrides them, call `super()`.

`AdaptivePlaywrightCrawler.rendering_type_predictor` is now read-only. Pass your predictor to the constructor instead.

The private `_additional_context_managers` argument of `BasicCrawler` is removed. To have the crawler enter and exit an object on every run, a subclass builds the object with `self._own_or_borrow()`. The object needs an `active` property besides `__aenter__` and `__aexit__`. A subclass that gives its parent class a default object, such as an HTTP client, builds it this way before it calls `super().__init__()`.

### `AdaptivePlaywrightCrawler` factory methods use the passed `statistics`

The `with_beautifulsoup_static_parser` and `with_parsel_static_parser` factory methods of `AdaptivePlaywrightCrawler` pass `statistics` to the crawler as they are, instead of a copy built with `Statistics.replace_state_model`, so the instance you pass is the one that counts. The instance must use `AdaptivePlaywrightCrawlerStatisticState` or a subclass of it as its state model, or the crawler raises a `ValueError`.

`Statistics.replace_state_model` is removed, since it existed only for that copy. To get statistics with another state model, create a new `Statistics` instance with the `state_model` you need.

**Before (v1):**

```python
from crawlee.crawlers import AdaptivePlaywrightCrawler
from crawlee.statistics import Statistics


async def main() -> None:
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
        statistics=Statistics.with_default_state(),
    )
    await crawler.run(['https://crawlee.dev/'])
```

**Now (v2):**

```python
from crawlee.crawlers import (
    AdaptivePlaywrightCrawler,
    AdaptivePlaywrightCrawlerStatisticState,
)
from crawlee.statistics import Statistics


async def main() -> None:
    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
        statistics=Statistics(state_model=AdaptivePlaywrightCrawlerStatisticState),
    )
    await crawler.run(['https://crawlee.dev/'])
```

## Sessions

### `use_session_pool` is removed

The `use_session_pool` option is removed from the crawlers. Every crawler processes its requests with sessions from its `SessionPool`, the same as Crawlee JS v4. To configure the pool, pass your own `SessionPool` as `session_pool`.

`context.session` is no longer optional, so you can drop the `if context.session` checks. A request bound by `session_id` to a session that's no longer usable still fails with a `RequestCollisionError`, now with the message `The Session (id: <id>) bound to the Request is no longer usable`. Its failed request handler gets that session while the pool still holds it, or a retired session with the bound id, instead of `None`.

Without the session pool, a 401, 403 or 429 response failed the request without a retry. Now it retires the session, and the request is retried with another one, up to `max_request_retries` times. A `ThrottlingRequestManager` still defers a 429 from a domain it paces. To fail the request without a retry, as in v1, pass `retry_on_blocked=False`. This option also turns off the check of the response content for blocking. With `proxy_urls`, a session keeps its proxy, so the proxy changes when the session does, not on every request.

To keep the response cookies out of the sessions, pass `save_response_cookies=False`, and pass `cookies=SessionCookies()` to `context.send_request`. For details, see [`save_response_cookies` replaces `persist_cookies_per_session`](#save_response_cookies-replaces-persist_cookies_per_session). To retire every session after its first request, set `max_usage_count` to 1.

**Before (v1):**

```python
from crawlee.crawlers import ParselCrawler, ParselCrawlingContext


async def main() -> None:
    crawler = ParselCrawler(use_session_pool=False)

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        response = await context.send_request('https://crawlee.dev/python/')

    await crawler.run(['https://crawlee.dev/'])
```

**Now (v2):**

```python
from crawlee.crawlers import ParselCrawler, ParselCrawlingContext
from crawlee.sessions import SessionCookies, SessionPool


async def main() -> None:
    session_pool = SessionPool(create_session_settings={'max_usage_count': 1})
    crawler = ParselCrawler(
        retry_on_blocked=False,
        save_response_cookies=False,
        session_pool=session_pool,
    )

    @crawler.router.default_handler
    async def request_handler(context: ParselCrawlingContext) -> None:
        response = await context.send_request(
            'https://crawlee.dev/python/',
            cookies=SessionCookies(),
        )

    async with session_pool:
        await crawler.run(['https://crawlee.dev/'])
```

### `blocked_status_codes` is a crawler option

The `blocked_status_codes` argument of `Session` and the `Session.is_blocked_status_code()` method are removed. The crawler decides whether a response means the session is blocked, so pass `blocked_status_codes` to the crawler instead. It defaults to 401, 403 and 429, as before. An empty list marks no status code as blocked, while in v1 it fell back to the defaults.

Session state, including the persisted session pool state, no longer has the `blocked_status_codes` field. Sessions saved by v1 still load, and the field is ignored.

**Before (v1):**

```python
from crawlee.crawlers import ParselCrawler
from crawlee.sessions import SessionPool

crawler = ParselCrawler(
    session_pool=SessionPool(create_session_settings={'blocked_status_codes': [403]}),
)
```

**Now (v2):**

```python
from crawlee.crawlers import ParselCrawler

crawler = ParselCrawler(blocked_status_codes=[403])
```

### Session retirement is permanent

In v1, `Session.retire()` only added `max_error_score` to the error score, so a later `mark_good()` could lower it again and make the retired session usable. In v2, a separate `retired` flag tracks retirement, exposed as the `Session.retired` property, and a retired session is never usable again. Create a new session to replace it.

On a retired session, `mark_good()` does nothing, so its error score and usage count stay as they are. `retire()` now also increments the usage count, which it didn't do in v1. Calling `retire()` on a session that's already retired and blocked leaves it unchanged, but on a session that was retired by its usage or age limit (and so isn't blocked), it adds `max_error_score` and increments the usage count, which blocks the session.

When `mark_good()` or `mark_bad()` retires a session because it expired, reached its usage limit, or reached its error score limit, it only sets the flag. In v1, it also added `max_error_score`. As a result, such sessions have a lower error score in v2, and `is_blocked` is `True` only when the error score itself reached `max_error_score`.

Session state, including the persisted session pool state, has a new `retired` field. Sessions saved by v1 load with `retired=False` and keep their error score.

### The session pool creates sessions on demand

`SessionPool` no longer fills itself up to `max_pool_size` when you enter it. `get_session()` creates a new session while the pool has fewer than `max_pool_size` sessions, and picks a random one after that. `get_session()` with a session ID doesn't create sessions, so a request bound by `session_id` to a session that the pool hasn't created yet fails with a `RequestCollisionError`. To bind requests to sessions up front, add the sessions with `add_session()` before you run the crawler.

### Sessions carry their proxy

A `Session` has a new `proxy_info` property. The session pool sets it when it creates the session and saves it with the session state, with `'**********'` in place of the password. When the pool restores the session, it passes the saved proxy to `ProxyConfiguration.new_proxy_info`, which takes the password from the matching URL in `proxy_urls`, or picks a new proxy when no URL matches. When several URLs in `proxy_urls` differ only in the password, such as the sticky sessions of some proxy providers, the restored sessions get them in turn. Without a `proxy_configuration`, the pool drops a restored session whose proxy needs a password, unless its `create_session_function` puts the password back into both `url` and `password` of `proxy_info`. `context.proxy_info` is the proxy of `context.session`, and the HTTP crawlers and `context.send_request` send the requests through it. `PlaywrightCrawler` applies it to a page only with `use_incognito_pages=True`, since by default all pages share one browser context with the proxy of the first page. In v1, the proxy of a session lived in `ProxyConfiguration`, so it was lost on a restart even with a persisted session pool.

- `ProxyConfiguration.new_url()` takes no arguments. `ProxyConfiguration.new_proxy_info()` takes an optional `ProxyInfo` instead of `session_id` and `request`, and returns it unchanged unless it's a restored proxy without its password. A subclass whose proxies depend on the environment returns an equivalent `ProxyInfo` that works in the current one.
- `new_url_function` is called without arguments whenever a new proxy is needed, such as for a new session. It can't pick a proxy by the request anymore.
- `ProxyInfo.session_id` is removed.
- `SessionPool` takes a `proxy_configuration`. The crawler passes its own `proxy_configuration` to its default pool. Passing both `session_pool` and `proxy_configuration` to a crawler raises a `ValueError`, since a passed pool would ignore the proxies. Pass `proxy_configuration` to the pool instead.

**Before (v1):**

```python
from crawlee.crawlers import ParselCrawler
from crawlee.proxy_configuration import ProxyConfiguration
from crawlee.sessions import SessionPool


async def main() -> None:
    proxy_configuration = ProxyConfiguration(proxy_urls=['http://proxy-1.com/'])
    crawler = ParselCrawler(
        proxy_configuration=proxy_configuration,
        session_pool=SessionPool(max_pool_size=100),
    )

    await crawler.run(['https://crawlee.dev/'])
```

**Now (v2):**

```python
from crawlee.crawlers import ParselCrawler
from crawlee.proxy_configuration import ProxyConfiguration
from crawlee.sessions import SessionPool


async def main() -> None:
    proxy_configuration = ProxyConfiguration(proxy_urls=['http://proxy-1.com/'])
    session_pool = SessionPool(
        max_pool_size=100,
        # highlight-next-line
        proxy_configuration=proxy_configuration,
    )
    # highlight-next-line
    crawler = ParselCrawler(session_pool=session_pool)

    async with session_pool:
        await crawler.run(['https://crawlee.dev/'])
```

A request bound by `session_id` to a session that's no longer in the pool gets a retired session without a proxy in its failed request handler, and a `context.send_request` call there goes without a proxy. A request for which taking a session failed gets such a session in its `error_handler` and `failed_request_handler` too, but `context.send_request` raises a `RuntimeError` there.

The crawler fetches robots.txt with a session from its session pool, through the proxy and with the cookies of the session. So a proxy from `create_session_settings` or `create_session_function` applies to it too. The cookies of the robots.txt response are saved to the session, unless you pass `save_response_cookies=False`. In v1, the crawler took the proxy from its own `proxy_configuration` and sent no cookies. With `respect_robots_txt_file`, enter a passed pool before `add_requests()` too. Otherwise, `add_requests()` raises a `RuntimeError` once it has to fetch a robots.txt file.

### `create_session_function` gets the session options

The `create_session_function` of `SessionPool` now gets a `SessionOptions` dict, the keyword arguments of `Session`, and can be sync or async. The options hold `create_session_settings` and the proxy that the pool's `proxy_configuration` picked, so you can pass `create_session_settings` together with `create_session_function`. The pool also calls the function for every session it restores from the persisted state, with the saved state in the options. Build the session from the options, so that a restored session keeps its state:

**Before (v1):**

```python
import secrets

from crawlee.sessions import Session, SessionPool


def create_session() -> Session:
    return Session(user_data={'token': secrets.token_hex()})


session_pool = SessionPool(create_session_function=create_session)
```

**Now (v2):**

```python
import secrets

from crawlee.sessions import Session, SessionOptions, SessionPool


# highlight-next-line
def create_session(options: SessionOptions) -> Session:
    # A restored session keeps its saved token.
    if 'user_data' not in options:
        options['user_data'] = {'token': secrets.token_hex()}
    # highlight-next-line
    return Session(**options)


session_pool = SessionPool(create_session_function=create_session)
```

### `get_session()` takes the session ID

`SessionPool.get_session_by_id()` is removed. Pass the ID to `get_session()` instead. With an ID, `get_session()` returns the usable session with this ID or `None`, and doesn't create a session.

### `add_session()` is async and takes session options

`SessionPool.add_session()` is a coroutine and returns the added session. Besides a `Session`, it takes the options of a new session and builds the session from them the same way as the sessions the pool creates: merged over `create_session_settings`, with a proxy from `proxy_configuration`, by `create_session_function`. A passed `Session` is added as it is.

When the pool already holds a usable session with the same ID, `add_session()` raises a `ValueError`. A session with the same ID that's no longer usable is replaced. In v1, `add_session()` logged a warning and kept the old session in both cases.

**Before (v1):**

```python
session_pool.add_session(Session(id='login'))
session = await session_pool.get_session_by_id('login')
```

**Now (v2):**

```python
# highlight-next-line
await session_pool.add_session({'id': 'login'})
# highlight-next-line
session = await session_pool.get_session('login')
```

When `add_session()` has grown the pool beyond `max_pool_size`, `get_session()` creates a new session only if removing the retired sessions leaves room for it. Otherwise, it returns one of the remaining sessions. In v1, it created a new session every time it removed retired sessions.

### A session ID is unique in the pool

The pool holds one usable session per ID. It raises a `ValueError` when:

- `get_session()` gets a session from `create_session_function` with the ID of a usable session already in the pool. For example, a function that returns the same `Session` object on every call makes the second `get_session()` raise when `max_pool_size` is over 1.
- The pool is entered, and the function gives two restored sessions the same ID.
- `create_session_settings` holds an `id`, and `max_pool_size` is over 1.

In v1, a new session silently replaced the session with its ID, so a pool with a fixed session ID and a `max_pool_size` over 1 created new sessions, without the cookies of the old one, on every `get_session()` call. To share one session, pass `max_pool_size=1`. To use several sessions with fixed IDs, add them with `add_session()`.

`get_session()` and `add_session()` also raise a `ValueError` for a session that's no longer usable: one they build, such as a shared session that `create_session_function` returns after it was retired, or a `Session` passed to `add_session()`. In v1, the pool returned or added such a session. When the pool is entered, it drops a restored session that the function recreates unusable and logs a warning.

`add_session()` raises a `ValueError` too when the function ignores the `id` in the options, so that the requests bound to this ID don't fail later.

In a crawler, a `ValueError` from `get_session()` fails only the request it was taken for, and the crawler retries it. For details, see [An error in taking a session or storing the results retries the request](#an-error-in-taking-a-session-or-storing-the-results-retries-the-request).

### Exiting the session pool waits for its entry

When another task exits `SessionPool` while the pool is still being entered, the exit waits for the entry to finish, and raises a `RuntimeError` if the entry fails. In v1, it didn't wait. A `get_session()` or `add_session()` call that builds a session while the pool is exited raises a `RuntimeError` and doesn't add the session.

### A crawler takes any session pool

The `session_pool` option of a crawler takes any session pool that implements the `ISessionPool` protocol from `crawlee.sessions`, not only a `SessionPool`. Its sessions implement the `ISession` protocol. For what the crawler expects from them, see [Custom session pools](../concepts/session-management#custom-session-pools).

`context.session` is typed by `ISession`, so a type checker flags any other `Session` attribute read through it, such as `user_data` or `error_score`. With a `SessionPool`, `context.session` is a `Session`, so cast it:

```python
from typing import cast

from crawlee.crawlers import ParselCrawler, ParselCrawlingContext
from crawlee.sessions import Session

crawler = ParselCrawler()


@crawler.router.default_handler
async def request_handler(context: ParselCrawlingContext) -> None:
    session = cast('Session', context.session)
    session.user_data['logged_in'] = True
```

### `proxy_configuration` is typed by a protocol

`BasicCrawlerOptions.proxy_configuration` is typed by the new `IProxyConfiguration` protocol from `crawlee.proxy_configuration`, so a type checker flags any other `ProxyConfiguration` method called through it, such as `new_url()`, and a `new_proxy_info()` call without an argument.

### `max_session_rotations` is removed

Session errors no longer have their own retry budget, the same as in Crawlee JS v4. The `max_session_rotations` crawler option and the `Request.session_rotation_count` property are removed. A `SessionError`, which includes a `ProxyError` and a blocked response, retires the session and counts towards `max_request_retries` like any other error. With the defaults, a request that keeps failing with session errors gets 4 attempts instead of 10. To allow more attempts on blocked requests, raise `max_request_retries`.

A session error now goes through the same error handling as other errors:

- The `error_handler` runs only while the request has retries left. In v1, it also ran once the session rotations ran out.
- For a `SessionError` raised in the `request_handler`, the `error_handler` and the `failed_request_handler` get the crawler's own context, such as a `PlaywrightCrawlingContext` with `page`. In v1, they got a `BasicCrawlingContext`.
- The session is retired on the last attempt too, before the `failed_request_handler` runs.
- A session error that leads to a retry is recorded in `statistics.error_tracker` instead of `statistics.error_tracker_retry`, which nothing records into anymore.
- The crawler logs the same retry WARNING as for other errors. For the log changes, see [Log messages](#log-messages).
- The message of a `SessionError` starts with `Detected a session error, retiring session...`, followed by the message it was raised with. A `ProxyError` raised by an HTTP client or by `PlaywrightCrawler` also includes the message of the original error.
- With `abort_on_error=True`, a session error aborts the crawler run. In v1, session errors didn't abort it.
- `ContextPipeline` wraps a `SessionError` in `ContextPipelineInitializationError` or `RequestHandlerError`, like any other error. In v1, it passed the `SessionError` through unwrapped.

With `max_session_rotations=0`, a session error failed the request and the session stayed in the pool. Now the session is always retired. To keep the session when a response has a blocked status code, pass `blocked_status_codes=[]`. Such a response then fails the request as a client error, without a retry, unless a `ThrottlingRequestManager` defers it. Like other errors, it adds to the session's error score, so the session is retired once the score reaches `max_error_score`. A `ProxyError` still retires the session and is retried. The crawler still checks the content of a successful response for blocking, and a blocked page retires the session and is retried. To turn off that check too, pass `retry_on_blocked=False` instead. Such a blocked page then reaches the `request_handler`.

**Before (v1):**

```python
from crawlee.crawlers import ParselCrawler

crawler = ParselCrawler(max_session_rotations=0)
```

**Now (v2):**

```python
from crawlee.crawlers import ParselCrawler

crawler = ParselCrawler(blocked_status_codes=[])
```

### `PlaywrightCrawler` raises `ProxyError` on proxy errors in navigation

When a navigation fails with a proxy error code of Chromium or Firefox, such as `net::ERR_PROXY_CONNECTION_FAILED` or `NS_ERROR_PROXY_CONNECTION_REFUSED`, `PlaywrightCrawler` raises a `ProxyError`, with Playwright's `Error` as its cause. Like other session errors, it retires the session and counts towards `max_request_retries`. The `error_handler` and the `failed_request_handler` get the `ProxyError`. In v1, the request failed with Playwright's `Error`, and the session was only marked bad.

The proxy of the new session applies to the retry only with `use_incognito_pages=True`. For details, see [Sessions carry their proxy](#sessions-carry-their-proxy).

### `PlaywrightCrawler` raises `DownloadStartedError` on downloads in navigation

When a navigation turns into a file download, `PlaywrightCrawler` raises a `DownloadStartedError`, with Playwright's `Error` as its cause. The `error_handler` and the `failed_request_handler` get the `DownloadStartedError`, which has the file in its `download` attribute. The request is retried like after any other error, but the session isn't marked bad. If the browser reports no file, `download` is `None` and the session is marked bad. In v1, the request failed with Playwright's `Error`, and the session was marked bad.

If your error handlers check for Playwright's `Error` on such requests, check for `DownloadStartedError` instead. For an example, see [Downloading files](../concepts/playwright-crawler#downloading-files).

## Browser pages hide signs of automation

`PlaywrightCrawler` and `PlaywrightBrowserPlugin` launch Chromium with the `AutomationControlled` feature disabled, so `navigator.webdriver` is `false`. Without a fingerprint generator, the browser identity also changes:

- `navigator.userAgent` matches the generated `User-Agent` header, and in Chromium, `navigator.userAgentData` matches the generated client hint headers. In v1, they described the launched browser, such as `HeadlessChrome`. To use your own user agent, pass `user_agent` in `browser_new_context_options`.
- The generated headers describe desktop browsers only.

`PlaywrightCrawler` uses a fingerprint generator by default, and the fingerprint already sets these values in the page.

If you override `HeaderGenerator.get_specific_headers()`, accept the new `device` keyword argument.

## HTTP clients

The HTTP clients follow the design of Crawlee JS v4. A client sends a single request, and the base class handles redirects and cookies the same way for every client. The base class `HttpClient` is now `BaseHttpClient`, because it only helps implement the new `IHttpClient` protocol. Update your imports and subclasses.

### Responses are read lazily

`HttpClient.crawl` and `HttpClient.stream` are removed, and so is `HttpCrawlingResult`, which `crawl` returned. `HttpCrawlingContext` still has `http_response`. `http_response` now comes after the fields of `BasicCrawlingContext` instead of before them, so if you build a crawling context yourself, pass the fields by keyword. `ImpitHttpClient`, `HttpxHttpClient` and `CurlImpersonateHttpClient` return the response from `send_request` as soon as its headers arrive and read the body only on `read` or `read_stream`. A response whose body you don't read keeps its connection until you call `aclose`. Use the response as an async context manager to close it.

Responses returned by `context.send_request` are closed after the request is processed, so a request handler doesn't need to close them.

**Before (v1):**

```python
from crawlee.http_clients import ImpitHttpClient


async def main() -> None:
    http_client = ImpitHttpClient()

    async with http_client.stream('https://crawlee.dev/') as response:
        async for chunk in response.read_stream():
            ...
```

**Now (v2):**

```python
from crawlee.http_clients import ImpitHttpClient


async def main() -> None:
    http_client = ImpitHttpClient()

    async with await http_client.send_request('https://crawlee.dev/') as response:
        async for chunk in response.read_stream():
            ...
```

### `timeout` covers the redirects and the body

The `timeout` of `send_request` is one deadline for the whole redirect chain and for reading the body, the same as Crawlee JS. A body read past it raises `TimeoutError`. By default, `timeout` is `'default'` and the default of the underlying library applies to each request of the chain. `ImpitHttpClient` allows 30 seconds, including reading the body. `CurlImpersonateHttpClient` allows 30 seconds to connect and 30 seconds without receiving data. `HttpxHttpClient` allows 5 seconds per operation. To change the default, pass `timeout` in seconds when you create the client.

The crawlers bound the navigation request and reading its body with `navigation_timeout` themselves and send the request with `timeout=None`, so `context.extend_timeout()` can extend it. With `FileDownloadCrawler(stream=True)`, the body streamed in the request handler counts towards `request_handler_timeout`, so a body that stalls fails as a request handler timeout. In v1, `ImpitHttpClient` bounded the streamed body by the remaining `navigation_timeout`. `CurlImpersonateHttpClient` bounded the connection and a body that stalled for that long, and `HttpxHttpClient` bounded only the connection. For long downloads, raise `request_handler_timeout` or extend it from the handler.

### `timeout=None` disables the timeout

In v1, `ImpitHttpClient` and `CurlImpersonateHttpClient` disabled the timeout when `timeout` wasn't passed. Now `timeout=None` disables it, with every client. An explicit `timeout=None` changes meaning for `HttpxHttpClient`, which got the 5-second default of the client in v1. The same goes for `context.send_request` in `PlaywrightCrawler` with its default HTTP client, which got the 30-second default of Playwright in v1. `CurlImpersonateHttpClient` keeps the 300-second connect timeout built into `libcurl`, even with `timeout=None`.

### `send_request` follows at most 10 redirects

`send_request` follows up to 10 redirects and raises `RuntimeError` when a server redirects more often. The limit isn't configurable. In v1, each client raised an error of its library instead, such as `TooManyRedirects`, after 20 redirects with `ImpitHttpClient`, `HttpxHttpClient` and `context.send_request` of `PlaywrightCrawler`, and after 30 with `CurlImpersonateHttpClient`. Every client now takes `follow_redirects`. With `follow_redirects=False`, `send_request` returns the first response as it is. The redirect options of the underlying libraries are ignored with a warning. For the list, see [Some client arguments are ignored](#some-client-arguments-are-ignored).

### Client headers follow the redirect rules

The `headers` argument of a client still applies to every request. Its `Authorization`, `Proxy-Authorization` and `Cookie` headers are dropped when a redirect leaves the origin, the same as the headers passed with a request. With `HttpxHttpClient`, the headers of the client now win over the generated browser headers. In v1, the generated browser headers replaced them.

### Headers keep their order

`HttpHeaders` keeps the headers in the order they were passed. In v1, it sorted them by name. `HttpxHttpClient` sends the generated browser headers, then the headers of the client, then the headers passed with a request. `CurlImpersonateHttpClient` does the same with the headers of the impersonated browser in place of the generated ones. A header that overrides an earlier one keeps the earlier one's position. `ImpitHttpClient` sends the passed headers in an order of its own.

### `send_request` goes through the proxy of the session

`send_request` with a `session` sends the request through the proxy of the session, unless you pass another one in `proxy_info`. In v1, it took the proxy only from `proxy_info`. To send the cookies of a session without its proxy, pass `cookies=session.cookies` instead of `session`.

### A `Cookie` header is merged with the session cookies

A `Cookie` header passed with a request or set on the client is merged with the session cookies while the redirect chain stays on its origin. A cookie in the header wins over a session cookie of the same name and isn't stored in the session. In v1, a `Cookie` header passed with a request replaced the session cookies with `ImpitHttpClient`, `HttpxHttpClient` and `context.send_request` of `PlaywrightCrawler`, so an empty `Cookie` header kept them out. `CurlImpersonateHttpClient` sent the session cookies in a second `Cookie` header.

`send_request` and `context.send_request` take a new `cookies` argument, the cookies to send and store instead of the session cookies for a single call. To send no session cookies, pass `cookies=SessionCookies()`. With `PlaywrightCrawler`, the response cookies still reach the session through the browser context, unless `save_response_cookies` is disabled.

Without a session, or with `save_response_cookies=False` on the crawler, the cookies a server sets during a redirect chain are sent with the following requests of that chain. In v1, `ImpitHttpClient` and `HttpxHttpClient` didn't send them.

### Host-only cookies stay on their host

The HTTP clients send a host-only cookie only to its own host, not to its subdomains, the same as browsers. A cookie is host-only when a server sets it without the `Domain` attribute, or when you set it with a `domain` that has no leading dot, such as `example.com`. To send a cookie to the subdomains as well, set `domain` to `.example.com`. A cookie without a `domain` is still sent to every host.

In v1, `ImpitHttpClient` and `HttpxHttpClient` sent the host-only cookies from servers to the subdomains too. Every client did so for a cookie set with a `domain` without a leading dot, although the browser of `PlaywrightCrawler` treated it as host-only.

A `CookieJar` that you pass to `Session` or `SessionCookies` follows the same rule, since its cookie policy is replaced. In v1, it kept its own policy.

### `save_response_cookies` replaces `persist_cookies_per_session`

`persist_cookies_per_session` is removed from the HTTP clients. A client still accepts it, but passes it on to the underlying library, which raises `TypeError` on the first request. To stop saving the response cookies to the session, pass `save_response_cookies=False` to the crawler. The session cookies are still sent. `PlaywrightCrawler` and `StagehandCrawler` take the same option, which stops saving the cookies of the page to the session. In `AdaptivePlaywrightCrawler`, the option applies to both the HTTP and the browser crawling. `BasicCrawler` doesn't take this option.

With `BasicCrawler`, the HTTP crawlers and `AdaptivePlaywrightCrawler`, `context.send_request` always saves the response cookies to the session, unless you pass other cookies in its `cookies` argument. In v1, `persist_cookies_per_session=False` applied to `context.send_request` too. With `PlaywrightCrawler` and its default HTTP client, `context.send_request` stores the response cookies in the browser context, so `save_response_cookies=False` keeps them out of the session as well.

**Before (v1):**

```python
from crawlee.crawlers import ParselCrawler
from crawlee.http_clients import ImpitHttpClient

crawler = ParselCrawler(
    http_client=ImpitHttpClient(persist_cookies_per_session=False),
)
```

**Now (v2):**

```python
from crawlee.crawlers import ParselCrawler

crawler = ParselCrawler(save_response_cookies=False)
```

### `ignore_tls_errors` replaces `verify`

`ImpitHttpClient` and `HttpxHttpClient` take `ignore_tls_errors` instead of `verify`, and `CurlImpersonateHttpClient` takes it too. TLS certificates are still verified by default. To ignore TLS errors for a single call, pass `ignore_tls_errors=True` to `send_request` of the client or to `context.send_request`.

`HttpxHttpClient` no longer takes a CA bundle or an `SSLContext`. To pass your own CA to `httpx2`, set the environment variables it reads, such as `SSL_CERT_FILE`, when your process starts, or subclass the client. `CurlImpersonateHttpClient` ignores a CA bundle path in `verify`, so pass it as `CurlOpt.CAINFO` in `curl_options` instead.

**Before (v1):**

```python
from crawlee.http_clients import ImpitHttpClient

http_client = ImpitHttpClient(verify=False)
```

**Now (v2):**

```python
from crawlee.http_clients import ImpitHttpClient

http_client = ImpitHttpClient(ignore_tls_errors=True)
```

### Some client arguments are ignored

The following keyword arguments of the underlying libraries are now ignored with a warning:

- `cookies` of every client and `cookie_jar` of `ImpitHttpClient`, since cookies are kept in sessions. To send other cookies with a single call, pass `cookies` to `send_request`.
- `auth` and `params` of `HttpxHttpClient` and `CurlImpersonateHttpClient`, which would reach every request of a redirect chain. Pass the credentials in the `Authorization` header and the query in the URL instead.
- `max_redirects` of every client and `allow_redirects` of `CurlImpersonateHttpClient`, since `send_request` follows the redirects.
- `verify` of every client. For what replaces it, see [`ignore_tls_errors` replaces `verify`](#ignore_tls_errors-replaces-verify).

### Custom clients implement `_fetch`

A subclass of `BaseHttpClient` implements `_fetch` and `cleanup` instead of `crawl`, `send_request` and `stream`. `_fetch` sends one request and returns the response without following redirects or keeping cookies. The client inherits `send_request` from `BaseHttpClient`. `_fetch` gets `timeout` as a `timedelta`, as `'default'` for the default timeout of the library, or as `None` for no timeout. Crawlers stop a request by cancelling it, so a cancelled `_fetch`, `read` or `read_stream` must release the connection. For details, see [Creating custom HTTP clients](../concepts/http-clients#creating-custom-http-clients).

`BaseHttpClient.__init__` is no longer abstract, so a custom client doesn't have to define it. A custom `__init__` must call `super().__init__()`, because the base `__init__` stores the `follow_redirects` and `headers` options that `send_request` reads.

`HttpResponse` is now an abstract base class instead of a protocol, so a custom response subclasses it. It has three new abstract members, `url`, `headers_set_cookie` and `aclose`, and works as an async context manager that closes the response.

**Before (v1):**

```python
from crawlee.http_clients import HttpClient


class MyHttpClient(HttpClient):
    def __init__(self, **kwargs): ...

    async def crawl(self, request, **kwargs): ...

    async def send_request(self, url, **kwargs): ...

    def stream(self, url, **kwargs): ...

    async def cleanup(self): ...
```

**Now (v2):**

```python
from crawlee.http_clients import BaseHttpClient


class MyHttpClient(BaseHttpClient):
    async def _fetch(
        self, url, *, method, headers, payload, proxy_info, timeout, ignore_tls_errors
    ): ...

    async def cleanup(self): ...
```

### A crawler takes any HTTP client

The `http_client` option of a crawler and the `http_client` argument of `SitemapRequestLoader` take any HTTP client that implements the `IHttpClient` protocol from `crawlee.http_clients`: an async context manager with an `active` property and an async `send_request()` method with the arguments of `BaseHttpClient.send_request()`. In v1, they were typed by the abstract `HttpClient`. A custom client that implemented `send_request()` on its own, such as a wrapper around a library that follows redirects itself, can keep it with these arguments and drop the base class instead of moving to `_fetch`. It then handles the redirects and the cookies and proxy of the session in its `send_request()`. For what the crawler expects from it, see [Creating custom HTTP clients](../concepts/http-clients#creating-custom-http-clients).

`BasicCrawlerOptions.http_client` is typed by `IHttpClient`, so a type checker flags any other `BaseHttpClient` method called through it, such as `cleanup()`.

### `CurlImpersonateHttpClient` requires `curl-cffi` 0.17.1

The `curl-impersonate` extra requires `curl-cffi` 0.17.1 or newer. In v1, it accepted 0.9.0 and newer. If you pin `curl-cffi` to an older version, raise the pin.

## Adding requests stops at `max_requests_per_crawl`

`crawler.run()`, `crawler.add_requests()`, `context.add_requests` and `enqueue_links` add only as many requests new to the request manager as `max_requests_per_crawl` leaves. In v1, every request was added, and the crawler only stopped once it had processed `max_requests_per_crawl` requests. The crawler still stops then.

The change affects you in the following cases:

- You crawl a site in parts, or several crawlers share a request queue. The links over the limit aren't in the queue, so no later run and no other crawler gets them. To keep them, see [Requests over the limit aren't added later](#requests-over-the-limit-arent-added-later).
- Your `on_skipped_request` callback handles only the robots.txt skips. It now gets the requests over the limit too, with the new `limit` reason, so check that the reason is `'robots_txt'`.
- You pass more than one batch of requests to `crawler.run()` or `crawler.add_requests()`. With `max_requests_per_crawl`, both wait for every batch and raise the error of the first one that fails. For details, see [`RequestQueue.add_requests` reports a failed batch](#requestqueueadd_requests-reports-a-failed-batch).

The following requests use up the limit:

- The processed requests in the statistics, failed ones included. Statistics restored from an earlier process count only after the first `run()` has added the requests passed to it.
- The requests pending in the request manager.
- The batches that other calls in the same process are sending to a request queue at the moment.

Requests added to another queue through `rq_id`, `rq_name` or `rq_alias` don't count, and `max_requests_per_crawl` doesn't limit them.

Once the limit is used up, a call doesn't ask the storage backend which requests are new. `RequestQueue` still recognizes the requests that [it remembers](#requestqueue-doesnt-send-known-requests-again). The other requests that it already holds are reported as over the limit too, and with a `ThrottlingRequestManager`, so are the ones that its queues remember. An add with `forefront=True` still moves the remembered ones to the front, except with a `ThrottlingRequestManager`.

### Requests over the limit aren't added later

The crawler doesn't come back to the requests over the limit, even when there's room for them later. The page that links to them is already handled by then, so a later run finds them again only through another page. For example, a crawl can process fewer requests than in v1 in the following cases:

- Each run continues where the previous one reached the limit, with a named request queue and a new crawler in each run. In v1, the next run continued with the links left in the queue. In v2, the links over the limit aren't there, so the next run can end without processing any request. The same goes for repeated `run()` calls with `crawler.statistics.reset()` between them.
- Several crawlers share a request queue. The pending requests use up the limit even when another crawler then processes them, and the links over the limit are missing for all the crawlers.
- Some pending requests end without counting towards `max_requests_per_crawl`, because robots.txt disallows them or they redirect to a URL that the enqueue strategy doesn't allow. They use up the limit while they're pending, so the crawl can end before it has processed `max_requests_per_crawl` requests.

To keep every link in the queue, as in v1, add the ones over the limit to the request manager yourself. The crawler still stops once it has processed `max_requests_per_crawl` requests.

```python
from crawlee.crawlers import ParselCrawler, ParselCrawlingContext

crawler = ParselCrawler(max_requests_per_crawl=100)


@crawler.router.default_handler
async def request_handler(context: ParselCrawlingContext) -> None:
    result = await context.enqueue_links()

    # The request manager itself doesn't apply `max_requests_per_crawl`.
    request_manager = await crawler.get_request_manager()
    await request_manager.add_requests(
        result.requests_over_limit,
        wait_for_all_requests_to_be_added=True,
    )
```

If you pass `limit` to `enqueue_links`, `requests_over_limit` also holds the links over that `limit`.

### The limit isn't exact

In the following cases, more requests can be added than the limit leaves. The crawler still stops at the limit, and the requests it doesn't get to stay in the queue:

- Several calls run at the same time, more so when several processes share the queue. A call counts only the batches that the other calls in its process are sending at the moment, not their later ones.
- A request finishes while a call counts the requests.
- The crawler uses a `RequestManagerTandem`. The requests that its loader hasn't read yet, such as the rest of a `RequestList`, don't count.
- The crawler is an `AdaptivePlaywrightCrawler`. For details, see [Adding requests under a limit](../concepts/adaptive-playwright-crawler#adding-requests-under-a-limit).

A call can also leave out a request that would still fit, and the crawler doesn't add it later either:

- The requests that other calls are sending count before the storage backend tells which of them it already holds, unless the queue remembers them.
- While a `RequestManagerTandem` or a `ThrottlingRequestManager` moves a request from one of its parts to another, the request counts twice.

## `add_requests` and `enqueue_links` return what they added

`crawler.add_requests()`, `context.add_requests`, `enqueue_links` and the `add_requests()` method of a request manager, such as `RequestQueue`, return an `AddRequestsResult` from `crawlee.request_loaders`. Its `processed_requests` tell whether the request manager already held each request, and its `requests_over_limit` lists the requests left out by `limit` or `max_requests_per_crawl`. In v1, these functions returned `None`.

In a request handler of `AdaptivePlaywrightCrawler`, `processed_requests` reliably tell it only under a limit. Without one, a request that the queue holds but doesn't remember looks new. For details, see [Adding requests under a limit](../concepts/adaptive-playwright-crawler#adding-requests-under-a-limit).

Some requests are in neither list:

- The requests left out by robots.txt, the URL filters, the `transform_request_function` or `max_crawl_depth`.
- The requests that the storage backend doesn't take. The request queue logs a warning about them.
- The requests still being added when `wait_for_all_requests_to_be_added_timeout` runs out. The request queue cancels them and logs a warning.
- The requests added in the background. `RequestQueue.add_requests()`, and `crawler.add_requests()` without `max_requests_per_crawl`, wait only for the first batch unless you pass `wait_for_all_requests_to_be_added=True`.

## URL filters and unique keys

The `include` and `exclude` arguments of `enqueue_links`, `extract_links` and `context.add_requests` now match URLs the same way as in Crawlee JS. `SitemapRequestLoader` follows the same matching rules for its `include` and `exclude`.

### Globs are case-insensitive

A `Glob` matches URLs regardless of casing, so `Glob('https://example.com/products/**')` also matches `https://example.com/Products/ABC`. In v1, the matching was case-sensitive. `Glob.regexp` is compiled with `re.IGNORECASE` too. For case-sensitive matching, use a regular expression instead.

### Regular expressions match anywhere in the URL

A regular expression in `include` or `exclude` matches if it's found anywhere in the URL, the same as `re.search`. In v1, it had to match at the start of the URL, the same as `re.match`. For example, `re.compile(r'/products/')` now matches `https://example.com/products/1`, where v1 needed `re.compile(r'https://example\.com/products/')`. To match only at the start of the URL again, start the pattern with `^`, for example `re.compile(r'^https://example\.com/products/')`.

### `limit` counts the new requests

The `limit` argument of `enqueue_links` and `context.add_requests` counts only the requests that pass all the filters and that the request manager doesn't hold yet. It's applied after the strategy, `include` and `exclude` filters, the `transform_request_function` and the `max_crawl_depth` check. In v1, links to pages already in the queue counted too, and so did the requests that the `transform_request_function` skipped. For example, with `limit=5` and a `transform_request_function` that skips 2 of the first 5 links, v2 enqueues 5 requests, where v1 enqueued 3. A `limit` of 0 or less enqueues nothing, where v1 still enqueued one request.

The requests over the `limit` go to the `on_skipped_request` callback with the new `limit` reason. They can include requests already in the queue, since a call doesn't ask the storage backend about the rest once the `limit` is used up. In v1, they were dropped without a report.

Only the request manager tells which requests are new, so `enqueue_links` calls the `transform_request_function` for every link that robots.txt allows and that passes the strategy, `include` and `exclude` filters. In v1, it called the function for at most `limit` links. With `extract_links`, `limit` is still the number of requests returned.

### Links are filtered only before `transform_request_function`

`enqueue_links` applies `strategy`, `include` and `exclude` only to the links as they are on the page. The requests that `transform_request_function` returns aren't filtered again, so it can point them to another host or path, and an `enqueue_strategy` it sets is kept. Options that it returns without one get the `strategy` of the call. In v1, `enqueue_links` filtered the requests a second time after the function, which silently dropped the ones it had moved outside the filters, and overwrote their strategy. If your function relied on the second filter, return `'skip'` for the requests you don't want.

A `transform_request_function` that returns `None` now skips the request, the same as `'skip'`. In v1, it raised a `TypeError`. A function that changes the options in place still has to return them, or every link is skipped. The same goes for `SitemapRequestLoader`. Options that its `transform_request_function` returns without an `enqueue_strategy` get the one of the loader, so the crawler skips the requests that redirect outside of it. In v1, they got no strategy, and the crawler followed every redirect.

### `base_url` applies to extracted links

`enqueue_links` and `extract_links` resolve relative links against the `base_url` you pass. A `<base href>` on the page still applies, and a relative one is resolved against `base_url`. The `strategy` compares URLs with `base_url` too, also in `context.add_requests`. With the default `same-hostname` strategy, `enqueue_links(base_url='https://example.com')` therefore adds only links to `example.com`. To add links to other hosts too, pass another `strategy`. In v1, `base_url` had no effect on the links extracted from the page, and the `strategy` always compared URLs with the current page.

A `base_url` that isn't an absolute URL, such as `example.com`, raises a `ValueError`. In v1, it was ignored for the links extracted from the page, and `context.add_requests` skipped the relative URLs.

### `add_requests` keeps the strategy of a `Request`

`context.add_requests` without a `strategy` keeps the `enqueue_strategy` that each `Request` was created with. The requests that `extract_links` returns have the `strategy` you passed to it, `same-hostname` by default, so the crawler skips the ones that redirect outside of it, the same as with `enqueue_links`. In v1, the strategy was reset to `all`, and the crawler followed every redirect. To follow every redirect again, pass `strategy='all'` to `context.add_requests`.

### `enqueue_links` with an empty `requests` adds nothing

`enqueue_links(requests=[])` adds no requests. With `selector`, `attribute`, `label`, `user_data` or `transform_request_function`, it raises a `ValueError`, the same as with any other `requests`. In v1, it enqueued the links from the page, as if `requests` wasn't passed.

### Unique keys keep the URL casing

The default `Request.unique_key` lowercases only the scheme and host of the URL. The path and query keep their casing, since they're case-sensitive. So does the fragment when you pass `keep_url_fragment=True`. In v1, the whole URL was lowercased, so URLs that differed only in casing, such as `https://example.com/Product/ABC` and `https://example.com/product/abc`, got the same unique key, and the crawler visited only one of them.

The path also keeps percent-encoded characters such as `%2F`, so `https://example.com/items/a%2Fb` and `https://example.com/items/a/b` get different unique keys. In v1, the path was decoded first, and both URLs got the same key.

As a result, a crawl can visit more pages than in v1. Requests stored in a request queue by v1 keep their old unique keys, so adding the same URL again in v2 can create a duplicate request. To deduplicate new requests case-insensitively, pass an explicit `unique_key`. An explicit key isn't normalized, so build it from the lowercased URL with `Request.from_url(url.lower()).unique_key`. With `enqueue_links`, set `unique_key` this way in its `transform_request_function`, and leave `url` as it is, so the crawler still fetches the original casing.

## Request loaders

### `check_readiness` replaces `is_empty` and `is_finished`

`RequestLoader` and `RequestManager` no longer have `is_empty` and `is_finished`. A single `check_readiness` method replaces them and returns one of four statuses from `crawlee.request_loaders`:

- `ReadyStatus`: the next `fetch_next_request` call is expected to return a request.
- `WaitingStatus`: nothing can be fetched right now, but the source isn't done. Requests are in progress, are being added in the background, or are held back until `ready_at`.
- `StalledStatus`: the source holds requests it can't make progress on, as explained in `reason`. `ThrottlingRequestManager` reports it, and `RequestManagerTandem` passes it on from the manager it wraps.
- `FinishedStatus`: every request has been handled.

Each of these classes also has a `status` attribute set to `'ready'`, `'waiting'`, `'stalled'` or `'finished'`, so a check doesn't need an import.

The change covers `RequestQueue`, `RequestList`, `SitemapRequestLoader`, `RequestManagerTandem` and `ThrottlingRequestManager`. Storage backends keep `is_empty` and `is_finished`.

**Before (v1):**

```python
from crawlee.storages import RequestQueue


async def main() -> None:
    rq = await RequestQueue.open()

    has_requests = not await rq.is_empty()
    done = await rq.is_finished()
```

**Now (v2):**

```python
from crawlee.storages import RequestQueue


async def main() -> None:
    rq = await RequestQueue.open()

    readiness = await rq.check_readiness()
    has_requests = readiness.status == 'ready'
    done = readiness.status == 'finished'
```

A `None` from `fetch_next_request` no longer means the loader is finished. It only means nothing is pending right now. `RequestManagerTandem` now moves a request from its loader only when the loader is ready, so a `SitemapRequestLoader` that's still loading sitemaps no longer holds up the requests already in the manager.

### A named `RequestList` persists its requests

A `RequestList` with a `name` and no `persist_requests_key` now also persists its requests under `CRAWLEE_REQUEST_LIST_REQUESTS_{name}`, the same as Crawlee JS. On a restart with `purge_on_start=False`, it reads the requests from that record and not from the `requests` iterator, so the restored progress matches the list it was saved for.

To persist the requests, the list reads the whole iterator on first use and keeps the requests in memory. A named list with an endless or very large iterator therefore no longer works. To keep the `name` and read the iterator lazily, pass `persist_requests_key=''`.

The requests record is a gzipped JSON array of the requests, the same as in Crawlee JS. A record that v1 stored under an explicit `persist_requests_key` as a JSON object is still read.

### A `RequestList` that fails to load stays failed

If the first use of a `RequestList` fails or is cancelled while it reads the source to persist the requests or to skip to a restored position, every later call raises `RuntimeError` and the list persists no requests. To try again, create a new list. A failure before the list reads the source, such as a storage error, lets the next call load again. In v1, later calls went on as if the load had succeeded and served whatever the source had left.

A position past the end of the list, such as a restored one after the source got shorter, raises `RuntimeError` too. In v1, a position saved at the end of the list restored without an error.

### `RequestList` serves each unique key once

A `RequestList` serves only the first request with a given unique key, and its counts include each unique key once. In v1, it served every duplicate. To serve a URL each time it appears in the list, pass `keep_duplicate_urls=True`, which prefixes the unique key of each URL given as a string with its position among the requests the list serves. A `Request` keeps its own unique key, so give such requests distinct unique keys yourself.

A list without a `persist_requests_key`, which reads its source lazily, now keeps the unique keys it has read in memory. With `keep_duplicate_urls`, it keeps none for URL strings. An endless source that repeats URL strings needs the option. Without it, the list never serves the last new URL of such a source, since it reads one request ahead, and a fetch waits forever.

A position that v1 persisted for a list with a duplicate at or before it no longer fits the list, so restoring it raises `RuntimeError`.

Turning `keep_duplicate_urls` on or off changes the unique keys, so it needs a fresh persisted state and requests record. A requests record keeps the unique keys it was saved with. Without one, a saved position no longer fits the list, so restoring it raises `RuntimeError`, or drops the requests in progress if the position is at the end of the list.

`mark_request_as_handled` raises `ValueError` for a request that isn't in progress. In v1, it raised `KeyError`, also for the second of two duplicates in progress at the same time.

### Request counts

`RequestLoader` has a new `get_pending_count` method, which returns the number of requests that haven't been handled yet. `RequestList` without a `persist_requests_key` reads its source lazily, so like `get_total_count`, its `get_pending_count` leaves out the requests it hasn't fetched yet.

`RequestManagerTandem.get_total_count` no longer counts a request twice once it moves from the loader to the manager. In v1, it added up the totals of both, so the crawler's status message showed too many pages in total.

### Custom request loaders and managers

A custom request loader or manager implements new abstract methods:

- `check_readiness` replaces `is_empty` and `is_finished`. Return `ReadyStatus` as soon as a request can be fetched, before checking anything else, since the crawler calls the method often. Never return `FinishedStatus` while requests are still pending or in progress. A loader doesn't return `StalledStatus`.
- `get_pending_count` returns the number of requests that haven't been handled yet.
- `record_pacing_signal`, on a request manager only. It's a regular method, not a coroutine. Return `False` if the manager doesn't pace requests or doesn't handle the signal's `reason`, and forward every signal if it wraps another manager. For what the signals are, see [Pacing signals replace the delay methods](#pacing-signals-replace-the-delay-methods).

A request manager that wraps another one also forwards the new `set_expected_request_processing_time` and `extend_request_processing_time` methods, which do nothing by default. Otherwise, the crawler's lock time and `context.extend_timeout()` don't reach the wrapped queue.

`RequestManager.add_requests` takes a new `max_new_requests` argument and returns an `AddRequestsResult`. A manager that overrides it adds at most `max_new_requests` requests that it doesn't hold yet and returns the rest in `requests_over_limit`. The crawler always passes the argument, as `None` when no limit applies. A manager that wraps another one passes it on.

### `RequestQueue.purge` raises when the storage backend can't purge

In v1, `RequestQueue.purge()` worked around a storage backend that didn't support purging. It dropped an unnamed queue and opened the default queue in its place, and it skipped a named queue with a warning. In v2, it raises the backend's `NotImplementedError`, the same as Crawlee JS. The Apify platform's storage backend doesn't support purging, so on the platform, call `drop()` or open a new queue instead.

### `RequestQueue.add_requests` reports a failed batch

`RequestQueue.add_requests()` adds the first batch before it returns and the rest in the background. With `wait_for_all_requests_to_be_added=True`, it now raises the error of the first background batch that fails, and the batches after it aren't added. In v1, it logged a warning and returned normally. A batch error that comes after the wait timed out or was cancelled is logged as an error. In v1, an error that the storage backend raised for the cancel came out of `add_requests()`, even in place of the caller's `CancelledError`. Without the wait, a batch that fails in the background is logged as an error, and the batches after it are still added. In v1, the first failed batch stopped the rest. `crawler.add_requests()` passes these options to the queue, so it behaves the same. With `max_requests_per_crawl`, it always waits for every batch, and so does `crawler.run()` for the requests passed to it.

### `RequestQueue.add_requests` rejects a `batch_size` below 1

`RequestQueue.add_requests()` raises a `ValueError` for a `batch_size` below 1 before it adds any request. In v1, a `batch_size` of 0 added no request, and a negative one left out the last requests. `crawler.add_requests()` passes `batch_size` to the queue, so it raises too.

### `RequestQueue.add_requests` no longer retries unprocessed requests

`RequestQueue.add_requests()` and `RequestQueue.add_request()` no longer try again the requests that the storage backend didn't process. They log a warning for them. `SqlStorageBackend` and `RedisStorageBackend` try the requests that failed with a transient error again up to 5 times, waiting 1 second before the first retry, 2 seconds before the second, and so on. In v1, `RequestQueue.add_requests()` retried them up to 5 times and waited `wait_time_between_batches` times the number of the attempt, so `crawler.add_requests()`, which passes no pause by default, retried at once. A custom request queue backend that can fail for a moment, such as over the network, should try the requests again itself.

### `RequestQueue` doesn't send known requests again

`RequestQueue` remembers up to a million requests that it added, reclaimed or marked as handled. Adding one of them again doesn't call the storage backend, unless the request isn't handled yet and `forefront=True` has to move it to the front. In v1, every add went to the storage backend.

When several clients share a queue, a client doesn't notice that another one purged or dropped it, so adding a request it already knows can have no effect. After you purge or drop a shared queue, restart its other clients. For a request that another client handled, the result of an add can also say `was_already_handled=False`.

### `SitemapRequestLoader` and requests in progress

`SitemapRequestLoader.mark_request_as_handled` now raises a `ValueError` for a request that the loader isn't processing, such as one it never returned or one that's already handled. Crawlee JS raises in the same case. In v1, such a call did nothing.

`SitemapRequestLoader.fetch_next_request` skips a URL while its request is still in progress, for example when another sitemap lists it too. In v1, it returned a request for the URL again, and `get_total_count` counted the URL twice.

### Sitemap fetch retries and timeout

`SitemapRequestLoader` now fetches a sitemap that keeps failing up to 4 times instead of 3. Its new `sitemap_retries` option, 3 by default, counts the retries after the first attempt, as in Crawlee JS. To keep 3 attempts, pass `sitemap_retries=2`.

The new `sitemap_timeout`, 30 seconds by default, bounds each attempt to fetch a sitemap, including reading its whole body. The loader stops reading while its buffer is full, so a large sitemap whose URLs the crawler takes slowly can run out of time. The loader then fetches it again, skipping the URLs it already took, and skips the rest of the sitemap once the attempts run out. `CurlImpersonateHttpClient` keeps receiving the body into memory while the loader waits, so with it, a sitemap runs out of time only when the server doesn't send all of it within `sitemap_timeout`. In v1, only `ImpitHttpClient` bounded the whole body of a sitemap, with the same 30 seconds. To read such sitemaps, raise `sitemap_timeout` or pass `None`.

## `ThrottlingRequestManager`

### Pacing signals replace the delay methods

`RequestManager` has a new abstract method, `record_pacing_signal`. The crawler reports HTTP 429 responses and robots.txt `Crawl-delay` directives through it, so a `ThrottlingRequestManager` now receives them wherever it sits, including inside a `RequestManagerTandem`. In v1, the crawler reached the throttler only when it was passed directly.

`ThrottlingRequestManager.record_domain_delay` and `set_crawl_delay` are replaced by `record_pacing_signal`, which takes a `RateLimitedSignal` or a `MinIntervalSignal`. `is_throttled` and `record_success` are removed without a replacement. The manager resets the backoff on its own once a domain stops rate-limiting. A domain's crawl-delay now follows the longest `MinIntervalSignal` it gets. In v1, `set_crawl_delay` kept the first value and ignored later ones. The crawler caps a robots.txt `Crawl-delay` at one day. In v1, the throttler honored a longer one. For details, see [Pacing signals](../concepts/request-loaders#pacing-signals).

**Before (v1):**

```python
from datetime import timedelta

from crawlee.request_loaders import ThrottlingRequestManager
from crawlee.storages import RequestQueue


async def main() -> None:
    throttler = ThrottlingRequestManager(
        await RequestQueue.open(),
        domains=['example.com'],
        request_manager_opener=RequestQueue.open,
    )

    url = 'https://example.com/products'
    throttler.record_domain_delay(url, retry_after=timedelta(seconds=30))
    throttler.set_crawl_delay(url, 5)
```

**Now (v2):**

```python
from datetime import timedelta

from crawlee.request_loaders import (
    MinIntervalSignal,
    RateLimitedSignal,
    ThrottlingRequestManager,
)
from crawlee.storages import RequestQueue


async def main() -> None:
    throttler = ThrottlingRequestManager(
        await RequestQueue.open(),
        domains=['example.com'],
        request_manager_opener=RequestQueue.open,
    )

    url = 'https://example.com/products'
    throttler.record_pacing_signal(RateLimitedSignal(url, wait=timedelta(seconds=30)))
    throttler.record_pacing_signal(
        MinIntervalSignal(url, interval=timedelta(seconds=5), scope='hostname'),
    )
```

### Stalls are reported as `StalledStatus`

`ThrottlingRequestManager.get_stall_reason` is removed, since the manager reports a stall from `check_readiness` as `StalledStatus`. Unlike `get_stall_reason`, the manager reports a stall only while no request outside the stalled domains is in progress or still being added, since such a request may still add work.

The crawler now reads a stall from the status, so it also sees a `ThrottlingRequestManager` wrapped in a `RequestManagerTandem`. Such a crawl now ends with `PersistentRateLimitError` once a domain stalls, as it already did with a `ThrottlingRequestManager` passed directly. In v1, the crawler didn't detect the stall.

### `RequestThrottledError` starts a backoff

A `RequestThrottledError` you raise yourself now starts the domain's backoff and defers the request, if the request manager paces its domain. In v1, the request was deferred only while a `ThrottlingRequestManager` passed directly to the crawler held its domain back, after a 429, a robots.txt `Crawl-delay` or a `record_domain_delay` call. Otherwise, the error was an ordinary one. A deferred request never fails, so raise the error only when the server has refused the request. In `AdaptivePlaywrightCrawler`, such an error from the static run defers the request the same way, instead of falling back to the browser.

In `AdaptivePlaywrightCrawler`, when the static sub crawler follows a redirect outside the request's `enqueue_strategy` (`ContextPipelineInterruptedError`), the request is now marked as handled without falling back to the browser sub crawler, matching Crawlee JS v4. In v1, it fell back to the browser. Use the new `should_propagate_error` option to opt specific static errors out of browser fallback as well.

### `base_delay` and `max_delay` must be positive

`ThrottlingRequestManager` now raises a `ValueError` for a `base_delay` or `max_delay` that isn't positive, so a zero `base_delay` no longer works as a way to honor only `Retry-After`.

### `inner` is optional

The `inner` argument of `ThrottlingRequestManager` is now optional, the same as in Crawlee JS. Without it, `request_manager_opener` opens the default store on first use, such as the default request queue for `RequestQueue.open`. Until then, and again after `drop()`, the `inner` property returns `None`, so its type is now `TRequestManager | None`. If you pass `inner`, the property returns it as before.

Every throttler without `inner` opens the process-wide default request queue. Crawlers with such a throttler share that queue and crawl each other's requests. So does the first crawler created in the process if it has no `request_manager`. Every later crawler without one opens a queue of its own, as described in [Only the first crawler uses the default request queue](#only-the-first-crawler-uses-the-default-request-queue). To keep crawlers apart, pass `inner`. Each throttler opens its per-domain queues under the alias `throttled-{id}-{domain}`, with the domain in its punycode form and both parts percent-encoded, where `{id}` is its new `id` argument or a per-process counter, so throttlers that list the same domain no longer share its queue. v2 doesn't open the `throttled-{domain}` queues that a v1 run left, so their requests are neither crawled nor purged. To keep them, add them to the new per-domain queues, or crawl them with a v1 run first.

## Events

### One event manager per process

The whole process shares a single event manager. The `event_manager` argument is removed from `BasicCrawler` and its subclasses, from `SessionPool` and from `ServiceLocator`. In v1, a crawler could get an event manager of its own, but statistics, storages and autoscaling kept listening to the global one. To use a custom event manager, register it with `service_locator.set_event_manager()` before anything uses the event manager.

**Before (v1):**

```python
from datetime import timedelta

from crawlee.crawlers import ParselCrawler
from crawlee.events import LocalEventManager

event_manager = LocalEventManager(persist_state_interval=timedelta(seconds=30))
crawler = ParselCrawler(event_manager=event_manager)
```

**Now (v2):**

```python
from datetime import timedelta

from crawlee import service_locator
from crawlee.crawlers import ParselCrawler
from crawlee.events import LocalEventManager

event_manager = LocalEventManager(persist_state_interval=timedelta(seconds=30))
service_locator.set_event_manager(event_manager)
crawler = ParselCrawler()
```

### The event manager starts on first use

The event manager starts by itself on the first `on()` call in a running event loop, and keeps running until the event loop shuts down. `emit()` never starts it. In v1, it ran only while a crawler or your own `async with` block held it, so a request queue, a `RequestList` or a `use_state` dictionary used outside of them didn't save its state. Note that:

- A crawler no longer enters the event manager. It emits a `PERSIST_STATE` event and a terminal `STATUS_MESSAGE` event at the end of every run, and waits for the listeners those events invoke, up to the `close_timeout` of the event manager.
- Listeners stay registered until `off()` removes them or the event loop shuts down. In v1, all of them were removed when the event manager stopped.
- A `use_state` dictionary keeps listening until the event loop shuts down, or until its `SqlStorageBackend` or `RedisStorageBackend` is closed, such as one used with `async with`. Closing the backend saves the dictionary one last time.
- The event manager runs in one event loop at a time, and using it from another one while it runs raises a `RuntimeError`. That goes for anything that listens to events, such as a crawler, a request queue on the file system or a `use_state` dictionary. Run them in one event loop or in separate processes, not in threads with their own event loops.
- The event manager stops when its event loop cancels the remaining tasks on shutdown, as `asyncio.run()` does. Cancelling all tasks of an event loop that keeps running stops it the same way, for the rest of that loop. It emits no more periodic events there, and `on()` in that loop registers nothing and logs a warning.
- An event loop driven by `loop.run_until_complete()` that never shuts down leaves the tasks of the event manager pending. No final `PERSIST_STATE` event comes, and Python logs `Task was destroyed but it is pending!` for them at exit.
- A process killed by a signal that `asyncio.run()` doesn't handle, such as `SIGTERM`, gets no final `PERSIST_STATE` event either.

Other changes:

- The first `PERSIST_STATE` event comes one `persist_state_interval` after the event manager starts, where v1 emitted one right away.
- The `LocalEventManager` emits `SYSTEM_INFO` events only while something listens to them.
- `emit()` returns the tasks of the listeners it starts.
- A stop waits for the listeners in two rounds, each limited by `close_timeout`, so it can take up to twice as long.

### Entering the event manager takes over its lifecycle

Entering the event manager with `async with` takes over its lifecycle, also when it already started by itself, so it stops when the block exits. After the exit, the next `on()` starts it again. Entering it again while someone has entered it raises a `RuntimeError`, where v1 counted the entries.

### Custom event managers and `supports_lazy_start`

A custom event manager that has to await something to start, such as a connection, sets the `supports_lazy_start` class attribute to `False`. Whoever enters it with `async with` owns it, and calling `on()` while nobody has entered it raises a `RuntimeError`. A crawler no longer enters the event manager, so enter such a manager yourself around every `run()`. A subclass that starts its work in `__aenter__()` doesn't get that work on a lazy start, so it needs `supports_lazy_start = False` too.

### `Event` is a `StrEnum`

`Event` now subclasses `enum.StrEnum`. Calling `str()` on a member or formatting it in an f-string returns its value, for example `'systemInfo'`. In v1, `str()` returned `'Event.SYSTEM_INFO'`, and so did an f-string on Python 3.11 and newer. Comparisons with plain strings work the same way as in v1.

## Statistics and persisted state

### Persistence is on by default

`Statistics`, `SessionPool`, `DefaultRenderingTypePredictor` and `SitemapRequestLoader` now persist their state by default, the same as Crawlee JS. In v1, they persisted only with `persistence_enabled=True`, and `SitemapRequestLoader` only with a `persist_state_key`.

The session pool and the predictor that a crawler creates persist to the crawler's key-value store, like its default statistics. The default statistics of `AdaptivePlaywrightCrawler` now persist there too. Instances you create yourself use the default key-value store of the services active when you create them. Created at the top level of a script, that's the global storage backend, even when the crawler has a storage backend of its own. When such an instance first loads its state, it retrieves the storage backend, configuration and event manager of those services, so setting any of them afterwards raises `ServiceConflictError`. A `Statistics`, `SessionPool` or `DefaultRenderingTypePredictor` loads its state when it's entered, and a `SitemapRequestLoader` right after it's created, so set these services before that. `SitemapRequestLoader` stores its state under `CRAWLEE_SITEMAP_REQUEST_LOADER_STATE` unless you pass a `persist_state_key`, which no longer accepts `None`. Loaders without their own key share it, so a loader created after another one in the same process has saved its state resumes that state instead of loading its own sitemaps. Give each loader its own `persist_state_key`.

To keep the v1 behavior, pass `persistence_enabled=False` to the instances you create. A crawler has no option to turn off persistence of the objects it creates, so pass your own instead. As described in [Crawlers manage only what they create](#crawlers-manage-only-what-they-create), enter a session pool or a predictor with `async with` before the run, but not the statistics, which the crawler enters itself.

**Before (v1):**

```python
from crawlee.crawlers import ParselCrawler


async def main() -> None:
    crawler = ParselCrawler()
    await crawler.run(['https://crawlee.dev/'])
```

**Now (v2):**

```python
from crawlee.crawlers import ParselCrawler
from crawlee.sessions import SessionPool


async def main() -> None:
    # highlight-next-line
    session_pool = SessionPool(persistence_enabled=False)
    crawler = ParselCrawler(session_pool=session_pool)

    async with session_pool:
        await crawler.run(['https://crawlee.dev/'])
```

### Internal key-value store records are renamed

Crawlee keeps its internal state in the default key-value store. These records now use the `CRAWLEE_` prefix and upper snake case, the same keys as in Crawlee JS:

| Record | v1 key | v2 key |
| --- | --- | --- |
| Crawler statistics | `__CRAWLER_STATISTICS_{id}` | `CRAWLEE_CRAWLER_STATISTICS_{id}` |
| Session pool | `CRAWLEE_SESSION_POOL_STATE` | `CRAWLEE_SESSION_POOL_STATE_{id}` |
| Request list progress | `SDK_REQUEST_LIST_STATE-{name}` | `CRAWLEE_REQUEST_LIST_STATE_{name}` |
| Rendering type predictor | `rendering-type-predictor-state` | `CRAWLEE_RENDERING_TYPE_PREDICTOR_STATE_{id}` |
| File system request queue state | `__RQ_STATE_{id}` | `CRAWLEE_REQUEST_QUEUE_STATE_{id}` |
| `PydanticAiSelectorExtractor` selector cache | `AI-SELECTORS` | `CRAWLEE_AI_SELECTORS` |

`SessionPool` has a new `id` argument for its key. Without it, the pool gets the next value of a per-process counter, such as `'0'`. The counter counts only the pools created without an `id`. The session pool a crawler creates gets the `id` you pass to the crawler. Without one, it takes the next counter value, so pass an `id` to a pool you persist. `DefaultRenderingTypePredictor` has a new `id` argument too, and the predictor that `AdaptivePlaywrightCrawler` builds gets the `id` you pass to the crawler. A `persist_state_key` you pass explicitly is used as it is.

v2 doesn't read the v1 keys. If you resume a v1 run with `purge_on_start=False`, these components start from an empty state. To keep a record, copy it to the new key before the first v2 run.

### Resetting statistics and the session pool

`Statistics.reset()` is now synchronous and resets only the in-memory statistics, the same as Crawlee JS. In v1, it also cleared the persisted record. To clear the record too, call the new `reset_store()` once the statistics are exited.

`SessionPool.reset_store()` now clears only the persisted record, and the new `SessionPool.reset()` discards the sessions in memory. In v1, `reset_store()` discarded them too, so call `reset()` as well to keep that. While the statistics or the pool are active with persistence enabled, `reset_store()` raises a `RuntimeError`, since the next persist would write the record straight back.

Entering `Statistics` or `SessionPool` again keeps their in-memory state. In v1, with persistence disabled, every entry started from the defaults. To start from the defaults, call `reset()` before entering.

**Before (v1):**

```python
from crawlee.statistics import Statistics


async def main() -> None:
    statistics = Statistics.with_default_state(persistence_enabled=True)

    async with statistics:
        ...

    # highlight-next-line
    await statistics.reset()
```

**Now (v2):**

```python
from crawlee.statistics import Statistics


async def main() -> None:
    statistics = Statistics.with_default_state()

    async with statistics:
        ...

    # highlight-start
    statistics.reset()
    await statistics.reset_store()
    # highlight-end
```

### State is saved only when it has changed

A component, such as the session pool, a `RequestList` or a `use_state` dictionary, now saves its state on a `PERSIST_STATE` event only if the state has changed since it was last saved or loaded. On exit, on a direct `persist_state()` call and in `KeyValueStore.persist_autosaved_values()`, it still saves the state every time. `Statistics` saves on every event, since its record includes the time of the save. In v1, every `PERSIST_STATE` event saved the state.

### `*finished*` request statistics are renamed to `*succeeded*`

The request statistics that count successful requests are renamed, the same as in Crawlee JS:

| v1 | v2 |
| --- | --- |
| `requests_finished` | `requests_succeeded` |
| `requests_finished_per_minute` | `requests_succeeded_per_minute` |
| `request_avg_finished_duration` | `request_avg_succeeded_duration` |
| `request_total_finished_duration` | `request_total_succeeded_duration` |

The renames apply to `StatisticsState` and `FinalStatistics`. The `Statistics.record_request_processing_finish()` method is renamed to `record_request_processing_success()`. In the persisted statistics, the keys `requestsFinished`, `requestsFinishedPerMinute`, `requestAvgFinishedDurationMillis` and `requestTotalFinishedDurationMillis` become `requestsSucceeded`, `requestsSucceededPerMinute`, `requestAvgSucceededDurationMillis` and `requestTotalSucceededDurationMillis`. A persisted state with the v1 keys `requestsFinished` and `requestTotalFinishedDurationMillis`, such as one under an explicit `persist_state_key`, still loads into the renamed fields.

The per-minute rates of `StatisticsState`, `requests_succeeded_per_minute` and `requests_failed_per_minute`, are now computed from the request counts and the crawler runtime, the same as in `FinalStatistics`. In v1, they were never updated and stayed 0, also in the persisted statistics. They're read-only properties now.

### `StatisticsState.crawler_runtime` is read-only

`StatisticsState.crawler_runtime` is computed from the runtime accumulated by previous runs and the start timestamp of the run in progress. In v1, assigning to it only emitted a `DeprecationWarning` and the value was ignored. In v2, the property has no setter, so an assignment raises `AttributeError`. Remove any such assignments.

`StatisticsState.crawler_runtime_for_serialization` is removed, and the persisted `crawlerRuntimeMillis` value is a number of milliseconds instead of an ISO 8601 duration string. Read the runtime from the `crawler_runtime` property instead. Statistics persisted by v1 are still restored.

### A failed request is counted before the failed request handler runs

The crawler now counts a request as failed in its statistics before the `failed_request_handler` runs. In v1, it counted the failure after the handler, so a handler that raised left it uncounted.

### `persistence_enabled` no longer accepts `'explicit_only'`

`persistence_enabled` of `Statistics` no longer accepts `'explicit_only'`. Pass `True` or `False`. The value isn't validated, so `'explicit_only'` now acts as `True` and saves the statistics on every `PERSIST_STATE` event and on exit. In v1, it restored them but never saved them.

## Autoscaling

### Concurrency is managed by `ConcurrencySystem`

Concurrency scaling moved from `AutoscaledPool`, and load monitoring from `Snapshotter` and `SystemStatus`, to the new `ConcurrencySystem`. A crawler builds a default system from its `concurrency_settings` for each run, so a crawler configured through `concurrency_settings` works as before. To cap the combined concurrency of several crawlers, pass one shared `ConcurrencySystem` to all of them through the new `concurrency_system` option. Enter the system with `async with` before you run the crawlers, or `run()` raises a `RuntimeError`. A crawler that gets both `concurrency_system` and `concurrency_settings` raises a `ValueError`.

### `crawlee.autoscaling` replaces `crawlee._autoscaling`

The autoscaling classes now live in the public `crawlee.autoscaling` package, which replaces the private `crawlee._autoscaling`. Import `AutoscaledPool`, `ConcurrencySystem`, `IConcurrencySystem`, `ThroughputConcurrencySystem`, `ConcurrencyConsumer`, `SystemInfo` and `LoadRatioInfo` from there, along with the new load signal API: the `ILoadSignal` protocol, the built-in signals (`MemoryLoadSignal`, `EventLoopLoadSignal`, `CpuLoadSignal`, `StorageBackendLoadSignal`) and their options, `LoadSignalsOptions`, `SnapshotStore`, `LoadSnapshot` and `LoadSignalStartContext`. `Snapshotter` and `SystemStatus` stay internal.

### `AutoscaledPool` only runs the task loop

If you create an `AutoscaledPool` yourself, note that:

- `system_status` and `concurrency_settings` are replaced by `concurrency_system`, which has to be active when the pool runs, and `consumer`, which identifies the pool to the system.
- `run_task_function` receives the id the task is booked under.
- A `CancelledError` that `run_task_function`, `is_task_ready_function` or `is_finished_function` raises while nothing cancels the pool, such as by awaiting a future that something else cancelled, ends the run, and `run()` raises a `RuntimeError`. In v1, such an error from `run_task_function` skipped the task and the pool went on. One from `is_task_ready_function` or `is_finished_function` ended the run as finished.
- `current_concurrency` comes from the concurrency system, so a shared system may count the tasks of other pools too. The pool's own tasks are counted by the new `own_concurrency`.
- `is_finished_function` is called only when no new task can start and none of the pool's own tasks are in flight, and never while the pool is paused. In v1, it was called on every loop iteration, so a paused pool could finish. A pool whose `is_task_ready_function` keeps resolving to `True` doesn't finish, so make it resolve to `False` once the work runs out.
- The `cpu_overload_threshold`, `memory_overload_threshold`, `event_loop_overload_threshold` and `client_overload_threshold` options of `SystemStatus` are now the `overloaded_ratio` of the matching signal options in the `load_signals` option of the `ConcurrencySystem`, such as `CpuLoadSignalOptions`, or `StorageBackendLoadSignalOptions` for `client_overload_threshold`. The `max_snapshot_age` of `SystemStatus` is now the `current_history` of the `ConcurrencySystem`. For details, see [Load signals](../concepts/scaling-crawlers#load-signals).
- `SystemStatus.get_current_system_info()` is now `ConcurrencySystem.get_current_status()`. `get_historical_system_info()` has no replacement.
- Instead of `Snapshotter.from_config(config)`, pass `configuration=config` to the `ConcurrencySystem`. The signals read their limits from the `Configuration` only, so the `max_used_cpu_ratio`, `max_used_memory_ratio`, `max_event_loop_delay` and `max_client_errors` arguments of `Snapshotter` are replaced by the `Configuration` fields of the same names, and `max_memory_size` by `memory_mbytes` or `available_memory_ratio`.
- The private scaling constants of `AutoscaledPool`, such as `_AUTOSCALE_INTERVAL` and `_DESIRED_CONCURRENCY_RATIO`, are now the `autoscale_interval`, `logging_interval`, `desired_concurrency_ratio`, `scale_up_step_ratio` and `scale_down_step_ratio` options of the `ConcurrencySystem`.
- A cancellation while `run()` waits for the tasks in progress cancels all of them, and `run()` raises it once they finish. An error of the run itself still takes precedence. In v1, each such cancellation cancelled one task, and after `abort()`, `run()` swallowed it and returned.
- `pause()` is a coroutine that returns once the pool's tasks in progress finish. With the new `timeout` option, it raises `TimeoutError` if they take longer, and the pool stays paused. Await it, since a call without `await` doesn't pause the pool.
- `abort()` on a pool that isn't running does nothing. In v1, it raised a `RuntimeError`.

**Before (v1):**

```python
from crawlee import ConcurrencySettings
from crawlee._autoscaling import AutoscaledPool, Snapshotter, SystemStatus


async def run_task() -> None: ...


async def is_task_ready() -> bool: ...


async def is_finished() -> bool: ...


async def main() -> None:
    async with Snapshotter.from_config() as snapshotter:
        pool = AutoscaledPool(
            system_status=SystemStatus(snapshotter),
            concurrency_settings=ConcurrencySettings(max_concurrency=10),
            run_task_function=run_task,
            is_task_ready_function=is_task_ready,
            is_finished_function=is_finished,
        )
        await pool.run()
```

**Now (v2):**

```python
from crawlee import ConcurrencySettings
from crawlee.autoscaling import AutoscaledPool, ConcurrencyConsumer, ConcurrencySystem


# highlight-next-line
async def run_task(task_id: str) -> None: ...


async def is_task_ready() -> bool: ...


async def is_finished() -> bool: ...


async def main() -> None:
    settings = ConcurrencySettings(max_concurrency=10)

    async with ConcurrencySystem(settings) as concurrency_system:
        pool = AutoscaledPool(
            concurrency_system=concurrency_system,
            consumer=ConcurrencyConsumer(id='my-pool'),
            run_task_function=run_task,
            is_task_ready_function=is_task_ready,
            is_finished_function=is_finished,
        )
        await pool.run()
```

### `max_tasks_per_minute` counts the last minute

`ConcurrencySettings.max_tasks_per_minute` now caps the tasks started over the last 60 seconds, the same as Crawlee JS. In v1, the pool spaced task starts evenly, `60 / max_tasks_per_minute` seconds apart. In v2, tasks start as fast as the concurrency allows until the cap is reached. The next ones wait until the oldest starts age out of the window. The rate over a minute stays the same, but tasks start in bursts. For details, see [Max tasks per minute](../concepts/scaling-crawlers#max-tasks-per-minute).

The value has to be a whole number of at least 1, or infinity, which is the default. A fractional value, such as `0.5` or `7.5`, now raises `ValueError`. A rate below one task per minute isn't supported.

### `SystemInfo.client_info` is renamed

`SystemInfo.client_info` is renamed to `storage_backend_info`, after the `StorageBackendLoadSignal` that reports it. The new `load_signal_info` holds the verdicts of custom load signals by name. For how to configure the signals or add your own, see [Load signals](../concepts/scaling-crawlers#load-signals).

### `max_client_errors` defaults to 3

`Configuration.max_client_errors` now defaults to 3, the same as Crawlee JS. A snapshot of the storage backend counts as overloaded only once its rate-limit errors grow by more than 3 between two snapshots, which are taken a second apart by default. In v1, the limit was 1. The change affects only a storage backend that reports rate-limit errors through `get_rate_limit_errors`, which none of the built-in ones do. To keep the old limit, pass `max_client_errors=1` to `Configuration`, or set the `CRAWLEE_MAX_CLIENT_ERRORS` environment variable to `1`.

## Logs changed

If you configure loggers by name or match log messages, update them for the following changes.

### Logger names

The autoscaling loggers moved together with the package. `crawlee._autoscaling.autoscaled_pool` is now `crawlee.autoscaling._autoscaled_pool`. The memory warnings of `crawlee._autoscaling.snapshotter` now come from `crawlee.autoscaling._memory_load_signal`. The state log now comes from the new `crawlee.autoscaling._concurrency_system` logger. To configure all of them at once, use the `crawlee.autoscaling` logger. It doesn't cover the autoscaled pool of a crawler, which logs under the crawler's logger.

The storage backend loggers moved with their package, from `crawlee.storage_clients` to `crawlee.storage_backends`, for example `crawlee.storage_backends._file_system._request_queue_backend`.

Every crawler logs to a logger named after its class under `crawlee.crawlers`, such as `crawlee.crawlers.BasicCrawler`, `crawlee.crawlers.ParselCrawler` or `crawlee.crawlers.PlaywrightCrawler`. In v1, most HTTP crawlers, such as `ParselCrawler` or `FileDownloadCrawler`, logged to a logger named only after the class (`ParselCrawler`), outside the `crawlee` hierarchy. `PlaywrightCrawler`, `StagehandCrawler` and `PydanticAiCrawler` logged to the name of their module, such as `crawlee.crawlers._playwright._playwright_crawler`, and `BasicCrawler` and `AdaptivePlaywrightCrawler` logged to `crawlee.crawlers._basic._basic_crawler`. The sub crawlers of `AdaptivePlaywrightCrawler` log to its `static` and `playwright` children, `crawlee.crawlers.AdaptivePlaywrightCrawler.static` and `crawlee.crawlers.AdaptivePlaywrightCrawler.playwright`, instead of `Subcrawler_static` and `Subcrawler_playwright`. The periodic statistics of `AdaptivePlaywrightCrawler` log to its logger too, instead of `crawlee.statistics._statistics`. `context.log` is the crawler's logger, so the messages of your request handlers move with it.

The autoscaled pool of a crawler logs to the `autoscaled_pool` child of the crawler's logger, for example `crawlee.crawlers.ParselCrawler.autoscaled_pool`. A standalone `AutoscaledPool` logs to `crawlee.autoscaling._autoscaled_pool` unless you pass it a `logger`.

When the wait for the `PERSIST_STATE` listeners at the end of a run is cancelled, the warning `Asyncio wait was cancelled; canceling unfinished tasks.` comes from the crawler's logger, and so does `Waiting timeout reached; canceling unfinished tasks.` when that wait reaches the `close_timeout` of the event manager. In v1, both came from `crawlee.events._event_manager`, which ran that wait when the crawler exited the event manager.

### Custom crawler logger

The private `_logger` argument of the crawlers is replaced by a public `logger` argument. The crawler logs to it, and so do the periodic statistics when the crawler creates its default `Statistics`. Its autoscaled pool logs to the `autoscaled_pool` child of that logger.

**Before (v1):**

```python
import logging

from crawlee.crawlers import ParselCrawler

crawler = ParselCrawler(_logger=logging.getLogger('my_crawler'))
```

**Now (v2):**

```python
import logging

from crawlee.crawlers import ParselCrawler

crawler = ParselCrawler(logger=logging.getLogger('my_crawler'))
```

### `NullHandler` on the `crawlee` logger

The `crawlee` logger has a `logging.NullHandler`. If neither a crawler nor your own code configures logging, for example when you create the crawler with `configure_logging=False` or use only the storages, Python doesn't print Crawlee's warnings and errors to stderr through `logging.lastResort` anymore. Configure logging in your application, for example with `logging.basicConfig()`, to see them.

### Log levels

The periodic log of the autoscaling state and the `Waiting for remaining tasks to finish` message are now logged at DEBUG instead of INFO. The crawler's status message at INFO still reports the desired concurrency. To read the concurrency values in code, use `crawler.concurrency_system`, which is `None` until the first run unless you pass your own.

### Log messages

In v1, the autoscaling state log listed raw ratios for every resource. In v2, it names only the overloaded resources, with the share of time each spent over its threshold and its limit:

```text
current concurrency 3, desired 5, overloaded: cpu 58% of the time (limit 40%)
```

When no resource is overloaded, the log ends with `system idle`.

The INFO messages the crawler logs after `stop()` is called or `max_requests_per_crawl` is reached have new wording.

**Before (v1):**

```text
No new requests are allowed because crawler `stop` method was called. Ongoing requests will be allowed to complete.
The crawler will finish any remaining ongoing requests and shut down.
```

**Now (v2):**

```text
No new requests are allowed because the `stop()` method has been called. Ongoing requests will be allowed to complete.
The crawler has finished all the remaining ongoing requests and will shut down now.
```

The crawler logs the first message at most once per run, the next time it looks for a new request after the stop. It logs the second one once the ongoing requests have finished, where v1 logged it right after the stop. In `Crawler.stop() was called with following reason: ...`, the trailing periods and spaces of the reason are dropped, so the message ends with a single period. In v1, it ended with `..` for the default reason and with `. .` for the `max_requests_per_crawl` one.

When `max_requests_per_crawl` leaves no room for a request that's being added, the crawler logs the INFO `The crawler reached its limit of <n> requests per crawl, so it adds no more requests.` once per crawler, also over several `run()` calls. In v1, there was no such message. For details, see [Adding requests stops at `max_requests_per_crawl`](#adding-requests-stops-at-max_requests_per_crawl).

When `RequestQueue.get_request()` doesn't find the request, `FileSystemStorageBackend` logs `Request file "<path>" not found.` and `Request with unique key "<key>" not found in the queue.`, and `SqlStorageBackend` logs `Request with ID "<key>" not found in the queue.`, all at DEBUG level. In v1, they were WARNING messages. `AdaptivePlaywrightCrawler` looks up each new request this way under a limit, so a miss is expected. `Request file "<path>" not found.` is a DEBUG message on the other reads of a request file too. Where `FileSystemStorageBackend` reads the next requests to serve, it still logs the WARNING `Request file for "<key>" is missing or invalid, skipping.`

The DEBUG message about an invalid `<base href>` on a page now names the URL used in its place, as in `Ignoring invalid base URL "<href>", using "<url>".` In v1, it ended with `using the page URL.`

When the statistics, the session pool or another component fails to persist its state on a `PERSIST_STATE` event, it now logs a WARNING `Failed to persist the state under key '<key>'.` with the traceback. The WARNING comes from the component's own logger, such as `crawlee.statistics._statistics`. In v1, the `crawlee.events._event_manager` logger logged the ERROR `Exception in the event listener`. A failed persist when the component is exited logs the same WARNING, where v1 raised the error.

A component logs the DEBUG message `Persisting RecoverableState (model=..., event_data=...).` only for the saves it makes. In v1, it logged the message on every `PERSIST_STATE` event. For when it saves, see [State is saved only when it has changed](#state-is-saved-only-when-it-has-changed).

The DEBUG messages that `AutoscaledPool` logged as it scheduled and finished tasks, such as `Not scheduling new tasks - system is overloaded`, `Scheduling a new task` and `Worker task finished`, are removed. The `ConcurrencySystem` logs the new DEBUG messages `Scaled up the desired concurrency to ...` and `Scaled down the desired concurrency to ...`.

The periodic and final statistics logs name the renamed fields, for example `requests_succeeded` in place of `requests_finished`. For the full list, see [`*finished*` request statistics are renamed to `*succeeded*`](#finished-request-statistics-are-renamed-to-succeeded).

The warning a crawler logged when it got a `configuration` but no `event_manager`, `No event manager set, implicitly using event manager from global service_locator.`, is removed together with the argument. The warning about the implicit creation of the event manager now reads `Implicit creation of the event manager will implicitly set the configuration as side effect. It is advised to explicitly first set the configuration or the event manager instead.` It comes when something outside the crawler's methods first uses the event manager while no global configuration is set, where v1 logged it when a crawler was created. Likewise, the warning about the implicit creation of the storage backend comes when a crawler that got a `configuration` but no `storage_backend` first uses a storage backend while no global configuration is set, where v1 logged it when such a crawler was created.

The DEBUG message that a `RecoverableState` without a key-value store factory logs now reads `No explicit key_value_store set for recoverable state. Recovery will use a KeyValueStore opened with the active service locator, potentially retrieving its storage backend in the process. It is recommended to initialize RecoverableState with explicit key_value_store to avoid side effects.`

When a run finishes, the crawler logs a new INFO message `Finished! Total <n> requests: <succeeded> succeeded, <failed> failed.` For details, see [`STATUS_MESSAGE` replaces `CRAWLER_STATUS`](#status_message-replaces-crawler_status).

When the requests in progress outlast the 20 seconds that Ctrl+C gives them, the crawler logs a new WARNING `Cancelling the requests that did not finish within <n> seconds after CTRL+C.` For details, see [A timeout or cancellation around `run()` raises](#a-timeout-or-cancellation-around-run-raises).

When a crawl processes no requests because its request manager holds only handled ones, the crawler logs a new warning. It starts with `This crawl processed no requests` and explains how to crawl the requests again.

Messages that mentioned a storage client name the storage backend instead. The DEBUG message about the implicit default backend now reads `No storage backend set, implicitly creating and using default FileSystemStorageBackend.` The warning about unsupported arguments of a dataset backend ends with the backend class name, for example `... of get_data are not supported by MemoryDatasetBackend.`

Each dataset logs the warning about unsupported arguments once for each set of arguments, where v1 logged it on every call. For `iterate_items` and `list_items`, it reads `... of get_data are not supported by ...` with every backend, where v1 logged `of iterate` with the memory and file-system backends and `of iterate_items` with the Redis backend. `FileSystemStorageBackend` logs `File disappeared during get_data(): ...` where v1 logged `File disappeared during iterate_items(): ...`. The file-system, SQL and Redis backends log a new warning, `Dataset item ... in ... is not a dict, skipping`, for a stored dataset item that isn't a dict, which they skip. For details, see [Iteration reads the items a page at a time](#iteration-reads-the-items-a-page-at-a-time) and [Pushed items are checked and copied](#pushed-items-are-checked-and-copied).

`RequestQueue.purge()` no longer logs the `Storage client "..." does not support purging the request queue.` warnings. It raises `NotImplementedError` instead. For details, see [`RequestQueue.purge` raises when the storage backend can't purge](#requestqueuepurge-raises-when-the-storage-backend-cant-purge).

When the storage backend returns requests that it didn't add, `RequestQueue.add_requests` logs the WARNING `Following requests were not added to the request queue:`, followed by the requests on the next line. In v1, it tried them again up to 5 times first and then logged the WARNING `Following requests were not processed even after 5 attempts:`, and `RedisStorageBackend` raised the error instead. The DEBUG messages `Following requests were not processed: ...` and `Retry to add requests.` are removed. `SqlStorageBackend` and `RedisStorageBackend` log the new DEBUG message `Adding <n> unprocessed requests again (retry <attempt> of 5)` before each retry. `RedisStorageBackend` logs no retry for an error reply, which it raises at once. For details, see [`RedisStorageBackend` retries only transient errors](#redisstoragebackend-retries-only-transient-errors) and [`RequestQueue.add_requests` no longer retries unprocessed requests](#requestqueueadd_requests-no-longer-retries-unprocessed-requests).

`FileSystemStorageBackend` logs the new DEBUG message `Writing <path>: attempt <attempt>/3 failed. Retrying in <delay> seconds.` before each retry of a file write. For details, see [`FileSystemStorageBackend` retries only transient write errors](#filesystemstoragebackend-retries-only-transient-write-errors).

`RequestQueue.add_requests()` with `wait_for_all_requests_to_be_added=True` no longer logs the WARNING `Task raised an exception: <error>` when a batch fails. It raises the error instead. Without the wait, or after the wait timed out or was cancelled, a batch that fails in the background logs the new ERROR `Failed to add a batch of requests to the request queue in the background` with the traceback. For details, see [`RequestQueue.add_requests` reports a failed batch](#requestqueueadd_requests-reports-a-failed-batch).

The WARNING `<error>: retrying (<attempt>/3)` that the crawler logged before another attempt at fetching a request, taking a session or marking a request as handled is removed. The crawler no longer retries fetching a request or taking a session, and a mark gets a second attempt after the new WARNING `Failed to mark request to <url> as handled, trying again: <error>`. For details, see [The crawler makes fewer attempts at request manager and session pool calls](#the-crawler-makes-fewer-attempts-at-request-manager-and-session-pool-calls).

When the handling of a failed request that can still be retried times out, the crawler logs the WARNING `Retrying request to <url> due to: <error>` and retries the request. When the `failed_request_handler` times out, the crawler logs the WARNING `The failed request handler of <url> was cancelled: <error>`. In v1, the crawler logged the ERROR `An exception occurred during handling of failed request. This places the crawler and its underlying storages into an unknown state and crawling will be terminated.` and ended the crawl. For details, see [A timeout in the error handling retries the request](#a-timeout-in-the-error-handling-retries-the-request).

An error in taking a session or in storing the results of the request handler now leads to the WARNING `Retrying request to <url> due to: <error>`, or to the ERROR `Request to <url> failed and reached maximum retries` once no retries are left. In v1, an error in storing the results or in marking the request logged the ERROR `An exception occurred during handling of a request. This places the crawler and its underlying storages into an unknown state and crawling will be terminated.` A mark that fails on both attempts after the handler succeeded now ends the crawl without this ERROR, and `run()` raises its error. An error in storing the results also logs the new DEBUG message `Failed to store the request result` with the traceback. A commit that times out fails with `Committing the request handler result timed out after <seconds> seconds`. For details, see [An error in taking a session or storing the results retries the request](#an-error-in-taking-a-session-or-storing-the-results-retries-the-request).

An error in a middleware cleanup now leads to the WARNING `Retrying request to <url> due to: <error>`, or to the ERROR `Request to <url> failed and reached maximum retries` once no retries are left. It also logs the new DEBUG message `An exception occurred during the finalization of crawling context` with the traceback. When another error or a cancellation takes the place of a cleanup error, the cleanup error is logged instead with the new WARNING `Failed to clean up a middleware for the request <url>` and its traceback. In v1, a cleanup error logged the ERROR `An exception occurred during handling of a request. This places the crawler and its underlying storages into an unknown state and crawling will be terminated.` For details, see [An error in a middleware cleanup retries the request](#an-error-in-a-middleware-cleanup-retries-the-request).

`SqlStorageBackend` no longer logs the WARNING `Error occurred during session transaction: <error>` before it rolls back a failed transaction. The error is raised, or retried as described in [`SqlStorageBackend` retries only transient errors](#sqlstoragebackend-retries-only-transient-errors).

The SQL request queue no longer recounts its requests after a failed add, since the add leaves the counts right. It no longer logs the DEBUG message `Failed to recount requests after a failed add: ...`.

When a `CriticalError` from a request ends the crawl, the crawler logs the new ERROR `A critical error in <url> ends the crawl once the requests in progress finish: <error>`. Before it raises a `CriticalError`, `run()` logs `Final request statistics`, and `Error analysis` when there were errors. In v1, `run()` raised `PersistentRateLimitError` without logging them. When saving the crawler state fails before `run()` raises a `CriticalError`, the crawler logs the new ERROR `Failed to save the crawler state` with the traceback and still raises the `CriticalError`. For details, see [`PersistentRateLimitError` is a `CriticalError`](#persistentratelimiterror-is-a-criticalerror).

When a `CriticalError` from a middleware cleanup takes the place of an error of the request handler or a middleware, the crawler logs that error with the new WARNING `A critical error in a middleware cleanup replaces the error of the request <url>` and its traceback. For details, see [An error in a middleware cleanup retries the request](#an-error-in-a-middleware-cleanup-retries-the-request).

A request with no matching handler no longer logs the WARNING `Retrying request to <url> due to: No handler matches label ...`. It logs the ERROR `Request to <url> failed and reached maximum retries` after the first attempt, and its error message now also names `router.handler()` and `router.default_handler` as the fix. In `AdaptivePlaywrightCrawler`, it no longer logs the ERROR `Static crawler: failed for <url>`. For details, see [A request with no matching handler fails without a retry](#a-request-with-no-matching-handler-fails-without-a-retry).

When `FileSystemStorageBackend`, `SqlStorageBackend` or `RedisStorageBackend` skips the reclaim of a request that isn't in progress in its client, it logs the DEBUG message `Skipping the reclaim of a request that isn't in progress in this client`. In v1, the SQL backend logged the WARNING `Request ... not found in database.`, and the file-system and Redis backends logged the INFO message `Reclaiming request ... that is not in progress.` For details, see [SQL and Redis lock fetched requests for 3 minutes](#sql-and-redis-lock-fetched-requests-for-3-minutes).

When `SqlStorageBackend` or `RedisStorageBackend` skips a request of a fetched batch because it no longer holds the lock of the request, it logs the new DEBUG message `Skipping a fetched request whose lock this client lost`. For details, see [SQL and Redis lock fetched requests for 3 minutes](#sql-and-redis-lock-fetched-requests-for-3-minutes).

A cancelled `run()` doesn't log `Final request statistics` or `Error analysis`. For details, see [A timeout or cancellation around `run()` raises](#a-timeout-or-cancellation-around-run-raises).

The storage backends no longer log the `Failed to decode JSON value for key "..."` and `Failed to decode text value for key "..."` warnings. Instead, `KeyValueStore` raises `ValueError` for a record that isn't valid JSON, and replaces the bytes it can't decode in a text or JSON record. For details, see [Reading values](#reading-values). `RedisStorageBackend` no longer logs the `Metadata for key "..." is missing or invalid.` warning when it reads a key that has no record.

The ERROR message the crawler logs before raising `PersistentRateLimitError` now reads `Giving up the crawl because the request manager can't make progress.` instead of `Giving up the crawl because a domain keeps rate-limiting every request.`

The two DEBUG messages that `RequestQueue.is_finished` logged, `Background add requests tasks are still in progress.` and `The request queue is finished.`, are removed together with the method.

The warnings about an HTTP 429 that the request manager doesn't pace are reworded and logged once per domain. The warning `run()` logged at the start about `respect_robots_txt_file` without a `ThrottlingRequestManager` is replaced by a new one, logged once per domain whose robots.txt `Crawl-delay` the request manager doesn't pace. The warning about a `RequestThrottledError` handled as an ordinary error is reworded, and a new ERROR is logged when the request manager fails to record that rate limit. Another new ERROR is logged once per domain when the request manager fails to record a robots.txt `Crawl-delay`. A robots.txt `Crawl-delay` longer than one day is capped at one day, with a new WARNING logged once per domain.

The `ThrottlingRequestManager` warning about capping a delay now calls it a "requested wait" delay instead of a "Retry-After header" delay. Its DEBUG messages about a 429 ignored during an active backoff and about resetting a domain's rate limit state are removed. Its DEBUG message about a domain's crawl-delay shows the delay with one decimal place, and it's logged again when a longer delay replaces a shorter one. A new DEBUG message is logged when a signal scoped to a hostname applies to the whole registrable domain.

The WARNING `Encountered "<error>", rotating session and retrying...` is removed. Session errors log the same `Retrying request to <url> due to: <error>. <location>` WARNING as other errors. For the other session error changes, see [`max_session_rotations` is removed](#max_session_rotations-is-removed).

`SessionPool.add_session()` no longer logs the `Session with ID ... already exists in the pool.` warning. It raises a `ValueError` for a usable session with the same ID and replaces one that's no longer usable. For details, see [`add_session()` is async and takes session options](#add_session-is-async-and-takes-session-options).

The `Retrying request to ...` WARNING is now logged after the `error_handler` runs, and only when the request is retried. In v1, it was logged before the error handler, so it also appeared when the handler then raised.

The error of an `AdaptivePlaywrightCrawler` sub crawler that timed out now reads `rendering_type=static timed out after 60.0 seconds`, with a space before `seconds`.

Most log records hold the message template and its arguments separately. `record.msg` is the template, such as `Retrying request to %s due to: %s. %s`, and `record.args` holds the values. To read the final text, use `record.getMessage()`, which formatters and handlers already do.

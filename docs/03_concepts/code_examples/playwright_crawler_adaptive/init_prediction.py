import asyncio

from crawlee import Request
from crawlee.crawlers import (
    AdaptivePlaywrightCrawler,
    AdaptiveResultContext,
    RenderingType,
    RenderingTypePrediction,
    RenderingTypePredictor,
)
from crawlee.storages import StorageTransactionView


class CustomRenderingTypePredictor(RenderingTypePredictor):
    def __init__(self) -> None:
        super().__init__()

        self._learning_data = list[tuple[Request, RenderingType]]()

    def predict(self, request: Request) -> RenderingTypePrediction:
        # Some custom logic that produces some `RenderingTypePrediction`
        # based on the `request` input.
        rendering_type: RenderingType = (
            'static' if 'abc' in request.url else 'client only'
        )

        return RenderingTypePrediction(
            #  Recommends `static` rendering type -> HTTP-based sub crawler will be used.
            rendering_type=rendering_type,
            # Recommends that both sub crawlers should run with 20% chance. When both sub
            # crawlers are running, the predictor can compare results and learn.
            # High number means that predictor is not very confident about the
            # `rendering_type`, low number means that predictor is very confident.
            detection_probability_recommendation=0.2,
        )

    def store_result(self, request: Request, rendering_type: RenderingType) -> None:
        # This function allows predictor to store new learning data and retrain itself
        # if needed. `request` is input for prediction and `rendering_type` is the correct
        # prediction.
        self._learning_data.append((request, rendering_type))
        # retrain


def result_checker(
    result: StorageTransactionView, context: AdaptiveResultContext
) -> bool:
    # Some function that inspects the storage writes of the HTTP-based sub crawler
    # and returns `True` if the result is correct. For example, a detail page must
    # push some data.
    if context.request.label == 'DETAIL':
        return bool(result.dataset_items)
    return True


def result_comparator(
    result_1: StorageTransactionView,
    result_2: StorageTransactionView,
    _context: AdaptiveResultContext,
) -> bool:
    # Some function that inspects two results and returns `True` if they are
    # considered equivalent. It is used when comparing results produced by HTTP-based
    # sub crawler and playwright based sub crawler.
    return (
        result_1.dataset_items == result_2.dataset_items
    )  # For example, compare the pushed items.


async def main() -> None:
    predictor = CustomRenderingTypePredictor()

    crawler = AdaptivePlaywrightCrawler.with_parsel_static_parser(
        rendering_type_predictor=predictor,
        result_checker=result_checker,
        result_comparator=result_comparator,
    )

    # Define your request handlers here.

    async with predictor:
        await crawler.run(['https://crawlee.dev/'])


if __name__ == '__main__':
    asyncio.run(main())

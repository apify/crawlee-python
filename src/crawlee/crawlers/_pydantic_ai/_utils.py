from lxml_html_clean import Cleaner

# Tags whose content is useless to an LLM. `source` isn't one of them, since the HTML parser nests the `img` of a
# `picture` inside it.
_NOISE_TAGS = ('audio', 'canvas', 'svg', 'video')


def get_basic_http_cleaner(**kwargs: object) -> Cleaner:
    """Build the default `lxml_html_clean.Cleaner` used by built-in distillers.

    Args:
        kwargs: Overrides for individual `Cleaner` options.
    """
    options: dict = {
        'annoying_tags': False,  # `True` unwraps tags, and a selector built from the result might miss on the page
        'comments': True,
        'embedded': False,  # `True` unwraps tags too
        'forms': False,
        'frames': True,
        'inline_style': True,
        'javascript': False,  # `True` also empties harmless URLs, such as `/search?q=about:x`
        'kill_tags': (*_NOISE_TAGS, 'template'),  # a template usually holds placeholders for scripts to fill in
        'links': False,  # links can carry microdata, such as `availability`, the distiller drops the others
        'meta': False,  # meta tags carry structured data, handled by the distiller
        'page_structure': False,
        'remove_unknown_tags': False,  # required: the JSON-script protect tag must survive
        'safe_attrs_only': False,  # the distiller filters attributes separately
        'scripts': True,  # JSON scripts are protected separately by the distiller
        'style': True,
    }
    options.update(kwargs)
    return Cleaner(**options)

# This file contains shared constants used by different implementations of html_to_text function.
from __future__ import annotations

import re

# Tags based on Javascript implementation of htmlToText from:
# https://github.com/apify/crawlee/blob/master/packages/utils/src/internals/cheerio.ts#L11
# Originally added here: https://github.com/apify/apify-ts/commit/4c0e5e3e7377536a449bb7b205132348ad3b0fe9
# The fallback content of `iframe`, `noembed` and `noframes` is raw text that browsers don't show. JS converts only
# `<body>`, and its HTML parser moves content after `</body>` into it, so everything but `<head>` is converted here.
SKIP_TAGS = {
    'head',
    'script',
    'style',
    'canvas',
    'svg',
    'noscript',
    'template',
    'iframe',
    'noembed',
    'noframes',
    'title',
}
BLOCK_TAGS = {
    'p',
    'h1',
    'h2',
    'h3',
    'h4',
    'h5',
    'h6',
    'ol',
    'ul',
    'li',
    'pre',
    'address',
    'blockquote',
    'dl',
    'dt',
    'dd',
    'div',
    'fieldset',
    'legend',
    'form',
    'table',
    'caption',
    'tr',
    'select',
    'option',
    'hr',
    'article',
    'aside',
    'section',
    'nav',
    'header',
    'footer',
    'main',
    'hgroup',
    'figure',
    'figcaption',
    'details',
    'summary',
    'dialog',
    'menu',
}
# Table cells are followed by a tab.
CELL_TAGS = {'td', 'th'}

_ANY_CONSECUTIVE_WHITE_SPACES = re.compile(r'\s+')
_LEADING_NEWLINE = re.compile(r'^\r?\n')

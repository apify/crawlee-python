# Test server response content for testing

HELLO_WORLD = b"""\
<html><head>
    <title>Hello, world!</title>
</head>
<body>
</body></html>"""

START_ENQUEUE = b"""\
<html><head>
    <title>Hello</title>
</head>
<body>
    <a href="/sub_index" class="foo">Link 1</a>
    <a href="/page_1">Link 2</a>
    <a href="mailto:test@test.com">test@test.com</a>
    <a href="http://tel:+911234567890">Phone</a>
</body></html>"""

START_ENQUEUE_NON_HREF = """\
<html><head>
    <base href="{host}/base_subpath/">
    <title>Hello</title>
</head>
<body>
    <a href="/page_3">Link A</a>
    <a href="/page_2">Link B</a>
    <img src="image_1"/>
    <img src="/image_2"/>
</body></html>"""

SECONDARY_INDEX = b"""\
<html><head>
    <title>Hello</title>
</head>
<body>
    <a href="/page_3">Link 3</a>
    <a href="/page_2">Link 4</a>
    <a href="/base_page">Base Page</a>
</body></html>"""

BASE_INDEX = """\
<html><head>
    <base href="{host}/base_subpath/">
    <base href="{host}/sub_index/">
    <title>Hello</title>
</head>
<body>
    <a href="page_5">Link 5</a>
    <a href="/page_4">Link 6</a>
</body></html>"""

INCAPSULA = b"""\
<html><head>
    <title>Hello</title>
</head>
<body>
    <iframe src=Test_Incapsula_Resource>
    </iframe>
</body></html>"""

PROBLEMATIC_LINKS = """\
<html><head>
    <title>Hello</title>
</head>
<body>
    <a href="{unreachable_url}">Unreachable</a>
    <a href="mailto:test@test.com">test@test.com</a>
    <a href={no_robots_url}>No robots.txt/a>
</body></html>"""

NON_HREF_LINKS = b"""\
<html><head>
    <title>Hello</title>
</head>
<body>
    <a href="/page_1"></a>
    <li data-href="/page_2"></li>
</body></html>
"""

GENERIC_RESPONSE = b"""\
<html><head>
    <title>Hello</title>
</head>
<body>
    Insightful content
</body></html>"""


ROBOTS_TXT = b"""\
User-agent: *
Disallow: *deny_all/
Disallow: /page_
crawl-delay: 10

User-agent: Googlebot
Disallow: *deny_googlebot/
crawl-delay: 1

user-agent: Mozilla
crawl-delay: 2

sitemap: http://not-exists.com/sitemap_1.xml
sitemap: http://not-exists.com/sitemap_2.xml"""


INFINITE_SCROLL = b"""\
<!DOCTYPE html>
<html>
<body>
    <div id="content"></div>

    <script>
        let page = 0;
        let loading = false;

        for (let i = 0; i < 10; i++) {
            const div = document.createElement('div');
            div.className = 'item';
            div.style.height = '200px';
            div.textContent = 'Item ' + (i + 1);
            document.getElementById('content').appendChild(div);
        }

        async function loadMore() {
            if (loading || page >= 3) return;
            loading = true;
            page++;

            const response = await fetch('/infinite_scroll_batch?page=' + page);
            const items = await response.json();

            for (const item of items) {
                const div = document.createElement('div');
                div.className = 'item';
                div.style.height = '200px';
                div.textContent = item;
                document.getElementById('content').appendChild(div);
            }

            loading = false;
        }

        window.addEventListener('scroll', () => {
            if (window.innerHeight + window.scrollY >= document.body.offsetHeight - 100) {
                loadMore();
            }
        });
    </script>
</body>
</html>
"""

RESOURCE_LOADING_PAGE = b"""\
<!DOCTYPE html>
<html>
  <head>
    <script src="/server_static/test.js"></script>
  </head>
  <body>
    <img src="/server_static/test.png" />
  </body>
</html>
"""


SITE_INDEX = b"""\
<html><head>
    <title>Home</title>
</head>
<body>
    <a href="/products">Products</a>
    <a href="/about">About</a>
    <a href="https://crawlee.dev/">External</a>
    <a href="/missing">Broken</a>
    <a href="http://[invalid">Unparsable</a>
    <a href="mailto:test@test.com">test@test.com</a>
</body></html>"""

SITE_PRODUCTS = b"""\
<html><head>
    <title>Products</title>
</head>
<body>
    <a href="/">Home</a>
    <a href="/products/1">Product 1</a>
    <a href="/products/2">Product 2</a>
    <a href="/products/3">Product 3</a>
</body></html>"""

SITE_PRODUCT = """\
<html><head>
    <title>Product {number}</title>
</head>
<body>
    <a href="/products">Products</a>
</body></html>"""

SITE_ABOUT = b"""\
<html><head>
    <title>About</title>
</head>
<body>
    <a href="/">Home</a>
    <a href="/private/terms">Terms</a>
</body></html>"""

SITE_TERMS = b"""\
<html><head>
    <title>Terms</title>
</head>
<body>
    <a href="/about">About</a>
</body></html>"""

SITE_ROBOTS_TXT = """\
User-agent: *
Disallow: /private/

Sitemap: {host}/sitemap.xml"""

SITE_SITEMAP_XML = """\
<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
    <url><loc>{host}/</loc></url>
    <url><loc>{host}/products</loc></url>
    <url><loc>{host}/products/1</loc></url>
    <url><loc>{host}/products/2</loc></url>
    <url><loc>{host}/products/3</loc></url>
    <url><loc>{host}/about</loc></url>
    <url><loc>{host}/private/terms</loc></url>
</urlset>"""

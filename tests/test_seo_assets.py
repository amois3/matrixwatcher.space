"""Keep crawlable project pages, metadata and discovery files consistent."""

import json
import re
from html.parser import HTMLParser
from pathlib import Path
from xml.etree import ElementTree


ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "web" / "static"
PAGES = {
    "/": STATIC / "index.html",
    "/about/": STATIC / "seo" / "about.html",
    "/methodology/": STATIC / "seo" / "methodology.html",
    "/data-sources/": STATIC / "seo" / "data-sources.html",
    "/research/": STATIC / "seo" / "research.html",
}


class MetadataParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.title = ""
        self.description = None
        self.canonical = None
        self.h1_count = 0
        self.json_ld = []
        self._in_title = False
        self._in_json_ld = False
        self._json_text = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "title":
            self._in_title = True
        elif tag == "h1":
            self.h1_count += 1
        elif tag == "meta" and attrs.get("name") == "description":
            self.description = attrs.get("content")
        elif tag == "link" and attrs.get("rel") == "canonical":
            self.canonical = attrs.get("href")
        elif tag == "script" and attrs.get("type") == "application/ld+json":
            self._in_json_ld = True
            self._json_text = []

    def handle_endtag(self, tag):
        if tag == "title":
            self._in_title = False
        elif tag == "script" and self._in_json_ld:
            self._in_json_ld = False
            self.json_ld.append("".join(self._json_text))

    def handle_data(self, data):
        if self._in_title:
            self.title += data
        if self._in_json_ld:
            self._json_text.append(data)


def parse_page(path: Path) -> MetadataParser:
    parser = MetadataParser()
    parser.feed(path.read_text(encoding="utf-8"))
    return parser


def test_every_sitemap_url_is_a_canonical_page_with_unique_metadata():
    ns = {"sm": "http://www.sitemaps.org/schemas/sitemap/0.9"}
    root = ElementTree.parse(STATIC / "sitemap.xml").getroot()
    locations = [node.text for node in root.findall("sm:url/sm:loc", ns)]
    expected = {f"https://matrixwatcher.space{path}" for path in PAGES}

    assert set(locations) == expected
    assert len(locations) == len(set(locations))

    titles = set()
    descriptions = set()
    for url, path in zip(sorted(locations), sorted(PAGES.values(), key=str)):
        assert path.is_file()
        page = parse_page(path)
        assert page.title.strip()
        assert page.description and page.description.strip()
        # The home page includes one fallback heading inside <noscript> plus its
        # normal visible heading; dedicated pages each have one visible h1.
        assert page.h1_count == (2 if path == STATIC / "index.html" else 1)
        assert page.canonical == url
        assert page.title not in titles
        assert page.description not in descriptions
        titles.add(page.title)
        descriptions.add(page.description)
        for block in page.json_ld:
            json.loads(block)


def test_robots_allows_search_crawlers_but_excludes_internal_apis():
    text = (STATIC / "robots.txt").read_text(encoding="utf-8")
    for crawler in ("Googlebot", "Bingbot", "OAI-SearchBot", "Claude-SearchBot", "PerplexityBot"):
        assert f"User-agent: {crawler}" in text
    groups = re.split(r"\n\s*\n", text)
    for crawler in ("OAI-SearchBot", "Claude-SearchBot"):
        group = next(group for group in groups if f"User-agent: {crawler}" in group)
        assert "Allow: /" in group
        assert "Disallow: /api/" in group
    assert "Sitemap: https://matrixwatcher.space/sitemap.xml" in text


def test_machine_readable_overview_links_to_canonical_human_pages():
    text = (STATIC / "llms.txt").read_text(encoding="utf-8")
    for path in ("about", "methodology", "data-sources", "research"):
        assert f"https://matrixwatcher.space/{path}/" in text


def test_seo_routes_serve_html_and_api_responses_are_noindex():
    from fastapi.testclient import TestClient
    from web.api import app

    with TestClient(app) as client:
        page = client.get("/methodology/")
        api = client.get("/api/health")
        www = client.get(
            "/about/?source=www",
            headers={"host": "www.matrixwatcher.space"},
            follow_redirects=False,
        )

    assert page.status_code == 200
    assert "text/html" in page.headers["content-type"]
    assert "rel=\"canonical\"" in page.text
    assert api.status_code == 200
    assert api.headers["x-robots-tag"] == "noindex, nofollow"
    assert www.status_code == 301
    assert www.headers["location"] == "https://matrixwatcher.space/about/?source=www"

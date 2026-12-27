"""An update of the site must reach a visitor whole, whatever a cache keeps."""

import re

import pytest
from fastapi.testclient import TestClient

from web import site_files
from web.api import app


@pytest.fixture(scope="module")
def client():
    with TestClient(app) as value:
        yield value


@pytest.mark.parametrize("route", ["/", "/about/", "/methodology/", "/data-sources/", "/research/", "/sw.js"])
def test_pages_and_worker_ask_only_for_the_current_version(client, route):
    text = client.get(route).text
    assert site_files.ROOT in text
    assert not re.search(r"[\"'`]/static/site/", text)
    for name in re.findall(re.escape(site_files.ROOT) + r"([\w.-]+)", text):
        assert name in site_files.FILES


def test_shared_pictures_keep_their_fixed_address(client):
    assert "https://matrixwatcher.space/static/site/share.png" in client.get("/").text
    assert client.get("/static/site/share.png").status_code == 200


def test_pictures_of_earlier_designs_lead_to_the_current_ones(client):
    for old, new in site_files.MOVED.items():
        answer = client.get("/static/" + old)
        assert answer.status_code == 200 and answer.content == site_files.FILES[new]
        assert answer.headers["content-type"].startswith("image/")
        assert [step.status_code for step in answer.history] == [301]


@pytest.mark.parametrize("route", ["/", "/about/", "/methodology/", "/data-sources/", "/research/"])
def test_site_icons_keep_one_address_through_updates(client, route):
    """Google keeps showing an old icon when the address changes with every update."""
    icons = re.findall(r'<link rel="(?:icon|apple-touch-icon)" href="([^"]+)"', client.get(route).text)
    assert icons == ["/favicon.ico", "/favicon.svg", "/favicon-192.png", "/apple-touch-icon.png"]
    for address in icons:
        assert site_files.VERSION not in address
        answer = client.get(address, follow_redirects=False)
        assert answer.status_code == 200 and answer.headers["content-type"].startswith("image/")
        assert client.head(address).status_code == 200


@pytest.mark.parametrize("route", ["/", "/about/", "/methodology/", "/data-sources/", "/research/"])
def test_every_page_describes_its_share_picture(client, route):
    text = client.get(route).text
    for part in ("image:width", "image:height", "image:alt", "title", "description"):
        assert f'<meta property="og:{part}" content="' in text


def test_current_files_are_kept_forever_with_the_right_type(client):
    kinds = {"main.js": "text/javascript", "site.css": "text/css", "unbounded.woff2": "font/woff2",
             "summer.json": "application/json", "icon.svg": "image/svg+xml"}
    for name, kind in kinds.items():
        answer = client.get(site_files.ROOT + name)
        assert answer.status_code == 200 and answer.content == site_files.FILES[name]
        assert answer.headers["content-type"].startswith(kind)
        assert "immutable" in answer.headers["cache-control"]


def test_an_older_page_is_led_to_one_complete_version(client):
    answer = client.get("/static/site-0123456789ab/main.js", follow_redirects=False)
    assert answer.status_code == 302 and answer.headers["location"] == site_files.ROOT + "main.js"
    assert answer.headers["cache-control"] == "no-store"


def test_missing_files_are_not_remembered(client):
    for path in (site_files.ROOT + "gone.js", site_files.ROOT + "%2e%2e/index.html", "/static/site/gone.js"):
        answer = client.get(path)
        assert answer.status_code == 404 and answer.headers["cache-control"] == "no-store"


def test_modules_import_each_other_by_relative_address():
    """An absolute address would escape the version."""
    for name, body in site_files.FILES.items():
        if name.endswith((".js", ".css")):
            assert "/static/" not in body.decode(), name


def test_any_change_changes_the_version(tmp_path):
    (tmp_path / "a.js").write_text("1")
    first, _ = site_files._read(tmp_path)
    (tmp_path / "a.js").write_text("2")
    second, _ = site_files._read(tmp_path)
    (tmp_path / "a.js").write_text("1")
    assert first != second and site_files._read(tmp_path)[0] == first

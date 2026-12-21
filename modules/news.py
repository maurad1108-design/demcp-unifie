import json
import time
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP

mcp = FastMCP("crypto-news", streamable_http_path="/mcp/news")

FEEDS = {
    "coindesk": "https://news.google.com/rss/search?q=site:coindesk.com+when:3d&hl=en-US&gl=US&ceid=US:en",
    "cointelegraph": "https://cointelegraph.com/rss",
    "theblock": "https://www.theblock.co/rss.xml",
    "decrypt": "https://decrypt.co/feed",
    "journalducoin": "https://journalducoin.com/feed/",
}

CACHE: dict[str, tuple[float, list[dict[str, Any]]]] = {}
TTL = 600


def parse_feed(text: str, source: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    try:
        root = ET.fromstring(text)
    except ET.ParseError:
        return items
    if root.find("channel") is not None:
        for it in root.iter("item"):
            items.append({"source": source,
                          "title": (it.findtext("title") or "").strip(),
                          "link": (it.findtext("link") or "").strip(),
                          "date": (it.findtext("pubDate") or "").strip()})
    else:
        a = "{http://www.w3.org/2005/Atom}"
        for it in root.iter(a + "entry"):
            link_el = it.find(a + "link")
            items.append({"source": source,
                          "title": (it.findtext(a + "title") or "").strip(),
                          "link": link_el.get("href", "") if link_el is not None else "",
                          "date": (it.findtext(a + "updated") or "").strip()})
    return items


async def fetch_feed(key: str) -> list[dict[str, Any]]:
    now = time.time()
    if key in CACHE and now - CACHE[key][0] < TTL:
        return CACHE[key][1]
    items: list[dict[str, Any]] = []
    try:
        async with httpx.AsyncClient(timeout=30, follow_redirects=True) as c:
            r = await c.get(FEEDS[key], headers={"User-Agent": "Mozilla/5.0"})
            items = parse_feed(r.text, key)
    except Exception as e:
        print(f"Erreur flux {key}: {e}")
    CACHE[key] = (now, items[:30])
    return CACHE[key][1]


def cle_date(x: dict[str, Any]) -> float:
    try:
        return parsedate_to_datetime(x["date"]).timestamp()
    except Exception:
        return 0.0


@mcp.tool()
async def get_news(source: str = "", limit: int = 10) -> str:
    """Derniers articles crypto d'une source. source parmi coindesk, cointelegraph, theblock, decrypt, journalducoin ; vide = toutes les sources confondues. limit = nombre d'articles."""
    if source and source not in FEEDS:
        return json.dumps({"error": f"source inconnue, choisir parmi {list(FEEDS)}"})
    keys = [source] if source in FEEDS else list(FEEDS)
    rows: list[dict[str, Any]] = []
    for k in keys:
        rows.extend(await fetch_feed(k))
    # Dedoublonnage par (source, titre) : un meme article repris par plusieurs aggregateurs
    seen: set[tuple[str, str]] = set()
    deduped: list[dict[str, Any]] = []
    for r in rows:
        k = (r["source"], r["title"].lower())
        if k not in seen:
            seen.add(k)
            deduped.append(r)
    deduped.sort(key=cle_date, reverse=True)
    return json.dumps(deduped[:limit])


@mcp.tool()
async def get_headlines(limit: int = 15) -> str:
    """Gros titres crypto consolides de toutes les sources, du plus recent au plus ancien. limit = nombre de titres."""
    rows: list[dict[str, Any]] = []
    for k in FEEDS:
        rows.extend(await fetch_feed(k))
    seen: set[tuple[str, str]] = set()
    deduped: list[dict[str, Any]] = []
    for r in rows:
        k = (r["source"], r["title"].lower())
        if k not in seen:
            seen.add(k)
            deduped.append(r)
    deduped.sort(key=cle_date, reverse=True)
    return json.dumps([{"source": r["source"], "title": r["title"], "date": r["date"]} for r in deduped[:limit]])


@mcp.tool()
async def search_news(keyword: str = "", limit: int = 10) -> str:
    """Recherche d'actualites crypto par mot-cle via Google News RSS (toutes langues FR/EN).
    Utile pour la recherche fondamentale sur un token ou un theme. limit = nombre d'articles."""
    kw = keyword.strip()
    if not kw:
        return json.dumps({"error": "keyword requis"})
    from urllib.parse import quote
    rows: list[dict[str, Any]] = []
    for lang, gl, ceid in (("fr", "FR", "FR:fr"), ("en", "US", "US:en")):
        try:
            url = f"https://news.google.com/rss/search?q={quote(kw)}&hl={lang}&gl={gl}&ceid={ceid}"
            async with httpx.AsyncClient(timeout=30, follow_redirects=True) as c:
                r = await c.get(url, headers={"User-Agent": "Mozilla/5.0"})
                rows.extend(parse_feed(r.text, f"google-{lang}"))
        except Exception as e:
            print(f"Erreur recherche {lang} '{kw}': {e}")
    seen: set[str] = set()
    deduped: list[dict[str, Any]] = []
    for r in rows:
        k = r["title"].lower()
        if k not in seen:
            seen.add(k)
            deduped.append(r)
    deduped.sort(key=cle_date, reverse=True)
    return json.dumps(deduped[:limit], ensure_ascii=False)

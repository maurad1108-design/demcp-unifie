import asyncio
import json
import os
import time
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import quote

import httpx
from mcp.server.fastmcp import FastMCP

PORT = int(os.environ.get("PORT", "8080"))
mcp = FastMCP("x-watch", streamable_http_path="/mcp/x")

# RSSHub local (même conteneur, port interne 1201) — source primaire
RSSHUB = os.environ.get("RSSHUB_URL", "http://127.0.0.1:1201")

# TwexAPI (source secondaire, fallback quand RSSHub/X cookies sont morts).
# Cle API via env TWEXAPI_KEY. Endpoints TwexAPI: POST /twitter/{screen_name}/timeline/page, POST /twitter/advanced_search/page
TWEXAPI_KEY = os.environ.get("TWEXAPI_KEY", "")
TWEXAPI_BASE = os.environ.get("TWEXAPI_BASE", "https://api.twexapi.io")

# Comptes suivis par défaut : handle_sans_@:label (surchargeable via TRACKED_ACCOUNTS sur Render)
DEFAULT_ACCOUNTS = {
    "injective": "INJ",
    "akashnet": "AKT",
    "ionet": "IO",
    "ASI_Alliance": "FET",
    "graphprotocol": "GRT",
    "Jasmy_Global": "JASMY",
    "ankr": "ANKR",
    "cosmos": "ATOM",
    "quant_ledger": "QNT",
    "reserveprotocol": "RSR",
    "arbitrum": "ARB",
    "maplefinance__": "SYRUP",
    "Solana": "SOL",
    "enzymefinance": "MLN",
    "realio_network": "RIO",
    "synthetix": "SNX",
    "bitcoin": "BTC",
    "ethereum": "ETH",
    "AsterProtocol": "ASTER",
}


def tracked() -> dict[str, str]:
    raw = os.environ.get("TRACKED_ACCOUNTS", "")
    if not raw:
        return dict(DEFAULT_ACCOUNTS)
    out: dict[str, str] = {}
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        if ":" in part:
            h, label = part.split(":", 1)
            out[h.strip().lstrip("@")] = label.strip()
        else:
            out[part.lstrip("@")] = part
    return out


CACHE: dict[str, tuple[float, list[dict[str, Any]]]] = {}
TTL = 600
TTL_ERREUR = 30
PAUSE_ENTRE_COMPTES = 1.2


def parse_feed(text: str, handle: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    try:
        root = ET.fromstring(text)
    except ET.ParseError:
        return items
    for it in root.iter("item"):
        items.append({
            "account": handle,
            "title": (it.findtext("title") or "").strip(),
            "link": (it.findtext("link") or "").strip(),
            "date": (it.findtext("pubDate") or "").strip(),
            "text": ((it.findtext("description") or "").strip())[:600],
        })
    return items


async def _get_feed(path: str, key: str) -> list[dict[str, Any]]:
    async with httpx.AsyncClient(timeout=30, follow_redirects=True) as c:
        r = await c.get(f"{RSSHUB}{path}", headers={"User-Agent": "Mozilla/5.0"})
        if r.status_code == 200:
            return parse_feed(r.text, key)
    return []


async def _fetch_twexapi_user(handle: str) -> list[dict[str, Any]]:
    """Fallback TwexAPI : derniers tweets d'un compte via POST /twitter/{screen_name}/timeline/page."""
    if not TWEXAPI_KEY:
        return []
    try:
        async with httpx.AsyncClient(timeout=30) as c:
            r = await c.post(
                f"{TWEXAPI_BASE}/twitter/{handle}/timeline/page",
                json={"next_cursor": "", "count": 20},
                headers={"Authorization": f"Bearer {TWEXAPI_KEY}", "Content-Type": "application/json"}
            )
            if r.status_code != 200:
                print(f"TwexAPI user @{handle}: HTTP {r.status_code}")
                return []
            data = r.json()
            tweets = data.get("data", []) if isinstance(data.get("data"), list) else []
            return [{
                "account": handle,
                "title": (t.get("text") or "")[:300],
                "link": f"https://x.com/{handle}/status/{t.get('id', '')}",
                "date": t.get("created_at", ""),
                "text": (t.get("text") or "")[:600],
                "source": "twexapi"
            } for t in tweets[:20]]
    except Exception as e:
        print(f"TwexAPI user @{handle}: {e}")
        return []


async def _fetch_twexapi_search(keyword: str) -> list[dict[str, Any]]:
    """Fallback TwexAPI : recherche par mot-cle via POST /twitter/advanced_search/page."""
    if not TWEXAPI_KEY:
        return []
    try:
        async with httpx.AsyncClient(timeout=30) as c:
            r = await c.post(
                f"{TWEXAPI_BASE}/twitter/advanced_search/page",
                json={"searchTerms": [keyword], "sortBy": "Latest", "next_cursor": ""},
                headers={"Authorization": f"Bearer {TWEXAPI_KEY}", "Content-Type": "application/json"}
            )
            if r.status_code != 200:
                print(f"TwexAPI search '{keyword}': HTTP {r.status_code}")
                return []
            data = r.json()
            tweets = data.get("data", []) if isinstance(data.get("data"), list) else []
            return [{
                "account": t.get("user", {}).get("screen_name", "?") if isinstance(t.get("user"), dict) else "?",
                "title": (t.get("text") or "")[:300],
                "link": f"https://x.com/i/status/{t.get('tweet_id', t.get('id', ''))}",
                "date": t.get("created_at", ""),
                "text": (t.get("text") or "")[:600],
                "source": "twexapi"
            } for t in tweets[:20]]
    except Exception as e:
        print(f"TwexAPI search '{keyword}': {e}")
        return []


async def fetch_route(path: str, key: str, retries: int = 1, twexapi_fallback=None) -> list[dict[str, Any]]:
    now = time.time()
    if key in CACHE:
        age = now - CACHE[key][0]
        items = CACHE[key][1]
        if items and age < TTL:
            return items
        if not items and age < TTL_ERREUR:
            return items
    items: list[dict[str, Any]] = []
    for essai in range(retries + 1):
        try:
            items = await _get_feed(path, key)
        except Exception as e:
            print(f"Erreur route {path} (essai {essai + 1}) : {e}")
            items = []
        if items:
            break
        if essai < retries:
            await asyncio.sleep(5)
    # Fallback TwexAPI si RSSHub/X cookies sont morts (Nitter archive, XCancel offline en 2026)
    if not items and twexapi_fallback is not None:
        try:
            items = await twexapi_fallback()
            if items:
                print(f"Fallback TwexAPI reussi pour {key} ({len(items)} posts)")
        except Exception as e:
            print(f"Fallback TwexAPI echoue pour {key}: {e}")
    CACHE[key] = (time.time(), items)
    return items


def cle_date(x: dict[str, Any]) -> float:
    try:
        return parsedate_to_datetime(x["date"]).timestamp()
    except Exception:
        return 0.0


@mcp.tool()
async def get_user_tweets(handle: str = "", limit: int = 10) -> str:
    """Derniers posts du compte X indiqué. handle = nom sans @ (ex. injective). limit = nombre de posts.
    Source primaire RSSHub, fallback TwexAPI si TWEXAPI_KEY est configure."""
    h = handle.strip().lstrip("@")
    if not h:
        return json.dumps({"error": "handle requis, ex. injective"})
    rows = await fetch_route(f"/twitter/user/{h}", h, retries=1,
                             twexapi_fallback=lambda: _fetch_twexapi_user(h))
    if not rows:
        return json.dumps({"error": f"aucun post pour @{h} : RSSHub indisponible et TWEXAPI_KEY non configuree ou invalide", "rsshub": RSSHUB, "twexapi_configured": bool(TWEXAPI_KEY)})
    return json.dumps(rows[: max(1, limit)], ensure_ascii=False)


@mcp.tool()
async def search_tweets(keyword: str = "", limit: int = 10) -> str:
    """Recherche X par mot-clé. limit = nombre de posts. Fallback TwexAPI si TWEXAPI_KEY configure,
    puis repli Google News RSS (édition fr, sans authentification) si la route RSSHub/X échoue.
    Chaque résultat porte un champ source : 'rsshub-x', 'twexapi' ou 'google-news-rss'."""
    kw = keyword.strip()
    if not kw:
        return json.dumps({"error": "keyword requis"})
    rows = await fetch_route(f"/twitter/search/keyword/{kw}", f"search:{kw}", retries=2,
                             twexapi_fallback=lambda: _fetch_twexapi_search(kw))
    if rows:
        for r in rows:
            r.setdefault("source", "rsshub-x")
        return json.dumps(rows[: max(1, limit)], ensure_ascii=False)
    gitems = await fetch_route_abs(
        f"https://news.google.com/rss/search?q={quote(kw)}&hl=fr&gl=FR&ceid=FR:fr", f"gnsearch:{kw}")
    if gitems:
        for it in gitems:
            it["source"] = "google-news-rss"
        return json.dumps(gitems[: max(1, limit)], ensure_ascii=False)
    return json.dumps({"error": f"aucun résultat pour '{kw}' : RSSHub indisponible et TWEXAPI_KEY non configuree ou invalide"})


@mcp.tool()
async def search_news(keyword: str = "", limit: int = 10) -> str:
    """Recherche d'actualités par mot-clé sur Google News (flux RSS public, sans authentification). Utile pour mesurer le buzz médiatique d'une crypto. limit = nombre d'articles."""
    kw = keyword.strip()
    if not kw:
        return json.dumps({"error": "keyword requis"})
    key = f"news:{kw}"
    items = await fetch_route_abs(f"https://news.google.com/rss/search?q={quote(kw)}&hl=fr&gl=FR&ceid=FR:fr", key)
    if not items:
        return json.dumps({"error": f"aucun article pour '{kw}' : vérifier le mot-clé"})
    return json.dumps(items[: max(1, limit)], ensure_ascii=False)


async def fetch_route_abs(url: str, key: str) -> list[dict[str, Any]]:
    now = time.time()
    if key in CACHE:
        age = now - CACHE[key][0]
        items = CACHE[key][1]
        if items and age < TTL:
            return items
        if not items and age < TTL_ERREUR:
            return items
    items: list[dict[str, Any]] = []
    for essai in range(2):
        try:
            async with httpx.AsyncClient(timeout=30, follow_redirects=True) as c:
                r = await c.get(url, headers={"User-Agent": "Mozilla/5.0"})
                if r.status_code == 200:
                    items = parse_feed(r.text, key)
        except Exception as e:
            print(f"Erreur flux {url} (essai {essai + 1}) : {e}")
            items = []
        if items:
            break
        await asyncio.sleep(5)
    CACHE[key] = (time.time(), items)
    return items


@mcp.tool()
async def get_watchlist_tweets(limit_per_account: int = 5) -> str:
    """Derniers posts de tous les comptes de la liste de veille (portefeuille crypto), par compte, du plus récent au plus ancien. limit_per_account = posts par compte.
    Fallback TwexAPI par compte si RSSHub est indisponible."""
    rows: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []
    for h, label in tracked().items():
        got = await fetch_route(f"/twitter/user/{h}", h, retries=1,
                                twexapi_fallback=lambda h=h: _fetch_twexapi_user(h))
        for r in got[: max(1, limit_per_account)]:
            r["label"] = label
            rows.append(r)
        if not got:
            errors.append({"handle": h, "label": label, "error": "aucun post : RSSHub et TwexAPI indisponibles"})
        await asyncio.sleep(PAUSE_ENTRE_COMPTES)
    rows.sort(key=cle_date, reverse=True)
    return json.dumps({"tweets": rows, "errors": errors}, ensure_ascii=False)


@mcp.tool()
async def get_watchlist() -> str:
    """Liste des comptes X suivis (handle et label crypto)."""
    t = tracked()
    return json.dumps([{ "handle": h, "label": v } for h, v in t.items()], ensure_ascii=False)


@mcp.tool()
async def health() -> str:
    """État du serveur, de RSSHub et de la config TwexAPI (fallback)."""
    status = {"mcp": "ok", "rsshub_url": RSSHUB, "accounts_tracked": len(tracked()),
              "twexapi_configured": bool(TWEXAPI_KEY)}
    try:
        async with httpx.AsyncClient(timeout=15) as c:
            r = await c.get(f"{RSSHUB}/healthz")
            status["rsshub"] = f"HTTP {r.status_code}"
    except Exception as e:
        status["rsshub"] = f"injoignable : {e}"
    if TWEXAPI_KEY:
        # Pas d'appel reseau ici : un health ne doit pas consommer de credits TwexAPI
        # ni etre rate-limite (429) quand deux health sont appeles en parallele.
        status["twexapi"] = "cle configuree (fallback actif, non teste en health)"
    return json.dumps(status)

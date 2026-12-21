"""demcp-portfolio-mcp — Serveur MCP d'agrégation portefeuille + signaux de stratégie.

Agrège les données des autres MCP (hourly-prices, onchain, crypto-news) et calcule
des signaux de stratégie (DCA, swap) selon des règles configurables.

Nécessite les URLs des autres MCP en variables d'environnement :
  HOURLY_PRICES_URL  (ex. https://demcp-hourly-prices.onrender.com/mcp)
  ONCHAIN_URL        (ex. https://demcp-onchain-mcp.onrender.com/mcp)
  NEWS_URL (ou CRYPTO_NEWS_URL)  (ex. https://demcp-crypto-news.onrender.com/mcp)
"""
import json
import os
import time
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP

PORT = int(os.environ.get("PORT", "8080"))
mcp = FastMCP("portfolio-mcp", streamable_http_path="/mcp/portfolio")

# Dans le service unifie, si les URLs ne sont pas fournies, les appels internes
# pointent vers les sous-chemins locaux du meme process (avec le jeton si configure).
_AUTH_QS = ("?token=" + os.environ.get("AUTH_TOKEN")) if os.environ.get("AUTH_TOKEN") else ""
_INTERNAL_BASE = f"http://127.0.0.1:{PORT}"
HOURLY_URL = os.environ.get("HOURLY_PRICES_URL") or f"{_INTERNAL_BASE}/mcp/prix{_AUTH_QS}"
ONCHAIN_URL = os.environ.get("ONCHAIN_URL") or f"{_INTERNAL_BASE}/mcp/onchain{_AUTH_QS}"
NEWS_URL = os.environ.get("NEWS_URL") or os.environ.get("CRYPTO_NEWS_URL") or f"{_INTERNAL_BASE}/mcp/news{_AUTH_QS}"

# Portefeuille de l'utilisateur : symbole -> {amount, avg_price}
# Modifiable via env PORTFOLIO_JSON ou valeurs par défaut.
DEFAULT_PORTFOLIO = {
    "BTC": {"amount": 0.0, "avg_price": 0.0},
    "ETH": {"amount": 0.0, "avg_price": 0.0},
    "SOL": {"amount": 0.0, "avg_price": 0.0},
    "INJ": {"amount": 0.0, "avg_price": 0.0},
    "AKT": {"amount": 0.0, "avg_price": 0.0},
    "ATOM": {"amount": 0.0, "avg_price": 0.0},
    "FET": {"amount": 0.0, "avg_price": 0.0},
    "ARB": {"amount": 0.0, "avg_price": 0.0},
}

CACHE: dict[str, tuple[float, Any]] = {}
TTL = 300


def portfolio() -> dict[str, dict[str, float]]:
    raw = os.environ.get("PORTFOLIO_JSON", "")
    if raw:
        try:
            return json.loads(raw)
        except Exception:
            pass
    return dict(DEFAULT_PORTFOLIO)


def _parse_rpc_payload(r) -> dict:
    """Accepte une reponse JSON ou un flux SSE (lignes 'data: {...}')."""
    ct = r.headers.get("content-type", "")
    if "text/event-stream" in ct:
        for line in r.text.splitlines():
            if line.startswith("data:"):
                return json.loads(line[5:].strip())
        raise ValueError("flux SSE sans ligne data")
    return r.json()


async def _call_mcp(url: str, tool: str, args: dict[str, Any]) -> Any:
    """Appelle un autre serveur MCP (streamable HTTP stateful) :
    initialize -> notifications/initialized -> tools/call avec Mcp-Session-Id."""
    if not url:
        return {"error": "URL MCP non configuree"}
    key = f"{url}:{tool}:{json.dumps(args, sort_keys=True)}"
    now = time.time()
    if key in CACHE and now - CACHE[key][0] < TTL:
        return CACHE[key][1]
    try:
        async with httpx.AsyncClient(timeout=60) as c:
            headers = {"Accept": "application/json, text/event-stream",
                       "Content-Type": "application/json"}
            r = await c.post(url, headers=headers, json={
                "jsonrpc": "2.0", "id": 0, "method": "initialize",
                "params": {"protocolVersion": "2025-03-26", "capabilities": {},
                           "clientInfo": {"name": "demcp-unifie", "version": "1.0.0"}}
            })
            sid = r.headers.get("mcp-session-id")
            if sid:
                headers["Mcp-Session-Id"] = sid
                await c.post(url, headers=headers, json={
                    "jsonrpc": "2.0", "method": "notifications/initialized"})
            r = await c.post(url, headers=headers, json={
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": tool, "arguments": args}
            })
            data = _parse_rpc_payload(r)
            if sid:
                try:
                    await c.delete(url, headers={"Mcp-Session-Id": sid})
                except Exception:
                    pass
            result = data.get("result", {})
            text = result.get("content", [{}])[0].get("text", "{}")
            parsed = json.loads(text)
            CACHE[key] = (now, parsed)
            return parsed
    except Exception as e:
        return {"error": f"{tool}: {str(e)[:120]}"}


@mcp.tool()
async def get_portfolio_overview() -> str:
    """Vue d'ensemble du portefeuille : prix actuels, indicateurs, PnL latents par token.
    Agrège hourly-prices (prix + indicateurs) et calcule la performance."""
    pf = portfolio()
    symbols = ",".join(pf.keys())
    indicators = await _call_mcp(HOURLY_URL, "get_indicators_batch", {"symbols": symbols, "hours": 200})
    prices = await _call_mcp(HOURLY_URL, "get_hourly_batch", {"symbols": symbols, "hours": 48})
    rows = []
    total_value = 0.0
    total_cost = 0.0
    for sym, pos in pf.items():
        amt = pos.get("amount", 0)
        avg = pos.get("avg_price", 0)
        ind = (indicators.get("indicators", {}) or {}).get(sym, {})
        batch = (prices.get("batch", {}) or {}).get(sym, {})
        price = ind.get("last_close") or (batch.get("candles", [{}])[-1].get("c") if batch.get("candles") else None)
        value = amt * price if price and amt else 0
        cost = amt * avg if avg and amt else 0
        pnl_pct = round((price / avg - 1) * 100, 2) if price and avg else None
        total_value += value
        total_cost += cost
        rows.append({
            "symbol": sym, "amount": amt, "avg_price": avg,
            "current_price": price, "value": round(value, 2),
            "pnl_pct": pnl_pct, "rsi14_h": ind.get("rsi14_h"),
            "chg_24h_pct": ind.get("chg_24h_pct"),
            "weight_pct": round(value / total_value * 100, 1) if total_value else 0
        })
    rows.sort(key=lambda x: x["value"], reverse=True)
    total_pnl = round((total_value / total_cost - 1) * 100, 2) if total_cost else None
    return json.dumps({
        "portfolio": rows,
        "total_value_usd": round(total_value, 2),
        "total_cost_usd": round(total_cost, 2),
        "total_pnl_pct": total_pnl,
        "sources": {"hourly": bool(HOURLY_URL), "onchain": bool(ONCHAIN_URL), "news": bool(NEWS_URL)}
    }, ensure_ascii=False)


@mcp.tool()
async def get_strategy_signals(dca_threshold_rsi: float = 30.0,
                                swap_threshold_pnl: float = -20.0) -> str:
    """Signaux de stratégie pour le portefeuille :
    - DCA : tokens avec RSI < dca_threshold_rsi (zone de survente) → proposition d'achat
    - SWAP : tokens avec PnL < swap_threshold_pnl (positions perdantes) → proposition de swap
    - ALERTE : tokens avec RSI > 70 (surachat) → possible prise de profit
    """
    pf = portfolio()
    symbols = ",".join(pf.keys())
    indicators = await _call_mcp(HOURLY_URL, "get_indicators_batch", {"symbols": symbols, "hours": 200})
    ind = indicators.get("indicators", {}) or {}
    dca_candidates = []
    swap_candidates = []
    overbought = []
    for sym, pos in pf.items():
        data = ind.get(sym, {})
        rsi = data.get("rsi14_h")
        pnl = None
        price = data.get("last_close")
        avg = pos.get("avg_price", 0)
        if price and avg:
            pnl = round((price / avg - 1) * 100, 2)
        entry = {"symbol": sym, "rsi14_h": rsi, "price": price,
                 "pnl_pct": pnl, "chg_24h_pct": data.get("chg_24h_pct"),
                 "weight_pct": None}
        if rsi is not None and rsi < dca_threshold_rsi:
            dca_candidates.append({**entry, "signal": "DCA_BUY", "reason": f"RSI {rsi} < {dca_threshold_rsi} (survente)"})
        if pnl is not None and pnl < swap_threshold_pnl:
            swap_candidates.append({**entry, "signal": "SWAP_REVIEW", "reason": f"PnL {pnl}% < {swap_threshold_pnl}% (position perdante)"})
        if rsi is not None and rsi > 70:
            overbought.append({**entry, "signal": "TAKE_PROFIT", "reason": f"RSI {rsi} > 70 (surachat)"})
    return json.dumps({
        "dca_candidates": dca_candidates,
        "swap_candidates": swap_candidates,
        "overbought_alerts": overbought,
        "thresholds": {"dca_rsi": dca_threshold_rsi, "swap_pnl": swap_threshold_pnl},
        "disclaimer": "Signaux indicateurs uniquement, pas de conseil financier."
    }, ensure_ascii=False)


@mcp.tool()
async def get_portfolio_news(limit: int = 10) -> str:
    """Actualités récentes sur les tokens du portefeuille (via crypto-news search_news)."""
    pf = portfolio()
    rows = []
    errors = []
    for sym in pf.keys():
        news = await _call_mcp(NEWS_URL, "search_news", {"keyword": f"{sym} crypto", "limit": limit})
        if "error" in news:
            errors.append(f"{sym}: {news['error'][:80]}")
        else:
            for article in news if isinstance(news, list) else []:
                rows.append({"symbol": sym, **article})
    return json.dumps({"news": rows[:limit * len(pf)], "errors": errors}, ensure_ascii=False)


@mcp.tool()
async def get_onchain_summary() -> str:
    """Résumé on-chain du portefeuille (soldes BTC, EVM, Solana, Cosmos via onchain-mcp)."""
    btc = await _call_mcp(ONCHAIN_URL, "get_btc_portfolio", {})
    evm = await _call_mcp(ONCHAIN_URL, "get_evm_native", {"chain": "arbitrum"})
    sol = await _call_mcp(ONCHAIN_URL, "get_solana_native", {})
    cosmos = await _call_mcp(ONCHAIN_URL, "get_cosmos_balances", {"chain": "injective"})
    return json.dumps({
        "btc": btc, "evm_arbitrum": evm, "solana": sol, "cosmos_injective": cosmos,
        "source": "onchain-mcp"
    }, ensure_ascii=False)


@mcp.tool()
async def health() -> str:
    """État du serveur et des connexions aux autres MCP."""
    return json.dumps({
        "mcp": "ok",
        "hourly_prices_url": HOURLY_URL or "non configure",
        "onchain_url": ONCHAIN_URL or "non configure",
        "news_url": NEWS_URL or "non configure",
        "portfolio_tokens": list(portfolio().keys())
    })

from typing import Any
import httpx
import json
import time
from mcp.server.fastmcp import FastMCP

# Initialize Defillama mcp server
mcp = FastMCP("defillama-mcp", streamable_http_path="/mcp/defillama")

# Constants
DEFI_API_BASE = "https://api.llama.fi"
COIN_API_BASE = "https://coins.llama.fi"
YIELDS_API_BASE = "https://yields.llama.fi"
USER_AGENT = "DEFI-MCP/1.0"

@mcp.tool(
    description="Retrieve a list of all DeFi protocols from DeFi Llama, limited to the first 20 results"
)
async def get_protocols() -> dict[Any, Any]:
    """Get all protocols from defillama.
    """
    url = f"{DEFI_API_BASE}/protocols"
    data = await make_request(url)

    return data[:20]

@mcp.tool(
    description="Get Total Value Locked (TVL) information for a specific DeFi protocol"
)
async def get_protocol_tvl(protocol: str) -> dict[Any, Any]:
    """Get a defi protocol tvl from defillama

    Args:
        protocol: protocol name

    Example:
        - protocol="aave" - Returns TVL data for Aave protocol across different chains
        - protocol="uniswap" - Returns TVL data for Uniswap protocol across different chains
    """
    url = f"{DEFI_API_BASE}/protocol/{protocol}"
    data = await make_request(url)
    return data["currentChainTvls"]

@mcp.tool(
    description="Retrieve historical Total Value Locked (TVL) data for a specific blockchain"
)
async def get_chain_tvl(chain: str) -> dict[Any, Any]:
    """Get a chain's tvl

    Args:
        chain: chain name

    Example:
        - chain="ethereum" - Returns historical TVL data for Ethereum blockchain
        - chain="bsc" - Returns TVL data for Binance Smart Chain
    """
    url = f"{DEFI_API_BASE}/v2/historicalChainTvl/{chain}"
    data = await make_request(url)
    return data[:30]

@mcp.tool(
    description="Get current price information for a specific token, for example token=ethereum:0xdF574c24545E5FfEcb9a659c229253D4111d87e1 token=coingecko:ethereum"
)
async def get_token_prices(token: str) -> dict[Any, Any]:
    """Get a token's price

    Args:
        token: token name
    Example:
        - token="ethereum:0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2" - Returns price information for WETH token
        - token="bsc:0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c" - Returns price information for WBNB token
    """
    url = f"{COIN_API_BASE}/prices/current/{token}"
    data = await make_request(url)
    return data

@mcp.tool(
    description="Retrieve DeFi pools with yields (APR/APY), filterable by protocol, chain or token symbol, sorted by TVL"
)
async def get_pools(protocol: str = "", chain: str = "", symbol: str = "", limit: int = 20) -> list[dict[str, Any]]:
    """Get pools with yields from defillama, with optional filters.

    Args:
        protocol: protocol name (partial match), e.g. "hyperliquid"
        chain: chain name, e.g. "solana"
        symbol: token symbol, e.g. "SOL"
        limit: max number of results (default 20)

    Example:
        - protocol="hyperliquid" - Returns Hyperliquid pools sorted by TVL
        - symbol="SOL" - Returns all pools where SOL is the main token
    """
    url = f"{YIELDS_API_BASE}/pools"
    data = await make_request(url)
    if data is None:
        return []
    pools = data.get("data", []) if isinstance(data, dict) else data

    p, c, s = protocol.lower(), chain.lower(), symbol.upper()
    pools = [x for x in pools
             if (not p or p in str(x.get("project", "")).lower())
             and (not c or c == str(x.get("chain", "")).lower())
             and (not s or s == str(x.get("symbol", "")).upper())]
    pools.sort(key=lambda x: x.get("tvlUsd") or 0, reverse=True)

    keys = ("project", "chain", "symbol", "tvlUsd", "apy", "apyMean30d",
            "apyBase", "apyReward", "ilRisk", "exposure", "stablecoin")
    return [{k: x.get(k) for k in keys} for x in pools[:max(1, min(limit, 50))]]


@mcp.tool(
    description="Get detailed information about a specific liquidity pool by its ID")
async def get_pool_tvl(pool: str) -> dict[str, Any]:
    """Get a pool's tvl from defillama.

    Args:
        pool: pool id

    Example:
        - pool="747c1d2a-c668-4682-b9f9-296708a3dd90" - Returns detailed data for the specified pool
        - pool="2cbc5e8f-b7ef-4568-8e8e-1a7543af4e5f" - Returns detailed data for the specified pool
    """
    url = f"{YIELDS_API_BASE}/chart/{pool}"
    data = await make_request(url)
    if isinstance(data, dict) and 'data' in data:
        return data['data'][:30]
    return data[:30]


async def make_request(url: str) -> dict[Any, Any] | None:
    """Make a request to the API with proper error handling."""
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json"
    }
    async with httpx.AsyncClient() as client:
        try:
            response = await client.get(url, headers=headers, timeout=60.0)
            response.raise_for_status()
            return response.json()
        except Exception as e:
            print(f"Error making request to {url}: {str(e)}")
            return None

# Compatibilite entre versions de la librairie mcp
if not hasattr(mcp, "streamable_http_app") and hasattr(mcp, "sse_app"):
    mcp.streamable_http_app = mcp.sse_app
@mcp.tool()
async def get_fees(protocol: str = "hyperliquid") -> str:
    """Revenus d'un protocole : frais, revenus, part protocole (24h, 7j, 30j, 1 an). protocol = slug (ex: hyperliquid)."""
    data = await make_request(f"https://api.llama.fi/summary/fees/{protocol}")
    if data is None:
        return json.dumps({"error": f"fees indisponibles pour {protocol}"})
    keys = ["total24h", "total7d", "total30d", "total1y", "fees24h", "fees30d",
            "revenue24h", "revenue30d", "protocolRevenue24h", "protocolRevenue30d",
            "total24hChange", "total30dChange"]
    return json.dumps({k: data.get(k) for k in keys if data.get(k) is not None})

@mcp.tool()
async def get_fees_overview(limit: int = 20) -> str:
    """Classement des protocoles par revenus (frais 24h/30j). limit = nombre de protocoles retournes."""
    data = await make_request("https://api.llama.fi/overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true&dataType=totalfees")
    if data is None:
        data = await make_request("https://api.llama.fi/overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true&dataType=totalfees")
    if data is None or not isinstance(data, dict):
        return json.dumps({"error": "API fees_overview indisponible, reessayer plus tard"})
    rows = []
    for p in data.get("protocols", [])[:limit]:
        rows.append({"name": p.get("name"), "total24h": p.get("total24h"),
                     "total30d": p.get("total30d"),
                     "change1d": p.get("change1d"), "change30d": p.get("change30d")})
    return json.dumps(rows)

@mcp.tool()
async def get_emissions(protocol: str = "hyperliquid") -> str:
    """Deblocages de tokens d'un protocole : montants et dates a venir. protocol = slug."""
    data = await make_request(f"https://api.llama.fi/emissions/{protocol}")
    if data is None:
        data = await make_request(f"https://api.llama.fi/emission/{protocol}")
    if data is None:
        return json.dumps({"error": f"emissions indisponibles pour {protocol}"})
    items = data.get("emissions", []) if isinstance(data, dict) else data
    rows = []
    for item in items or []:
        if isinstance(item, dict):
            rows.append({k: item.get(k) for k in ["datetime", "token", "unlockedSupply", "lockedSupply", "amount", "symbol"] if item.get(k) is not None})
    return json.dumps(rows[-50:])

@mcp.tool()
async def get_stablecoins() -> str:
    """Liste des stablecoins : symbole, circulation, ancrage, mecanisme."""
    data = await make_request("https://stablecoins.llama.fi/stablecoins?includePrices=false")
    rows = []
    for s in data.get("peggedAssets", []):
        rows.append({"symbol": s.get("symbol"), "name": s.get("name"),
                     "circulating": s.get("circulating"), "pegType": s.get("pegType"),
                     "pegMechanism": s.get("pegMechanism")})
    return json.dumps(rows[:50])

@mcp.tool()
async def get_stablecoin_chains() -> str:
    """Repartition des stablecoins par chaine : circulation en USD."""
    data = await make_request("https://stablecoins.llama.fi/stablecoinchains")
    rows = [{"chain": c.get("name"), "totalCirculatingUSD": c.get("totalCirculatingUSD"),
             "totalCirculatingUSDChange30d": c.get("totalCirculatingUSDChange30d")} for c in data]
    return json.dumps(rows)

@mcp.tool()
async def get_chain_tvl_current() -> str:
    """Classement instantane des chaines par TVL actuelle."""
    data = await make_request("https://api.llama.fi/v2/chains")
    rows = [{"chain": c.get("name"), "tvl": c.get("tvl"),
             "tokenSymbol": c.get("tokenSymbol")} for c in data]
    return json.dumps(rows[:30])

@mcp.tool()
async def get_options() -> str:
    """Options crypto par protocole : open interest et volumes."""
    data = await make_request("https://api.llama.fi/overview/options")
    rows = []
    for p in data.get("protocols", []):
        rows.append({"name": p.get("name"), "total24h": p.get("total24h"),
                     "notional24h": p.get("notional24h"), "openInterest": p.get("openInterest")})
    return json.dumps(rows)

@mcp.tool()
async def get_holders(chain: str = "solana") -> str:
    """Principaux detenteurs d'une chaine (top adresses)."""
    data = await make_request(f"https://api.llama.fi/holders?chains={chain}")
    if data is None:
        return json.dumps({"error": f"holders indisponible pour {chain}"})
    items = data if isinstance(data, list) else data.get("holders", [])
    rows = []
    for h in (items or [])[:20]:
        rows.append({k: h.get(k) for k in ["address", "balance", "label"] if h.get(k) is not None})
    return json.dumps(rows)

@mcp.tool()
async def get_stablecoin_history(days: int = 365, chain: str = "") -> str:
    """Historique de la supply de stablecoins en USD (peggedUSD).
    days = profondeur en jours (max 1095).
    chain optionnel (ex 'ethereum') : serie de la chaine ; sans chain : somme des 12 principales chaines.
    Donne de calibration des flux contre les transitions de regime."""
    d = max(7, min(1095, int(days)))

    def _d(ts):
        try:
            return time.strftime("%Y-%m-%d", time.gmtime(int(ts)))
        except Exception:
            return ts

    if chain:
        data = await make_request(f"https://stablecoins.llama.fi/stablecoincharts/{chain}")
        if data is None:
            return json.dumps({"error": f"stablecoincharts indisponible pour {chain}, reessayer plus tard"})
        rows = []
        for x in data:
            t = x.get("totalCirculatingUSD")
            val = t.get("peggedUSD") if isinstance(t, dict) else t
            rows.append({"date": _d(x.get("date")), "totalCirculatingUSD": val})
        return json.dumps(rows[-d:])
    chains = ["Ethereum", "BSC", "Tron", "Arbitrum", "Solana", "Avalanche",
              "Polygon", "Base", "Optimism", "Fantom", "Sui", "Injective"]
    totals = {}
    ok_chains = []
    for ch in chains:
        data = await make_request(f"https://stablecoins.llama.fi/stablecoincharts/{ch}")
        if data is None:
            continue
        ok_chains.append(ch)
        for x in data:
            t = x.get("totalCirculatingUSD")
            val = t.get("peggedUSD") if isinstance(t, dict) else t
            if val is None:
                continue
            k = _d(x.get("date"))
            totals[k] = totals.get(k, 0.0) + float(val)
    if not ok_chains:
        return json.dumps({"error": "stablecoincharts indisponible, reessayer plus tard"})
    rows = [{"date": k, "totalCirculatingUSD": totals[k]} for k in sorted(totals)]
    return json.dumps(rows[-d:])


@mcp.tool()
async def get_global_tvl_history(days: int = 365) -> str:
    """Historique de la TVL DeFi globale (api.llama.fi/charts). days = profondeur (max 1825).
    Proxy macro on-chain pour la calibration des transitions de regime."""
    d = max(7, min(1825, int(days)))
    data = await make_request("https://api.llama.fi/charts")
    if data is None:
        return json.dumps({"error": "charts indisponible, reessayer plus tard"})
    rows = []
    for x in data[-d:]:
        ts = x.get("date")
        try:
            dts = time.strftime("%Y-%m-%d", time.gmtime(int(ts)))
        except Exception:
            dts = ts
        rows.append({"date": dts, "tvl": x.get("totalLiquidityUSD")})
    return json.dumps(rows)

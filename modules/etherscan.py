"""demcp-etherscan-mcp — Serveur MCP perso pour l'API Etherscan V2 (ta clé API).

Clé dans la variable d'environnement ETHERSCAN_API_KEY (Render).
API V2 multichain : chainid=1 (Ethereum), 42161 (Arbitrum), 137 (Polygon), 56 (BNB), 10 (Optimism), 8453 (Base).
"""
import json
import os
import time
import urllib.request
import urllib.error
from typing import Any

from mcp.server.fastmcp import FastMCP

mcp = FastMCP("etherscan-mcp", streamable_http_path="/mcp/etherscan")

API_KEY = os.environ.get("ETHERSCAN_API_KEY", "")
BASE = "https://api.etherscan.io/v2/api"

CHAINS = {
    "ethereum": 1, "mainnet": 1,
    "arbitrum": 42161, "polygon": 137, "bnb": 56, "bsc": 56,
    "optimism": 10, "base": 8453, "linea": 59144,
}


def _api(chain: str, module: str, action: str, **params) -> Any:
    if not API_KEY:
        return {"error": "ETHERSCAN_API_KEY non configurée côté serveur"}
    cid = CHAINS.get(chain.lower())
    if cid is None:
        return {"error": f"chain inconnue: {chain} (dispo: {list(CHAINS)})"}
    q = {"chainid": cid, "module": module, "action": action, "apikey": API_KEY, **params}
    url = BASE + "?" + "&".join(f"{k}={v}" for k, v in q.items())
    req = urllib.request.Request(url, headers={"User-Agent": "demcp-etherscan/1.0"})
    last = None
    for wait in (0, 2, 5):
        if wait:
            time.sleep(wait)
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                d = json.loads(r.read().decode())
            if d.get("status") == "1":
                return d.get("result")
            msg = str(d.get("result", d.get("message", "?")))
            if "rate limit" in msg.lower() or "Max rate limit" in msg:
                last = Exception(f"rate limit Etherscan: {msg[:100]}")
                continue
            return {"error": f"Etherscan {module}/{action}: {msg[:200]}"}
        except urllib.error.HTTPError as e:
            if e.code == 429:
                last = e
                continue
            return {"error": f"HTTP {e.code}: {str(e)[:100]}"}
    return {"error": f"rate limit Etherscan après retries: {str(last)[:100]}"}


@mcp.tool()
def get_native_balance(address: str, chain: str = "ethereum") -> dict:
    """Solde natif (ETH/BNB...) d'une adresse. chain: ethereum, arbitrum, polygon, bnb, optimism, base, blast, linea."""
    r = _api(chain, "account", "balance", address=address, tag="latest")
    if isinstance(r, dict) and "error" in r:
        return r
    wei = int(r) if isinstance(r, str) and r.isdigit() else 0
    return {"chain": chain.lower(), "address": address, "wei": wei, "native": wei / 1e18}


@mcp.tool()
def get_transactions(address: str, chain: str = "ethereum", limit: int = 25) -> dict:
    """Transactions récentes d'une adresse (externe). limit <= 100."""
    n = max(1, min(100, int(limit)))
    r = _api(chain, "account", "txlist", address=address, startblock=0, endblock=99999999,
             page=1, offset=n, sort="desc")
    if isinstance(r, dict) and "error" in r:
        return r
    rows = [{
        "hash": t.get("hash"), "from": t.get("from"), "to": t.get("to"),
        "value_eth": round(int(t.get("value", 0)) / 1e18, 8),
        "time": time.strftime("%Y-%m-%dT%H:%M", time.gmtime(int(t.get("timeStamp", 0)))),
        "status": "ok" if t.get("isError") == "0" else "erreur",
    } for t in (r or [])]
    return {"chain": chain.lower(), "address": address, "count": len(rows), "transactions": rows}


@mcp.tool()
def get_token_transfers(address: str, contract: str = "", chain: str = "ethereum", limit: int = 25) -> dict:
    """Transferts de tokens ERC-20 d'une adresse. contract vide = tous les contrats."""
    n = max(1, min(100, int(limit)))
    params = {"address": address, "page": 1, "offset": n, "sort": "desc"}
    if contract:
        params["contractaddress"] = contract
    r = _api(chain, "account", "tokentx", **params)
    if isinstance(r, dict) and "error" in r:
        return r
    rows = [{
        "hash": t.get("hash"), "contract": t.get("contractAddress"),
        "symbol": t.get("tokenSymbol"), "name": t.get("tokenName"),
        "from": t.get("from"), "to": t.get("to"),
        "value": t.get("value"), "decimals": t.get("tokenDecimal"),
        "time": time.strftime("%Y-%m-%dT%H:%M", time.gmtime(int(t.get("timeStamp", 0)))),
    } for t in (r or [])]
    return {"chain": chain.lower(), "address": address, "count": len(rows), "transfers": rows}


@mcp.tool()
def get_token_balance(address: str, contract: str, chain: str = "ethereum") -> dict:
    """Solde d'un token ERC-20 (balanceOf) via eth_call — PAS le plan payant getTokenBalance."""
    if not contract.lower().startswith("0x") or len(contract) != 42:
        return {"error": "contract invalide (0x... 42 caractères)"}
    data = "0x70a08231" + "0" * 24 + address.lower().replace("0x", "")
    r = _api(chain, "proxy", "eth_call", to=contract, data=data, tag="latest")
    if isinstance(r, dict) and "error" in r:
        return r
    raw = int(r, 16) if isinstance(r, str) and r.startswith("0x") else 0
    dec_r = _api(chain, "proxy", "eth_call", to=contract, data="0x313ce567", tag="latest")
    dec = int(dec_r, 16) if isinstance(dec_r, str) and dec_r.startswith("0x") else 18
    return {"chain": chain.lower(), "contract": contract, "raw": raw, "decimals": dec,
            "balance": raw / (10 ** dec) if dec else raw}


@mcp.tool()
def get_logs(address: str, topic0: str, from_block: int = 0, to_block: int = 99999999, chain: str = "ethereum") -> dict:
    """Logs filtrés (getLogs). address = contrat émetteur, topic0 = signature événement. Max 1000 résultats."""
    r = _api(chain, "logs", "getLogs", address=address, topic0=topic0,
             fromBlock=from_block, toBlock=to_block)
    if isinstance(r, dict) and "error" in r:
        return r
    rows = [{
        "block": l.get("blockNumber"), "tx": l.get("transactionHash"),
        "topic0": l.get("topics", [""])[0] if l.get("topics") else "",
        "data": (l.get("data") or "")[:66] + "...",
        "time": None,
    } for l in (r or [])[:100]]
    return {"chain": chain.lower(), "count": len(rows), "logs": rows}


@mcp.tool()
def get_gas_oracle(chain: str = "ethereum") -> dict:
    """Gas price actuel (Safe/Propose/Fast en gwei)."""
    r = _api(chain, "proxy", "eth_gasPrice")
    if isinstance(r, dict) and "error" in r:
        return r
    gwei = int(r, 16) / 1e9 if isinstance(r, str) and r.startswith("0x") else 0
    return {"chain": chain.lower(), "gas_price_gwei": round(gwei, 2)}


@mcp.tool()
def health() -> dict:
    """État du serveur et présence de la clé API."""
    return {"mcp": "ok", "api_key_configured": bool(API_KEY),
            "chains": list(CHAINS.keys())}

from typing import Any
import asyncio
import os
import httpx
import json
from datetime import datetime, timezone
from mcp.server.fastmcp import FastMCP

# Serveur MCP de lecture on-chain (adresses publiques uniquement)
mcp = FastMCP("onchain-mcp", streamable_http_path="/mcp/onchain")
USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"

# Adresses publiques de l'utilisateur (defauts, modifiables a l'appel)
_BTC_DEFAULT = [
    "bc1q3jwme9rfgqu3k4qs8a5evn62n7egdv3nsec7rw",
    "bc1q0ust40s3x3wxj93cka8wuflxen9llhah0f4gjk",
    "bc1qq868073jsn0qr4p9qq9399zvj4l92k2fxlw254",
    "bc1q5gdcq6d247h9vj3twvesmhd2e5al9u92lyd2ua",
    "bc1q46unek2fhrtkxx3s73wsqdlzg4sz0m47x9wtwm",
    "bc1qrdgpxcmmc2mlrqh0j47yyqm6jc4r48ykanh7tc",
    "bc1ql0upnlw8ske930w38q0hmpjqqxkt50te3gtntv",
    "bc1qltc4euulhsuv8gpldgjnsctfm7wjfjxhmpwhz8",
]
# Liste surchargeable sans re-deploiement : env BTC_ADDRESSES_CSV (adresses separees par virgules)
BTC_ADDRESSES = [a.strip() for a in os.environ.get("BTC_ADDRESSES_CSV", "").split(",") if a.strip()] or _BTC_DEFAULT
EVM_ADDRESS = "0x706Fc968E67F4f3ef91ffE96cD3d5218100f4668"
SOL_ADDRESS = "ALhXrgu5C8ijTK1m5UgFbZDD4kqrUawjHB3A1rYYVWCr"
COSMOS_ADDRESSES = {
    "cosmos": "cosmos1p345ydhv34q52a7ph5pya70ec882tm7kqndkk9",
    "injective": "inj1wphuj68x0a8na7gll6tv602jrqgq73ng4e3flu",
    "akash": "akash1p345ydhv34q52a7ph5pya70ec882tm7kdgq30l",
    "osmosis": "osmo1p345ydhv34q52a7ph5pya70ec882tm7kqndkk9",
}
EVM_RPCS = {
    "ethereum": "https://ethereum-rpc.publicnode.com",
    "bnb": "https://bsc-rpc.publicnode.com",
    "arbitrum": "https://arbitrum-one-rpc.publicnode.com",
    "optimism": "https://optimism-rpc.publicnode.com",
    "polygon": "https://polygon-bor-rpc.publicnode.com",
    "base": "https://base-rpc.publicnode.com",
    "blast": "https://rpc.blast.io",
    "linea": "https://linea-rpc.publicnode.com",
    "mantle": "https://mantle-rpc.publicnode.com",
}
# Fallbacks par chain si le RPC primaire est mort ou rate-limite
EVM_RPCS_FALLBACK = {
    "blast": [
        "https://blast-rpc.publicnode.com",
        "https://blastl2-mainnet.public.blastapi.io",
        "https://blast.api.onfinality.io/public",
        "https://1rpc.io/blast",
        "https://blast.din.dev/rpc",
        "https://blast.rpc.thirdweb.com",
    ],
    "base": ["https://base.publicnode.com", "https://mainnet.base.org"],
    "mantle": ["https://mantle.publicnode.com", "https://rpc.mantle.xyz"],
}
SOLANA_RPC = "https://solana-rpc.publicnode.com"
DENOM_EXPONENTS = {"inj": 18, "uatom": 6, "uinj": 18, "uakt": 6, "uosmo": 6, "ugrt": 18, "aakt": 18}

# Client HTTP global reutilise (evite de recreer un AsyncClient par requete).
# Correctif 15/12/2026 : un seul pool de connexions pour toutes les requetes.
_http_client: httpx.AsyncClient | None = None

async def _get_client() -> httpx.AsyncClient:
    global _http_client
    if _http_client is None or _http_client.is_closed:
        _http_client = httpx.AsyncClient(timeout=12.0, follow_redirects=True)
    return _http_client


async def make_json_request(url: str, payload: dict[str, Any] | None = None) -> Any:
    """Requete GET (payload=None) ou POST JSON, avec gestion d'erreur."""
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json",
               "Content-Type": "application/json"}
    client = await _get_client()
    try:
        if payload is None:
            r = await client.get(url, headers=headers)
        else:
            r = await client.post(url, headers=headers, json=payload)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        print(f"Error requesting {url}: {e}")
        return None


async def make_json_request_raw(url: str) -> Any:
    """Comme make_json_request mais propage l'exception, pour diagnostiquer les echecs."""
    # GET nu : ni Content-Type ni Accept sur un GET (les API Esplora repondent
    # 400 a un GET avec Content-Type: application/json), redirections suivies.
    client = await _get_client()
    r = await client.get(url, headers={"User-Agent": USER_AGENT})
    r.raise_for_status()
    return r.json()


# Chain IDs Etherscan V2 (multichain) pour fallback quand tous les RPC sont morts
ETHERSCAN_V2_CHAINIDS = {
    "ethereum": 1, "bnb": 56, "arbitrum": 42161, "optimism": 10,
    "polygon": 137, "base": 8453, "blast": 81457, "linea": 59144, "mantle": 5000,
}

async def evm_rpc(chain: str, method: str, params: list[Any]) -> Any:
    urls = [EVM_RPCS.get(chain.lower())] + EVM_RPCS_FALLBACK.get(chain.lower(), [])
    for url in urls:
        if not url:
            continue
        data = await make_json_request(url, {"jsonrpc": "2.0", "id": 1,
                                            "method": method, "params": params})
        if data and "result" in data:
            return data["result"]
    # Dernier recours : explorateurs Etherscan-like (pas de cle API requise, rate-limite par IP)
    # Blastscan couvre Blast nativement, Etherscan V2 couvre toutes les chains (chainid)
    if method == "eth_getBalance":
        addr = params[0]
        explorers = []
        if chain.lower() == "blast":
            explorers.append("https://api.blastscan.io/api")
        if chain.lower() in ETHERSCAN_V2_CHAINIDS:
            explorers.append(f"https://api.etherscan.io/v2/api?chainid={ETHERSCAN_V2_CHAINIDS[chain.lower()]}")
        for base in explorers:
            sep = "&" if "?" in base else "?"
            d = await make_json_request(
                f"{base}{sep}module=account&action=balance&address={addr}&tag=latest")
            if d and d.get("status") == "1" and d.get("result"):
                return hex(int(d["result"]))
    return None


def denom_display(amount: float, denom: str) -> float:
    exp = DENOM_EXPONENTS.get(denom, 6 if denom.startswith("u") else 0)
    return amount / (10 ** exp)


def denom_display_raw(amount_value: Any, denom: str) -> float:
    """Conversion en unite affichable a partir de la valeur BRUTE du LCD.

    Correctif du 14/12/2026 (v2) : le LCD Injective (Polkachu) emet parfois, pour
    de tres petites recompenses, un montant deja en unites affichables (ex.
    '0.000043910090840694', observe sur le validateur injvaloper13v0s... ;
    verifie sur le JSON brut : le total montre que le LCD lui-meme somme cette
    valeur telle quelle). Les montants normaux sont de grands entiers en base
    avec un vestige decimal (ex. '51417061559814060.000011002773845821').
    Regle : si la valeur numerique est < 1 (pure decimale), elle est deja
    affichable, on ne divise PAS par 10^exp (evite la double conversion
    4.3e-05 -> 4.3e-23) ; sinon conversion habituelle par denom_display.
    """
    try:
        amt = float(amount_value)
    except (TypeError, ValueError):
        amt = 0.0
    if abs(amt) < 1:
        return amt
    return denom_display(amt, denom)


@mcp.tool()
async def get_btc(address: str = BTC_ADDRESSES[0]) -> str:
    """Solde d'une adresse Bitcoin (mempool.space) : recus, depenses, solde en sats et BTC, nb de transactions."""
    d = None
    errs: list[str] = []
    for base in ("https://mempool.space/api/address/", "https://blockstream.info/api/address/"):
        try:
            d = await make_json_request_raw(base + address)
        except Exception as e:
            errs.append(base.split("/")[2] + ": " + str(e)[:80])
        if d and isinstance(d, dict) and "chain_stats" in d:
            break
        d = None
    if d is None:
        try:
            bc = await make_json_request_raw(f"https://api.blockcypher.com/v1/btc/main/addrs/{address}/balance")
        except Exception as e:
            bc = None
            errs.append("blockcypher: " + str(e)[:80])
        if bc and isinstance(bc, dict) and "final_balance" in bc:
            return json.dumps({"address": address, "funded_sats": None, "spent_sats": None,
                               "balance_sats": bc["final_balance"], "balance_btc": bc["final_balance"] / 1e8,
                               "tx_count": bc.get("n_tx", 0), "source": "blockcypher"})
        try:
            bc2 = await make_json_request_raw(f"https://api.blockchair.com/bitcoin/dashboards/address/{address}")
        except Exception as e:
            bc2 = None
            errs.append("blockchair: " + str(e)[:80])
        if bc2 and isinstance(bc2, dict) and bc2.get("data", {}).get(address):
            a = bc2["data"][address]["address"]
            return json.dumps({"address": address, "funded_sats": a.get("received"), "spent_sats": a.get("spent"),
                               "balance_sats": a.get("balance"), "balance_btc": a.get("balance", 0) / 1e8,
                               "tx_count": a.get("transaction_count"), "source": "blockchair"})
        try:
            bi = await make_json_request_raw(f"https://blockchain.info/rawaddr/{address}?limit=0")
        except Exception as e:
            bi = None
            errs.append("blockchain.info: " + str(e)[:80])
        if bi and isinstance(bi, dict) and "final_balance" in bi:
            return json.dumps({"address": address, "funded_sats": bi.get("total_received"), "spent_sats": bi.get("total_sent"),
                               "balance_sats": bi["final_balance"], "balance_btc": bi["final_balance"] / 1e8,
                               "tx_count": bi.get("n_tx", 0), "source": "blockchain.info"})
        try:
            sc = await make_json_request_raw(f"https://chain.so/api/v2/get_address_balance/BTC/{address}")
        except Exception as e:
            sc = None
            errs.append("sochain: " + str(e)[:80])
        if sc and isinstance(sc, dict) and sc.get("status") == "success":
            d = sc.get("data", {})
            return json.dumps({"address": address, "funded_sats": None, "spent_sats": None,
                               "balance_sats": d.get("confirmed_balance"), "balance_btc": d.get("confirmed_balance") / 1e8,
                               "tx_count": None, "source": "sochain"})
        return json.dumps({"error": "echec toutes API BTC", "detail": errs})
    cs = d.get("chain_stats", {})
    funded = cs.get("funded_txo_sum", 0)
    spent = cs.get("spent_txo_sum", 0)
    return json.dumps({"address": address, "funded_sats": funded,
                       "spent_sats": spent, "balance_sats": funded - spent,
                       "balance_btc": (funded - spent) / 1e8,
                       "tx_count": cs.get("tx_count", 0)})


@mcp.tool()
async def get_btc_portfolio() -> str:
    """Solde consolide des six adresses Bitcoin de l'utilisateur (sats, BTC, par adresse).
    Avec fallback sur blockstream.info si mempool.space est indisponible."""
    async def one_addr(a: str) -> dict:
        # Fournisseurs en parallele, 1er succes gagne (jamais de blocage 120 s :
        # timeout client 12 s, repli blockstream declenche en meme temps).
        async def via(base: str, raw: bool = False):
            try:
                if raw:
                    return await make_json_request_raw(f"{base}/api/address/{a}")
                return await make_json_request(f"{base}/api/address/{a}")
            except Exception:
                return None
        res = await asyncio.gather(
            via("https://mempool.space/api".replace("/api", "")),
            via("https://blockstream.info", raw=True),
            return_exceptions=True)
        d = next((r for r in res if isinstance(r, dict)), None)
        if d is None:
            return {"address": a, "error": "echec mempool.space et blockstream.info"}
        cs = d.get("chain_stats", {})
        bal = cs.get("funded_txo_sum", 0) - cs.get("spent_txo_sum", 0)
        return {"address": a, "balance_sats": bal, "tx_count": cs.get("tx_count", 0)}
    rows = await asyncio.gather(*(one_addr(a) for a in BTC_ADDRESSES))
    total = sum(r.get("balance_sats", 0) for r in rows)
    return json.dumps({"addresses": rows, "total_sats": total, "total_btc": total / 1e8})


@mcp.tool()
async def get_evm_native(chain: str = "arbitrum", address: str = EVM_ADDRESS) -> str:
    """Solde natif (ETH, BNB...) d'une adresse. chain : ethereum, bnb, arbitrum, optimism, polygon, base, blast, linea, mantle."""
    r = await evm_rpc(chain, "eth_getBalance", [address, "latest"])
    if r is None:
        hint = ""
        if chain.lower() == "blast":
            hint = " Tous les RPC Blast sont saturés : utiliser etherscan_e1e5.get_native_balance(chain='blast') à la place."
        return json.dumps({"error": f"echec RPC {chain}", "hint": hint.strip()} if hint else {"error": f"echec RPC {chain}"})
    wei = int(r, 16)
    return json.dumps({"chain": chain.lower(), "address": address,
                       "wei": wei, "native": wei / 1e18})


@mcp.tool()
async def get_evm_token(chain: str = "arbitrum", contract: str = "", address: str = EVM_ADDRESS) -> str:
    """Solde d'un token ERC20 par contrat. chain idem get_evm_native, contract = adresse du token."""
    if not contract:
        return json.dumps({"error": "contract requis"})
    data_bal = "0x70a08231" + "0" * 24 + address.lower().replace("0x", "")
    res = await evm_rpc(chain, "eth_call", [{"to": contract, "data": data_bal}, "latest"])
    if res is None:
        return json.dumps({"error": "echec balanceOf"})
    try:
        raw = int(res, 16)
    except (ValueError, TypeError):
        raw = 0
    dec = 0
    dres = await evm_rpc(chain, "eth_call", [{"to": contract, "data": "0x313ce567"}, "latest"])
    if dres and dres != "0x":
        try:
            dec = int(dres, 16)
        except Exception:
            dec = 0
    return json.dumps({"chain": chain.lower(), "contract": contract,
                       "raw": raw, "decimals": dec,
                       "balance": raw / (10 ** dec) if dec else raw})


@mcp.tool()
async def get_solana_native(address: str = SOL_ADDRESS) -> str:
    """Solde SOL natif d'une adresse (lamports et SOL)."""
    d = await make_json_request(SOLANA_RPC, {"jsonrpc": "2.0", "id": 1,
                                             "method": "getBalance",
                                             "params": [address]})
    if not d or "result" not in d:
        return json.dumps({"error": "echec RPC solana"})
    lam = d["result"].get("value", 0)
    return json.dumps({"address": address, "lamports": lam, "sol": lam / 1e9})


@mcp.tool()
async def get_solana_tokens(address: str = SOL_ADDRESS) -> str:
    """Tokens SPL detenus par une adresse (mint, quantite), hors soldes nuls."""
    rpcs = ["https://solana-rpc.publicnode.com",
            "https://api.mainnet-beta.solana.com",
            "https://solana.public-rpc.com",
            "https://solana.api.onfinality.io/public",
            "https://rpc.ankr.com/solana",
            "https://solana.drpc.org"]
    helius = os.environ.get("HELIUS_API_KEY", "")
    if helius:
        rpcs.insert(0, f"https://mainnet.helius-rpc.com/?api-key={helius}")
    payload = {"jsonrpc": "2.0", "id": 1,
               "method": "getTokenAccountsByOwner",
               "params": [address,
                          {"programId": "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"},
                          {"encoding": "jsonParsed"}]}
    async def try_rpc(rpc: str):
        try:
            return rpc, await asyncio.wait_for(make_json_request(rpc, payload), timeout=8)
        except Exception as e:
            return rpc, None
    results = await asyncio.gather(*(try_rpc(r) for r in rpcs))
    errs = []
    d = None
    for rpc, resp in results:
        if resp and "result" in resp:
            d = resp
            break
        errs.append(rpc + " : " + ("pas de reponse" if resp is None else json.dumps(resp.get("error", resp))[:120]))
    if d:
            rows = []
            for acc in d["result"].get("value", []):
                info = acc.get("account", {}).get("data", {}).get("parsed", {}).get("info", {})
                mint = info.get("mint", "?")
                ta = info.get("tokenAmount", {})
                amt = ta.get("uiAmount")
                if amt:
                    rows.append({"mint": mint, "amount": amt, "decimals": ta.get("decimals")})
            return json.dumps({"address": address, "tokens": rows[:30]})
    return json.dumps({"error": "echec RPC solana (5 RPC, timeout 8 s chacun)", "details": errs})


COSMOS_LCDS = {
    "cosmos": "https://cosmos-api.polkachu.com",
    "injective": "https://injective-api.polkachu.com",
    "akash": "https://akash-api.polkachu.com",
    "osmosis": "https://osmos-api.polkachu.com",
}

COSMOS_TX_RPCS = {
    "cosmos": "https://cosmos-rpc.polkachu.com",
    "injective": "https://injective-rpc.polkachu.com",
    "akash": "https://akash-rpc.polkachu.com",
    "osmosis": "https://osmosis-rpc.polkachu.com",
}


async def cosmos_lcd(chain: str) -> str | None:
    return COSMOS_LCDS.get(chain.lower())


@mcp.tool()
async def get_cosmos_balances(chain: str = "injective", address: str = "") -> str:
    """Soldes bancaires d'une adresse Cosmos (cosmos, injective, akash, osmosis), convertis."""
    addr = address or COSMOS_ADDRESSES.get(chain.lower(), "")
    if not addr:
        return json.dumps({"error": "chaine ou adresse inconnue"})
    lcd = await cosmos_lcd(chain)
    if lcd is None:
        return json.dumps({"error": "echec resolution LCD " + chain})
    d = await make_json_request(f"{lcd}/cosmos/bank/v1beta1/balances/{addr}")
    if d is None:
        return json.dumps({"error": "echec LCD " + chain})
    rows = []
    for b in d.get("balances", []):
        amt = float(b.get("amount", 0))
        den = b.get("denom", "?")
        rows.append({"denom": den, "raw": amt, "display": denom_display_raw(b.get("amount", 0), den)})
    return json.dumps({"chain": chain.lower(), "address": addr, "balances": rows})


@mcp.tool()
async def get_cosmos_staking(chain: str = "injective", address: str = "") -> str:
    """Delegations de staking d'une adresse Cosmos, par validateur."""
    addr = address or COSMOS_ADDRESSES.get(chain.lower(), "")
    if not addr:
        return json.dumps({"error": "chaine ou adresse inconnue"})
    lcd = await cosmos_lcd(chain)
    if lcd is None:
        return json.dumps({"error": "echec resolution LCD " + chain})
    d = await make_json_request(f"{lcd}/cosmos/staking/v1beta1/delegations/{addr}")
    if d is None:
        return json.dumps({"error": "echec LCD " + chain})
    rows = []
    for r in d.get("delegation_responses", []):
        dele = r.get("delegation", {})
        bal = r.get("balance", {})
        amt = float(bal.get("amount", 0))
        rows.append({"validator": dele.get("validator_address"),
                     "denom": bal.get("denom"), "raw": amt,
                     "display": denom_display_raw(bal.get("amount", 0), bal.get("denom", ""))})
    return json.dumps({"chain": chain.lower(), "address": addr, "delegations": rows})


@mcp.tool()
async def get_cosmos_rewards(chain: str = "injective", address: str = "") -> str:
    """Recompenses de staking non reclamation d'une adresse Cosmos, total et par validateur."""
    addr = address or COSMOS_ADDRESSES.get(chain.lower(), "")
    if not addr:
        return json.dumps({"error": "chaine ou adresse inconnue"})
    lcd = await cosmos_lcd(chain)
    if lcd is None:
        return json.dumps({"error": "echec resolution LCD " + chain})
    d = await make_json_request(f"{lcd}/cosmos/distribution/v1beta1/delegators/{addr}/rewards")
    if d is None:
        return json.dumps({"error": "echec LCD " + chain})
    rows = []
    for r in d.get("rewards", []):
        per = []
        for x in r.get("reward", []):
            amt = float(x.get("amount", 0))
            per.append({"denom": x.get("denom"), "raw": amt,
                        "display": denom_display_raw(x.get("amount", 0), x.get("denom", ""))})
        rows.append({"validator": r.get("validator_address"), "reward": per})
    return json.dumps({"chain": chain.lower(), "address": addr,
                       "rewards": rows, "total": d.get("total")})


async def make_request(url: str) -> Any:
    return await make_json_request(url)


# Compatibilite entre versions de la librairie mcp
if not hasattr(mcp, "streamable_http_app") and hasattr(mcp, "sse_app"):
    mcp.streamable_http_app = mcp.sse_app

# ------------------------------------------------------------------
# Comptes de staking Solana (extension du 13/12/2026)
# ------------------------------------------------------------------
SOL_RPCS_STAKE = ["https://solana-rpc.publicnode.com", "https://api.mainnet-beta.solana.com"]
STAKE_DEFAUT = "BuUXhuFKYrdpzziZf5uN2ccb16sYyqJiViNU2wFqyr7x,HMXHk3hQcduB2GUNPkMZqpfpRZczkHwawPLDWoeEeRys"


@mcp.tool()
async def get_solana_stake(accounts: str = "") -> str:
    """Soldes et délégations des comptes de staking Solana. accounts : adresses de stake accounts séparées par virgule ; vide = les deux comptes Overclock de l'utilisateur."""
    accs = [a.strip() for a in (accounts or STAKE_DEFAUT).split(",") if a.strip()]
    resultats = []
    for acc in accs:
        payload = {"jsonrpc": "2.0", "id": 1, "method": "getAccountInfo", "params": [acc, {"encoding": "jsonParsed"}]}
        data = None
        erreurs = []
        for rpc in SOL_RPCS_STAKE:
            try:
                client = await _get_client()
                resp = await client.post(rpc, json=payload)
                resp.raise_for_status()
                body = resp.json()
                if "error" in body:
                    erreurs.append(f"{rpc}: {body['error']}")
                    continue
                data = body
                break
            except Exception as e:
                erreurs.append(f"{rpc}: {e}")
        if data is None:
            resultats.append({"compte": acc, "erreur": erreurs})
            continue
        val = data.get("result", {}).get("value", {}) or {}
        lamports = val.get("lamports")
        bloc = val.get("data") or {}
        parsed = bloc.get("parsed", {}) if bloc.get("program") else {}
        if parsed.get("type") != "stake":
            resultats.append({"compte": acc, "type": parsed.get("type", "inconnu"), "lamports": lamports})
            continue
        stake_info = parsed.get("info", {})
        delegation = stake_info.get("stake", {}).get("delegation", {})
        authorized = stake_info.get("meta", {}).get("authorized", {})
        resultats.append({
            "compte": acc,
            "type": "stake",
            "sol_total_compte": round((lamports or 0) / 1_000_000_000, 9),
            "sol_delegue": round((delegation.get("stake") or 0) / 1_000_000_000, 9),
            "validateur_vote": delegation.get("voter"),
            "activation_slot": delegation.get("activationSlot"),
            "desactivation_slot": delegation.get("deactivationSlot"),
            "actif": delegation.get("deactivationSlot", 0) == 0,
            "autorise_staker": authorized.get("staker"),
            "autorise_withdrawer": authorized.get("withdrawer"),
        })
    return json.dumps({"comptes": resultats, "source": "RPC public Solana, getAccountInfo jsonParsed"})



# ------------------------------------------------------------------
# Détection de mouvements Solana et Cosmos (extension du 13/12/2026, v4)
# ------------------------------------------------------------------
@mcp.tool()
async def get_solana_transactions(address: str = SOL_ADDRESS, limit: int = 50, depuis: str = "") -> str:
    """Transactions d'une adresse Solana (signatures, dates, statut) : les limit plus récentes, ou en remontant jusqu'à la date ISO depuis (pagination, max 5 pages)."""
    n = max(1, min(int(limit), 100))
    seuil = None
    if depuis:
        try:
            seuil = datetime.fromisoformat(depuis.replace("Z", "+00:00")).timestamp()
        except Exception:
            return json.dumps({"error": "parametre depuis invalide (format ISO attendu, ex. 2024-01-01)"})
    rows = []
    curseur = None
    erreurs = []
    for _ in range(5):
        params = [address, {"limit": n}] if curseur is None else [address, {"limit": n, "before": curseur}]
        payload = {"jsonrpc": "2.0", "id": 1, "method": "getSignaturesForAddress", "params": params}
        data = None
        lot = []
        for rpc in SOL_RPCS_STAKE:
            try:
                client = await _get_client()
                resp = await client.post(rpc, json=payload)
                resp.raise_for_status()
                body = resp.json()
                if "error" in body:
                    erreurs.append(f"{rpc}: {body['error']}")
                    continue
                lot = body.get("result", [])
                if lot:
                    data = body
                    break
            except Exception as e:
                erreurs.append(f"{rpc}: {e}")
        if data is None or not lot:
            break
        for x in lot:
            ts = x.get("blockTime")
            if seuil is not None and ts and ts < seuil:
                return json.dumps({"address": address, "nb": len(rows), "transactions": rows, "tronque_a": depuis,
                                   "source": "RPC public Solana, getSignaturesForAddress pagine"})
            rows.append({"signature": x.get("signature"),
                         "date": datetime.fromtimestamp(ts, tz=timezone.utc).isoformat() if ts else None,
                         "statut": "erreur" if x.get("err") else "ok",
                         "slot": x.get("slot"),
                         "memo": x.get("memo")})
        if seuil is None and len(rows) >= n:
            break
        curseur = lot[-1].get("signature")
    if not rows and erreurs:
        return json.dumps({"error": "echec RPC solana", "detail": erreurs})
    return json.dumps({"address": address, "nb": len(rows), "transactions": rows,
                       "source": "RPC public Solana, getSignaturesForAddress pagine"})


@mcp.tool()
async def get_cosmos_transactions(chain: str = "injective", limit: int = 50, depuis: str = "") -> str:
    """Transactions envoyées par l'adresse Cosmos de la chaîne (hash, date, statut) : les limit plus récentes, ou en remontant jusqu'à la date ISO depuis (pagination, max 5 pages)."""
    addr = COSMOS_ADDRESSES.get(chain.lower(), "")
    if not addr:
        return json.dumps({"error": "chaine inconnue"})
    lcd = await cosmos_lcd(chain)
    if lcd is None:
        return json.dumps({"error": "echec resolution LCD " + chain})
    n = max(1, min(int(limit), 100))
    seuil = None
    if depuis:
        try:
            seuil = datetime.fromisoformat(depuis.replace("Z", "+00:00"))
        except Exception:
            return json.dumps({"error": "parametre depuis invalide (format ISO attendu, ex. 2024-01-01)"})
    rpc_base = COSMOS_TX_RPCS.get(chain.lower())
    rows = []
    dates_blocs = {}
    source = "RPC Tendermint Polkachu, tx_search"
    if rpc_base:
        page = 1
        while page <= 5:
            url = f"{rpc_base}/tx_search?query=%22message.sender%3D%27{addr}%27%22&per_page=50&page={page}&order_by=%22desc%22"
            d = await make_json_request(url)
            if d is None:
                break
            lot = (d.get("result") or {}).get("txs") or []
            if not lot:
                break
            for t in lot:
                code = (t.get("tx_result") or {}).get("code", 0)
                date_tx = t.get("timestamp")
                if not date_tx and rpc_base and len(dates_blocs) < 15 and str(t.get("height")) not in dates_blocs:
                    h = str(t.get("height"))
                    db = await make_json_request(f"{rpc_base}/block?height={h}")
                    dates_blocs[h] = ((db.get("result") or {}).get("block") or {}).get("header", {}).get("time")
                if not date_tx:
                    date_tx = dates_blocs.get(str(t.get("height")))
                if seuil is not None and date_tx:
                    try:
                        if datetime.fromisoformat(date_tx.replace("Z", "+00:00")) < seuil:
                            return json.dumps({"chain": chain.lower(), "address": addr, "nb": len(rows),
                                              "transactions": rows, "tronque_a": depuis, "source": source})
                    except Exception:
                        pass
                rows.append({"hash": t.get("hash"),
                             "date": date_tx,
                             "hauteur": t.get("height"),
                             "statut": "erreur" if code not in (0, "0") else "ok"})
            if seuil is None and len(rows) >= n:
                break
            page += 1
    if not rows:
        source = "LCD Polkachu, cosmos/tx/v1beta1 (repli, indexation possible desactivee)"
        url = f"{lcd}/cosmos/tx/v1beta1/txs?events=message.sender%3D%27{addr}%27&order_by=ORDER_BY_DESC&pagination.limit={n}"
        d = await make_json_request(url)
        if d is not None:
            for t in (d.get("tx_responses") or [])[:n]:
                code = t.get("code", 0)
                date_tx = t.get("timestamp")
                if seuil is not None and date_tx:
                    try:
                        if datetime.fromisoformat(date_tx.replace("Z", "+00:00")) < seuil:
                            break
                    except Exception:
                        pass
                rows.append({"hash": t.get("txhash"),
                             "date": date_tx,
                             "hauteur": t.get("height"),
                             "statut": "erreur" if code not in (0, "0") else "ok"})
    return json.dumps({"chain": chain.lower(), "address": addr, "nb": len(rows), "transactions": rows,
                      "source": source})


@mcp.tool()
async def get_btc_transactions(address: str = BTC_ADDRESSES[0]) -> str:
    """Liste des transactions d'une adresse Bitcoin (mempool.space) : txid, date, montant, statut — corroboration de l'historique."""
    d = await make_json_request(f"https://mempool.space/api/address/{address}/txs")
    if d is None:
        return json.dumps({"error": "echec mempool.space pour " + address})
    rows = []
    for tx in d[:50]:
        sens = sum((v.get("value", 0) for v in tx.get("vout", []) if address in v.get("scriptpubkey_address", "")))
        entree = sum((vin.get("prevout", {}).get("value", 0) for vin in tx.get("vin", []) if address in vin.get("prevout", {}).get("scriptpubkey_address", "")))
        ts = tx.get("status", {}).get("block_time")
        rows.append({"txid": tx.get("txid"),
                     "date": datetime.fromtimestamp(ts, tz=timezone.utc).isoformat() if ts else None,
                     "recu_sats": entree, "envoye_sats": sens,
                     "statut": "confirme" if tx.get("status", {}).get("confirmed") else "non confirme"})
    return json.dumps({"address": address, "nb": len(rows), "transactions": rows,
                       "source": "mempool.space, /address/txs"})


import os as _os
import traceback as _tb
NODEREAL_API_KEY = _os.environ.get("NODEREAL_API_KEY", "")
HYPE_ADDRESS = "0x706Fc968E67F4f3ef91ffE96cD3d5218100f4668"  # = EVM_ADDRESS (wallet HyperEVM)
ASTER_CONTRACT = "0x000Ae314E2A2172a039B26378814C252734f556A"  # contrat ASTER (BNB Chain)


@mcp.tool()
async def get_hype_balance(address: str = HYPE_ADDRESS) -> str:
    """Soldes Hyperliquid/HyperEVM (chain 999) d'une adresse : HYPE natif (RPC public
    rpc.hyperliquid.xyz/eth, eth_getBalance) + soldes spot/perps via api.hyperliquid.xyz
    (POST /info, sans cle). Remplace la lecture web hyperevmscan.io dans l'audit."""
    out = {"address": address}
    low = address.lower()  # l'API Hyperliquid exige l'adresse en minuscules (checksum refuse)
    # 1) HYPE natif via RPC public HyperEVM
    try:
        d = await make_json_request("https://rpc.hyperliquid.xyz/evm",
                                    {"jsonrpc": "2.0", "id": 1, "method": "eth_getBalance",
                                     "params": [low, "latest"]})
        if d and "result" in d:
            out["hype_native"] = int(d["result"], 16) / 1e18
        elif d is None:
            out["hype_native_error"] = "RPC hyperliquid indisponible"
    except Exception as e:
        out["hype_native_error"] = str(e)[:100]
    # 2) Soldes spot Hyperliquid (spotClearinghouseState)
    try:
        d = await make_json_request("https://api.hyperliquid.xyz/info",
                                    {"type": "spotClearinghouseState", "user": low})
        bals = [{"coin": b.get("coin"), "total": b.get("total")}
                for b in (d or {}).get("balances", []) if float(b.get("total", 0)) > 0]
        out["hl_spot"] = bals
        if d is None:
            out["hl_spot_error"] = "api.hyperliquid.xyz indisponible"
    except Exception as e:
        out["hl_spot_error"] = str(e)[:100]
    # 3) Positions perps (clearinghouseState)
    try:
        d = await make_json_request("https://api.hyperliquid.xyz/info",
                                    {"type": "clearinghouseState", "user": low})
        pos = []
        for ap in (d or {}).get("assetPositions", []):
            p = ap.get("position", {})
            if float(p.get("szi", 0)) != 0:
                pos.append({"coin": p.get("coin"), "size": p.get("szi"),
                            "entry": p.get("entryPx"), "upnl": p.get("unrealizedPnl")})
        out["hl_perps"] = pos
        out["hl_account_value"] = (d or {}).get("marginSummary", {}).get("accountValue")
        if d is None:
            out["hl_perps_error"] = "api.hyperliquid.xyz indisponible"
    except Exception as e:
        out["hl_perps_error"] = str(e)[:100]
    if "hype_native" not in out and not out.get("hl_spot") and not out.get("hl_perps"):
        out["warning"] = "aucune donnee HYPE — verifier l'adresse et la dispo des RPC/API"
    return json.dumps(out)


@mcp.tool()
async def get_optimism_transactions(address: str = EVM_ADDRESS, limit: int = 25) -> str:
    """Transactions recentes d'une adresse sur Optimism (chain 10) via Blockscout public
    optimism.blockscout.com (API REST gratuite, sans cle). Detection de mouvements SNX."""
    n = max(1, min(100, int(limit)))
    d = None
    src = None
    for host in ("https://optimism.blockscout.com", "https://blockscout.optimism.io"):
        url = f"{host}/api/v2/addresses/{address}/transactions?limit={n}"
        d = await make_json_request(url)
        if isinstance(d, dict) and "items" in d:
            src = host
            break
        d = None
    if not isinstance(d, dict):
        # Fallback : RPC public Optimism + eth_getLogs Transfer sur le contrat SNX (in+out)
        try:
            SNX_OP = "0x8700daec35af8ff88c16bdf0418774cb3d7599b4"
            rpc = "https://mainnet.optimism.io"
            latest = await make_json_request(rpc, {"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []})
            blk = int(latest["result"], 16)
            taddr = "0x" + "0" * 24 + address.lower().replace("0x", "")
            sig = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
            logs = []
            for pos in (1, 2):
                topics = [sig, None, None]
                topics[pos] = taddr
                r = await make_json_request(rpc, {"jsonrpc": "2.0", "id": 1, "method": "eth_getLogs",
                    "params": [{"fromBlock": hex(max(0, blk - 200000)), "toBlock": "latest",
                                "address": SNX_OP, "topics": topics}]})
                if isinstance(r, dict):
                    logs.extend(r.get("result") or [])
            rows = [{"hash": lg.get("transactionHash"), "block": lg.get("blockNumber"),
                     "value_raw": lg.get("data")} for lg in logs][:n]
            return json.dumps({"chain": "optimism", "address": address, "count": len(rows),
                               "transactions": rows, "source": "optimism RPC eth_getLogs SNX (blockscout down)"})
        except Exception as e:
            return json.dumps({"error": f"blockscout down + RPC optimism echoue ({str(e)[:100]})", "chain": "optimism"})
    rows = []
    for tx in (d.get("items") or [])[:n]:
        rows.append({"hash": tx.get("hash"),
                     "time": tx.get("timestamp"),
                     "from": tx.get("from", {}).get("hash"),
                     "to": tx.get("to", {}).get("hash"),
                     "value_wei": tx.get("value"),
                     "method": tx.get("method")})
    return json.dumps({"chain": "optimism", "address": address, "count": len(rows),
                       "transactions": rows, "source": src})


@mcp.tool()
async def get_bnb_transfers(address: str = EVM_ADDRESS, limit: int = 25) -> str:
    """Transferts (externes + ERC20) d'une adresse sur BNB Chain (56) via NodeReal MegaNode
    (cle NODEREAL_API_KEY cote Render, methode nr_getAssetTransfers). Repli sans cle :
    PublicNode bsc-rpc.publicnode.com + eth_getLogs sur le contrat ASTER (Transfer)."""
    n = max(1, min(100, int(limit)))
    # 1) NodeReal nr_getAssetTransfers
    nr_error = None
    if NODEREAL_API_KEY:
        try:
            # fromBlock/toBlock en hexa requis ("latest" provoque une erreur 0% success)
            blk_req = await make_json_request(
                f"https://bsc-mainnet.nodereal.io/v1/{NODEREAL_API_KEY}",
                {"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []})
            blk = int(blk_req["result"], 16) if blk_req and "result" in blk_req else 0
            # from/to sont des filtres d'adresse de TX : jamais les deux en meme temps
            # ("from must be less than to" sinon). Deux appels, un par sens, fusionnes.
            all_rows = []
            for side in ("from", "to"):
                d = await make_json_request(
                    f"https://bsc-mainnet.nodereal.io/v1/{NODEREAL_API_KEY}",
                    {"jsonrpc": "2.0", "id": 1, "method": "nr_getAssetTransfers",
                     "params": [{"fromBlock": hex(max(0, blk - 500000)),
                                 "toBlock": hex(max(0, blk - 100)),
                                 "category": ["external", "20"],
                                 "withMetadata": False, "excludeZeroValue": True,
                                 "page": 1, "limit": n,
                                 "contract": ASTER_CONTRACT,
                                 side: address.lower()}]})
                if d and "result" in d:
                    all_rows.extend(d["result"])
                elif isinstance(d, dict):
                    nr_error = json.dumps(d.get("error", d))[:200]
            if all_rows:
                seen = set()
                rows = []
                for t in all_rows:
                    if not isinstance(t, dict):
                        continue
                    if t.get("hash") in seen:
                        continue
                    seen.add(t.get("hash"))
                    rows.append({"hash": t.get("hash"), "from": t.get("from"), "to": t.get("to"),
                                 "value": t.get("value"), "contract": t.get("contract"),
                                 "time": t.get("blockTimestamp")})
                return json.dumps({"chain": "bnb", "address": address, "count": len(rows[:n]),
                                   "transactions": rows[:n], "source": "nodereal nr_getAssetTransfers"})
        except Exception:
            nr_error = _tb.format_exc()[-300:]
    # 2) Fallback sans cle : eth_getLogs Transfer (entrants topic2 ET sortants topic1)
    #    sur le contrat ASTER via PublicNode, plage 100k blocs, filtre client des 2 sens.
    try:
        latest = await make_json_request("https://bsc-rpc.publicnode.com",
                                         {"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []})
        blk = int(latest["result"], 16)
        topic_addr = "0x" + "0" * 24 + address.lower().replace("0x", "")
        transfer_sig = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
        logs = []
        for topic_pos in (1, 2):  # sortant (topic1=from) puis entrant (topic2=to)
            topics = [transfer_sig, None, None]
            topics[topic_pos] = topic_addr
            d = await make_json_request("https://bsc-rpc.publicnode.com",
                                        {"jsonrpc": "2.0", "id": 1, "method": "eth_getLogs",
                                         "params": [{"fromBlock": hex(max(0, blk - 500000)), "toBlock": hex(blk),
                                                     "address": ASTER_CONTRACT, "topics": topics}]})
            if isinstance(d, dict):
                logs.extend(d.get("result") or [])
        seen = set()
        rows = []
        for lg in logs:
            h = lg.get("transactionHash")
            if h in seen:
                continue
            seen.add(h)
            rows.append({"hash": h, "block": lg.get("blockNumber"),
                         "value_raw": lg.get("data"),
                         "dir": "out" if (lg.get("topics") or [None, ""])[1].endswith(address.lower().replace("0x", "")) else "in"})
        rows = rows[:n]
        return json.dumps({"chain": "bnb", "address": address, "count": len(rows),
                           "transactions": rows, "source": "publicnode eth_getLogs ASTER (in+out)",
                           "nodereal_error": nr_error})
    except Exception as e:
        return json.dumps({"error": f"BNB: NodeReal et PublicNode echoues ({str(e)[:100]})",
                           "chain": "bnb", "address": address})

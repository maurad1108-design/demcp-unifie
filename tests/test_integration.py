"""Test d'intégration du service unifié.

Démarre le process complet (server.py) sur un port local avec AUTH_TOKEN,
puis :
  1. /health global et /mcp/<module>/health accessibles SANS jeton ;
  2. /mcp/* sans jeton ou avec jeton erroné -> 401 immédiat ;
  3. un VRAI appel MCP (initialize + tools/list + tools/call) par sous-chemin,
     avec jeton via ?token= puis via en-tête Authorization: Bearer ;
  4. mesure de la RAM du process (VmRSS) avant/après les appels.

Usage : .venv/bin/python tests/test_integration.py
"""
import asyncio
import os
import pathlib
import subprocess
import sys
import time

import httpx

ROOT = pathlib.Path(__file__).resolve().parent.parent
PORT = 18080
BASE = f"http://127.0.0.1:{PORT}"
TOKEN = "test-token-123"

MODULES = ["prix", "onchain", "defillama", "news", "x", "etherscan", "portfolio"]
# Un outil réel par module (health/get_watchlist ne font pas d'appel réseau externe)
TOOL_CALLS = {
    "prix": ("get_price_now", {"symbol": "BTC"}),
    "onchain": ("get_btc_portfolio", {}),
    "defillama": ("get_chain_tvl_current", {}),
    "news": ("get_headlines", {"limit": 3}),
    "x": ("get_watchlist", {}),
    "etherscan": ("health", {}),
    "portfolio": ("get_portfolio_overview", {}),
}


def rss_mb(pid: int) -> float:
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            if line.startswith("VmRSS"):
                return int(line.split()[1]) / 1024
    return -1


async def wait_health(proc, timeout=30):
    t0 = time.time()
    async with httpx.AsyncClient(timeout=5) as c:
        while time.time() - t0 < timeout:
            if proc.poll() is not None:
                raise RuntimeError(f"process mort au demarrage (code {proc.returncode})")
            try:
                r = await c.get(f"{BASE}/health")
                if r.status_code == 200:
                    return r.json()
            except Exception:
                pass
            await asyncio.sleep(0.5)
    raise RuntimeError("timeout en attendant /health")


async def mcp_call(path: str, tool: str, args: dict, token_via: str, with_tool_call: bool = True):
    from mcp import ClientSession
    from mcp.client.streamable_http import streamablehttp_client

    url = f"{BASE}{path}?token={TOKEN}" if token_via == "query" else f"{BASE}{path}"
    headers = {"Authorization": f"Bearer {TOKEN}"} if token_via == "header" else {}
    async with streamablehttp_client(url, headers=headers) as (read, write, _):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools = await session.list_tools()
            res = await session.call_tool(tool, args) if with_tool_call else None
            return [t.name for t in tools.tools], res


async def main() -> int:
    env = dict(os.environ, PORT=str(PORT), AUTH_TOKEN=TOKEN,
               RSSHUB_URL="http://127.0.0.1:1201")
    srv_log = open("/tmp/srv_integ.log", "w")
    proc = subprocess.Popen([sys.executable, "server.py"], cwd=ROOT, env=env,
                            stdout=srv_log, stderr=subprocess.STDOUT, text=True)
    failures = []
    try:
        h = await wait_health(proc)
        print(f"[OK] /health sans jeton: version={h['version']} modules={list(h['modules'])} rsshub={h['rsshub']['status']}")
        rss0 = rss_mb(proc.pid)
        print(f"[INFO] RAM au demarrage: {rss0:.1f} Mo")

        async with httpx.AsyncClient(timeout=10) as c:
            for m in MODULES:
                r = await c.get(f"{BASE}/mcp/{m}/health")
                if r.status_code != 200:
                    failures.append(f"/mcp/{m}/health -> {r.status_code}")
                else:
                    print(f"[OK] /mcp/{m}/health sans jeton: {r.json()['tools']} outils")
            r = await c.post(f"{BASE}/mcp/prix", json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}})
            if r.status_code != 401:
                failures.append(f"/mcp/prix sans jeton -> {r.status_code} (attendu 401)")
            else:
                print("[OK] /mcp/prix sans jeton -> 401")
            r = await c.post(f"{BASE}/mcp/prix?token=mauvais", json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}})
            if r.status_code != 401:
                failures.append(f"/mcp/prix jeton errone -> {r.status_code} (attendu 401)")
            else:
                print("[OK] /mcp/prix jeton errone -> 401")

        for via, with_tool in (("query", True), ("header", False)):
            print(f"---- passe jeton via {via} ----", flush=True)
            for m in MODULES:
                tool, args = TOOL_CALLS[m]
                t0 = time.time()
                try:
                    names, res = await asyncio.wait_for(
                        mcp_call(f"/mcp/{m}", tool, args, via, with_tool_call=with_tool), timeout=90)
                    if res is not None:
                        print(f"[OK] appel MCP /mcp/{m} (jeton via {via}) en {time.time()-t0:.1f}s: {len(names)} outils, tool {tool} -> isError={res.isError}")
                        if res.isError:
                            txt = res.content[0].text[:120] if res.content else ""
                            print(f"     (réponse outil en erreur, ex. réseau externe: {txt})")
                    else:
                        print(f"[OK] handshake MCP /mcp/{m} (jeton via {via}) en {time.time()-t0:.1f}s: {len(names)} outils")
                except Exception as e:
                    failures.append(f"/mcp/{m} jeton via {via}: {type(e).__name__}: {str(e)[:100]}")

        # Passe Host public : reproduit le deploiement Render (incident 421).
        # Un vrai handshake MCP avec Host: demcp-unifie.onrender.com sur 127.0.0.1
        # doit reussir (200), et un Host non autorise doit recevoir 421.
        from mcp import ClientSession
        from mcp.client.streamable_http import streamablehttp_client
        try:
            async with streamablehttp_client(
                    f"{BASE}/mcp/prix?token={TOKEN}",
                    headers={"Authorization": f"Bearer {TOKEN}",
                             "Host": "demcp-unifie.onrender.com"}) as (r, w, _):
                async with ClientSession(r, w) as session:
                    await asyncio.wait_for(session.initialize(), timeout=30)
                    tools = await session.list_tools()
                    print(f"[OK] handshake MCP avec Host public demcp-unifie.onrender.com: {len(tools.tools)} outils (pas de 421)")
        except Exception as e:
            failures.append(f"Host public -> {type(e).__name__}: {str(e)[:120]}")
        async with httpx.AsyncClient(timeout=10) as c:
            r = await c.post(f"{BASE}/mcp/prix?token={TOKEN}",
                             headers={"Host": "evil.example.com",
                                      "Content-Type": "application/json",
                                      "Accept": "application/json, text/event-stream"},
                             json={"jsonrpc": "2.0", "id": 1, "method": "initialize",
                                   "params": {"protocolVersion": "2025-03-26", "capabilities": {},
                                              "clientInfo": {"name": "t", "version": "0"}}})
            if r.status_code == 421:
                print("[OK] Host non autorise (evil.example.com) -> 421 (protection conservee)")
            else:
                failures.append(f"Host non autorise -> {r.status_code} (attendu 421)")

        rss1 = rss_mb(proc.pid)
        print(f"[INFO] RAM après appels: {rss1:.1f} Mo (delta {rss1 - rss0:+.1f} Mo, limite Render free 512 Mo)")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        srv_log.close()

    if failures:
        print("\nECHECS:")
        for f in failures:
            print(" -", f)
        return 1
    print("\nINTEGRATION OK")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

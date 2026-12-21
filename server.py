"""demcp-unifie — service MCP unifié.

Un seul process Python expose les 7 anciens serveurs demcp sur des sous-chemins :
  /mcp/prix  /mcp/onchain  /mcp/defillama  /mcp/news  /mcp/x  /mcp/etherscan  /mcp/portfolio

- chaque module est une instance FastMCP indépendante (noms d'outils inchanges) ;
- l'app racine Starlette agrege les routes des 7 sous-apps et execute leurs
  lifespans (session managers) au demarrage ;
- authentification par jeton (env AUTH_TOKEN) sur tous les chemins /mcp/* :
  en-tete "Authorization: Bearer <token>" ou parametre d'URL "?token=<token>"
  (le parametre d'URL a priorite) ; 401 immediat sinon. Les endpoints /health
  (global et par sous-chemin) restent publics.
"""
import contextlib
import os
import re

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

__version__ = "1.0.0"

from modules import defillama, etherscan, news, onchain, portfolio, prix, x

MODULES = [
    ("prix", prix.mcp),
    ("onchain", onchain.mcp),
    ("defillama", defillama.mcp),
    ("news", news.mcp),
    ("x", x.mcp),
    ("etherscan", etherscan.mcp),
    ("portfolio", portfolio.mcp),
]

# Protection anti DNS-rebinding du SDK (421 sur Host public) : on AJOUTE les hotes
# autorises au lieu de desactiver la protection. Le vrai controle d'acces reste le
# jeton AUTH_TOKEN. Les hotes locaux (localhost, 127.0.0.1, [::1]) sont toujours
# conserves : le module portfolio appelle les autres modules en interne sur
# http://127.0.0.1:$PORT/mcp/... et RSSHub est joint pareillement en local.
_ALLOWED_HOSTS_RAW = os.environ.get(
    "ALLOWED_HOSTS", "demcp-unifie.onrender.com,localhost,127.0.0.1,[::1]")
_EXTRA_HOSTS = [h.strip() for h in _ALLOWED_HOSTS_RAW.split(",") if h.strip()]
for _local in ("localhost", "127.0.0.1", "[::1]"):
    if _local not in _EXTRA_HOSTS:
        _EXTRA_HOSTS.append(_local)

for _name, _m in MODULES:
    _ts = _m.settings.transport_security
    for _h in _EXTRA_HOSTS:
        for _form in (_h, f"{_h}:*"):
            if _form not in _ts.allowed_hosts:
                _ts.allowed_hosts.append(_form)
    for _h in _EXTRA_HOSTS:
        for _o in (f"http://{_h}", f"https://{_h}"):
            if _o not in _ts.allowed_origins and f"{_o}:*" not in _ts.allowed_origins:
                _ts.allowed_origins.append(f"{_o}:*")

AUTH_TOKEN = os.environ.get("AUTH_TOKEN", "")
RSSHUB_URL = os.environ.get("RSSHUB_URL", "http://127.0.0.1:1201")
PORT = int(os.environ.get("PORT", "8080"))

_MODULE_HEALTH = re.compile(r"^/mcp/[^/]+/health$")


async def _auth_middleware(request: Request, call_next):
    path = request.url.path
    if path.startswith("/mcp/") and not _MODULE_HEALTH.match(path):
        token = request.query_params.get("token", "")
        if not token:
            auth = request.headers.get("authorization", "")
            if auth.lower().startswith("bearer "):
                token = auth[7:].strip()
        if not AUTH_TOKEN or token != AUTH_TOKEN:
            return JSONResponse({"error": "unauthorized"}, status_code=401)
    return await call_next(request)


async def _rsshub_state() -> dict:
    try:
        async with httpx.AsyncClient(timeout=5) as c:
            r = await c.get(f"{RSSHUB_URL}/healthz")
            return {"url": RSSHUB_URL, "status": f"HTTP {r.status_code}"}
    except Exception as e:
        return {"url": RSSHUB_URL, "status": f"injoignable ({type(e).__name__})"}


async def health_global(request: Request) -> JSONResponse:
    modules = {}
    for name, m in MODULES:
        try:
            tools = await m.list_tools()
            modules[name] = {"path": f"/mcp/{name}", "tools": len(tools), "status": "ok"}
        except Exception as e:
            modules[name] = {"path": f"/mcp/{name}", "status": f"erreur: {e}"}
    return JSONResponse({
        "status": "ok",
        "service": "demcp-unifie",
        "version": __version__,
        "modules": modules,
        "rsshub": await _rsshub_state(),
    })


def _module_health_handler(name: str, m):
    async def handler(request: Request) -> JSONResponse:
        try:
            tools = await m.list_tools()
            return JSONResponse({
                "status": "ok",
                "module": name,
                "path": f"/mcp/{name}",
                "version": __version__,
                "tools": len(tools),
            })
        except Exception as e:
            return JSONResponse({"status": "erreur", "module": name, "error": str(e)}, status_code=500)
    return handler


sub_apps = []
routes: list = []
for _name, _m in MODULES:
    _sub = _m.streamable_http_app()
    sub_apps.append(_sub)
    routes.extend(_sub.routes)
    routes.append(Route(f"/mcp/{_name}/health", _module_health_handler(_name, _m), methods=["GET"]))
routes.append(Route("/health", health_global, methods=["GET"]))


@contextlib.asynccontextmanager
async def lifespan(app):
    async with contextlib.AsyncExitStack() as stack:
        for sub in sub_apps:
            sub_lifespan = getattr(sub, "lifespan_context", None) or sub.router.lifespan_context
            await stack.enter_async_context(sub_lifespan(app))
        yield


app = Starlette(
    routes=routes,
    middleware=[Middleware(BaseHTTPMiddleware, dispatch=_auth_middleware)],
    lifespan=lifespan,
)


if __name__ == "__main__":
    if not AUTH_TOKEN:
        print("ATTENTION: AUTH_TOKEN absent ou vide — tous les chemins /mcp/* repondront 401 (sauf /health).", flush=True)
    uvicorn.run(app, host="0.0.0.0", port=PORT)

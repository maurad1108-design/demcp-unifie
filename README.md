# demcp-unifie

Service MCP unifié : les 7 anciens serveurs `demcp-*` Python fusionnés en **un seul
process** exposé sur des sous-chemins, plus un **RSSHub interne unique**.

| Sous-chemin | Ancien service | Outils |
|---|---|---|
| `/mcp/prix` | demcp-hourly-prices | 24 |
| `/mcp/onchain` | demcp-onchain-mcp | 16 |
| `/mcp/defillama` | demcp-defillama-mcp | 16 |
| `/mcp/news` | demcp-crypto-news | 3 |
| `/mcp/x` | demcp-x-mcp | 6 |
| `/mcp/etherscan` | demcp-etherscan-mcp | 7 |
| `/mcp/portfolio` | demcp-portfolio-mcp | 5 |

**77 outils au total, signatures strictement identiques** aux services d'origine
(vérifié par `tests/test_signatures.py` : noms + inputSchema comparés un par un).

## Architecture

- `server.py` : app Starlette racine. Agrège les routes des 7 sous-apps
  `FastMCP.streamable_http_app()` et exécute leurs 7 lifespans (session managers)
  au démarrage. Un seul port : `PORT` (Render).
- `modules/*.py` : copies conformes des serveurs d'origine (seul le constructeur
  `FastMCP` change : `streamable_http_path="/mcp/<domaine>"` ; le bloc `__main__`
  est supprimé).
- `start.sh` : démarre **une seule** instance RSSHub (port interne 1201) puis le
  service unifié sur `$PORT`. Le module `x` l'appelle en interne via `RSSHUB_URL`.
- `Dockerfile` : base `diygod/rsshub:latest` + Python/uv (même patron que
  l'ancien `demcp-x-mcp`).

## Authentification (jeton)

Tous les chemins `/mcp/*` exigent un jeton (`AUTH_TOKEN`) :
- en-tête `Authorization: Bearer <token>`, ou paramètre d'URL `?token=<token>`
  (le paramètre URL a priorité) ;
- 401 immédiat sans traitement sinon ;
- `/health` (global) et `/mcp/<domaine>/health` restent **sans jeton** (version +
  état des modules + état RSSHub, sondables pour le diagnostic).

Si `AUTH_TOKEN` est absente au démarrage : avertissement explicite dans les logs
et le service démarre quand même (les `/mcp/*` répondront 401).

## Variables d'environnement Render

| Variable | Rôle |
|---|---|
| `PORT` | fourni par Render |
| `AUTH_TOKEN` | jeton d'accès aux chemins `/mcp/*` |
| `ETHERSCAN_API_KEY` | module etherscan + DEX (prix) |
| `DEX_POOLS_JSON` | pools DEX du module prix |
| `BTC_ADDRESSES_CSV` | adresses BTC du module onchain |
| `HELIUS_API_KEY`, `NODEREAL_API_KEY` | providers Solana/EVM (onchain) |
| `TRACKED_ACCOUNTS` | comptes X suivis (module x) |
| `TWEXAPI_KEY`, `TWEXAPI_BASE` | fallback TwexAPI (module x) |
| `TWITTER_AUTH_TOKEN`, `TWITTER_CT0` | cookies passés à RSSHub (module x) |
| `RSSHUB_URL` | défaut `http://127.0.0.1:1201` |
| `PORTFOLIO_JSON` | portefeuille du module portfolio |
| `HOURLY_PRICES_URL`, `ONCHAIN_URL`, `NEWS_URL`/`CRYPTO_NEWS_URL` | optionnels ; par défaut le module portfolio appelle les sous-chemins locaux `http://127.0.0.1:$PORT/mcp/...` (avec le jeton) |

Aucun secret dans le code, les commits ou les logs.

## Endpoints de santé

- `GET /health` : version globale + état des 7 modules (nb d'outils) + état RSSHub.
- `GET /mcp/<domaine>/health` : état du module seul (testable par connecteur).

## Tests

```bash
uv venv && uv pip install -e .
.venv/bin/python -m py_compile server.py modules/*.py
.venv/bin/python tests/test_signatures.py    # non-régression des 77 signatures
.venv/bin/python tests/test_integration.py     # process complet : vrais appels MCP
                                               # par sous-chemin, tests du jeton
                                               # (401 sans/avec mauvais jeton, OK via
                                               # ?token= et via Bearer), mesure RAM
```

## Déploiement

1. Créer le service Render (web, plan free) pointant sur ce dépôt ; renseigner les
   variables d'environnement ci-dessus (dont `AUTH_TOKEN`).
2. Valider chaque module via `GET /mcp/<domaine>/health` puis un appel réel d'outil.
3. Re-pointer les connecteurs Vibe domaine par domaine vers
   `https://<service>.onrender.com/mcp/<domaine>?token=<AUTH_TOKEN>`, vérifier à
   chaque fois, puis suspendre les anciens services un par un.

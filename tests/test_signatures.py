"""Test de non-régression des signatures d'outils.

Compare, module par module, la liste des outils (nom + inputSchema JSON) entre
le serveur original (dépôt mono-service) et le module du service unifié.
Usage : .venv/bin/python tests/test_signatures.py  (depuis la racine du projet)
"""
import asyncio
import importlib.util
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

WS = pathlib.Path("/workspace")

PAIRS = [
    ("prix", WS / "github__maurad1108-design__demcp-hourly-prices/hourly.py", "modules.prix"),
    ("onchain", WS / "github__maurad1108-design__demcp-onchain-mcp/onchain.py", "modules.onchain"),
    ("defillama", WS / "github__maurad1108-design__demcp-defillama-mcp/defillama.py", "modules.defillama"),
    ("news", WS / "github__maurad1108-design__demcp-crypto-news/rss.py", "modules.news"),
    ("x", WS / "github__maurad1108-design__demcp-x-mcp/x_mcp.py", "modules.x"),
    ("etherscan", WS / "github__maurad1108-design__demcp-etherscan-mcp/etherscan_mcp.py", "modules.etherscan"),
    ("portfolio", WS / "github__maurad1108-design__demcp-portfolio-mcp/portfolio.py", "modules.portfolio"),
]


def load_module(path: pathlib.Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


async def tools_of(mcp) -> dict:
    return {t.name: json.dumps(t.inputSchema, sort_keys=True) for t in await mcp.list_tools()}


async def main() -> int:
    import importlib
    ok = True
    total = 0
    for name, orig_path, new_name in PAIRS:
        orig = load_module(orig_path, f"orig_{name}")
        new = importlib.import_module(new_name)
        a = await tools_of(orig.mcp)
        b = await tools_of(new.mcp)
        total += len(b)
        if a == b:
            print(f"[OK] {name}: {len(b)} outils identiques (noms + inputSchema)")
        else:
            ok = False
            only_a = sorted(set(a) - set(b))
            only_b = sorted(set(b) - set(a))
            changed = sorted(k for k in set(a) & set(b) if a[k] != b[k])
            print(f"[KO] {name}: orig={len(a)} nouveaux={len(b)} manquants={only_a} ajoutes={only_b} schemas_modifies={changed}")
    print(f"TOTAL: {total} outils compares, {'TOUS IDENTIQUES' if ok else 'ECARTS DETECTES'}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))

import urllib.request, urllib.error, json, time, os
from mcp.server.fastmcp import FastMCP
from typing import Any

mcp = FastMCP("hourly-prices", streamable_http_path="/mcp/prix")
CACHE = {}
CACHE_TTL = 600
# Cache long (6 h) pour les gros fetches (movers/spikes avec hours>=100) : evite de
# saturer CoinGecko en re-telechargeant les memes historiques a chaque scan.
# Correctif 16/12/2026 : les lots de 5 tokens passaient 4/5 en skipped (429).
CACHE_TTL_LONG = 6 * 3600
NEGCACHE = {}

# Deadline par appel (cahier des charges 16/12 soir) : tout appel en gros lot a un
# budget de temps; quand il est epuise, la boucle renvoie les resultats partiels
# avec incomplete=true au lieu de pendre jusqu'au timeout Render.
_CALL_DEADLINE = [0.0]

def _start_deadline(seconds: float) -> None:
    _CALL_DEADLINE[0] = time.time() + max(1.0, float(seconds))

def _deadline_left() -> float:
    if not _CALL_DEADLINE[0]:
        return 1e9
    return _CALL_DEADLINE[0] - time.time()

CG_IDS = {
    "INJ": "injective", "AKT": "akash-network", "ATOM": "cosmos", "GRT": "the-graph",
    "ANKR": "ankr", "FET": "artificial-superintelligence-alliance", "JASMY": "jasmycoin",
    "ARB": "arbitrum", "SOL": "solana", "RSR": "reserve-rights-token",
    "IO": "io-net", "HYPE": "hyperliquid", "BTC": "bitcoin", "ETH": "ethereum",
    "MLN": "enzyme", "RIO": "realio-network", "QNT": "quant-network",
    "SUI": "sui", "SEI": "sei-network", "TIA": "celestia", "ENA": "ethena",
    "ONDO": "ondo-finance", "JUP": "jupiter", "PYTH": "pyth-network", "XLM": "stellar",
    "HBAR": "hedera-hashgraph", "LINK": "chainlink", "UNI": "uniswap", "AAVE": "aave",
    "DOT": "polkadot", "AVAX": "avalanche-2", "NEAR": "near", "OP": "optimism",
    "BNB": "binancecoin", "XRP": "ripple", "ADA": "cardano", "DOGE": "dogecoin",
    "LTC": "litecoin", "TRX": "tron", "BCH": "bitcoin-cash", "ETC": "ethereum-classic",
    "FIL": "filecoin", "RENDER": "render-token", "SYRUP": "maple-finance",
    "SNX": "synthetix", "SYRUP": "maple-finance",
}

# Rate limiter global CoinGecko : le plan keyless est limite par IP partagee (~10 calls/min
# en pratique, 429 au-dela). On espace les appels CoinGecko d'au moins 6 secondes.
# Correctif 15/12/2026 : evite la "tempete de 429" qui faisait tomber le flux SSE
# sur Render (offre gratuite, budget temps depasse) lors des scans de 39 tokens.
_CG_LAST_CALL = [0.0]
_CG_MIN_INTERVAL = 10.0

# Symboles dont la paire Binance est a eviter : MLN y est en cours de delisting
# (annonce Binance de fin 2026, cote ecartee du reste du marche) ; on force CoinGecko.
FORCE_CG = {"MLN"}

def _get(url, timeout=10):
    """GET JSON avec timeout strict (10 s) et ECHEC RAPIDE sur 429/418.
    Correctif 16/12 soir (cahier des charges) : plus d'echelle de reessais qui etire
    les gros lots ; le NEGCACHE cote _fetch protege deja contre le martelage."""
    req = urllib.request.Request(url, headers={"User-Agent": "demcp-hourly/0.1"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())
def _fetch_binance(symbol, hours, interval="1h", quote="USDT"):
    # Correctif 14/12/2026 soir : cote parametrable (USDT par defaut). Si le symbole
    # se termine deja par la cote (ex. AKTUSDC avec quote=USDC), la paire est prise
    # telle quelle : plus de doublement de suffixe.
    s = symbol.upper()
    q = quote.upper()
    pair = s if s.endswith(q) and len(s) > len(q) else s + q
    data = _get(f"https://api.binance.com/api/v3/klines?symbol={pair}&interval={interval}&limit={hours}")
    return [{
        "iso": time.strftime("%Y-%m-%dT%H" if interval == "1h" else "%Y-%m-%d", time.gmtime(c[0] / 1000)),
        "o": float(c[1]), "h": float(c[2]), "l": float(c[3]),
        "c": float(c[4]), "v": round(float(c[7]))
    } for c in data]
def _fetch_binance_futures(symbol, days, interval="1d"):
    # Correctif 14/12/2026 soir : repli sur les perp USD-M de Binance (fapi) pour les
    # tokens sans paire spot (ex. AKT). Meme forme de bougies que _fetch_binance.
    pair = symbol.upper() + "USDT"
    data = _get(f"https://fapi.binance.com/fapi/v1/klines?symbol={pair}&interval={interval}&limit={min(days, 1500)}")
    return [
        {"iso": time.strftime("%Y-%m-%d" if interval == "1d" else "%Y-%m-%dT%H", time.gmtime(c[0] / 1000)),
         "o": float(c[1]), "h": float(c[2]), "l": float(c[3]),
         "c": float(c[4]), "v": round(float(c[7]))} for c in data]
def _fetch_coinbase_daily(symbol, days):
    # Correctif 14/12/2026 soir : repli Coinbase (livre -USD, adosse a l'USDC depuis 2023)
    # pour les tokens absents de Binance (ex. AKT). Pagination 250 jours par page.
    product = f"{symbol.upper()}-USD"
    rows = {}
    end = int(time.time())
    for _ in range(8):
        start = end - 250 * 86400
        url = f"https://api.exchange.coinbase.com/products/{product}/candles?granularity=86400&start={start}&end={end}"
        data = _get(url)
        if not isinstance(data, list) or not data:
            break
        for c in data:
            rows[c[0]] = c
        if len(data) < 250:
            break
        end = min(x[0] for x in data) - 86400
        time.sleep(0.4)
    out = []
    for t in sorted(rows):
        c = rows[t]
        out.append({"iso": time.strftime("%Y-%m-%d", time.gmtime(t)),
                    "o": float(c[3]), "h": float(c[2]), "l": float(c[1]),
                    "c": float(c[4]), "v": round(float(c[5]))})
    return out[-days:] if len(out) > days else out
def _fetch_coinbase_hourly(symbol, hours, quote="USDT"):
    """Repli Coinbase en bougies horaires (granularity=3600, max 300/appel, pagination).
    Convention cote: USDT/USD/FDUSD -> product SYM-USD (livre adosse USDC), USDC -> SYM-USDC.
    Un seul essai, timeout strict via _get (10 s), aucun reessai."""
    s = symbol.upper()
    q = quote.upper()
    product = f"{s}-{'USDC' if q == 'USDC' else 'USD'}"
    end = int(time.time())
    rows = {}
    pages = (hours + 299) // 300
    for i in range(pages):
        e = end - i * 300 * 3600
        st = e - 300 * 3600
        url = (f"https://api.exchange.coinbase.com/products/{product}/candles"
               f"?granularity=3600&start={st}&end={e}")
        data = _get(url)
        if not isinstance(data, list) or not data:
            break
        for c in data:
            rows[c[0]] = c
        if len(data) < 300:
            break
        time.sleep(0.3)
    out = []
    for t in sorted(rows):
        c = rows[t]
        out.append({"iso": time.strftime("%Y-%m-%dT%H", time.gmtime(t)),
                    "o": float(c[3]), "h": float(c[2]), "l": float(c[1]),
                    "c": float(c[4]), "v": round(float(c[5]))})
    return out[-hours:] if len(out) > hours else out
def _fetch_binance_deep(symbol, days, quote="USDT"):
    # Extension 15/12/2026 : pagination par endTime vers l'origine de la paire spot,
    # jusqu'a 4000 bougies journalieres (profondeur d'historique pour get_daily_klines).
    s = symbol.upper()
    q = quote.upper()
    pair = s if s.endswith(q) and len(s) > len(q) else s + q
    out = []
    end = None
    while len(out) < days:
        url = f"https://api.binance.com/api/v3/klines?symbol={pair}&interval=1d&limit=1000"
        if end:
            url += f"&endTime={end}"
        data = _get(url)
        if not isinstance(data, list) or not data:
            break
        page = [{
            "iso": time.strftime("%Y-%m-%d", time.gmtime(c[0] / 1000)),
            "o": float(c[1]), "h": float(c[2]), "l": float(c[3]),
            "c": float(c[4]), "v": round(float(c[7]))
        } for c in data]
        out = page + out
        end = data[0][0] - 86400000
        if len(data) < 1000:
            break
        time.sleep(0.3)
    out = out[-days:] if len(out) > days else out
    return out
def _fetch_coingecko(symbol, hours):
    cid = CG_IDS.get(symbol.upper())
    if not cid:
        raise ValueError("id CoinGecko inconnu pour " + symbol)
    # Rate limiting global : attend si le dernier appel CoinGecko date de moins de 6s
    elapsed = time.time() - _CG_LAST_CALL[0]
    if elapsed < _CG_MIN_INTERVAL:
        time.sleep(_CG_MIN_INTERVAL - elapsed)
    _CG_LAST_CALL[0] = time.time()
    days = min(90, max(2, hours // 24 + 1))
    d = _get(f"https://api.coingecko.com/api/v3/coins/{cid}/market_chart?vs_currency=usd&days={days}")
    vols = {t: v for t, v in d.get("total_volumes", [])}
    out = []
    for t, p in d.get("prices", []):
        th = int(t / 1000 // 3600 * 3600)
        out.append({
            "iso": time.strftime("%Y-%m-%dT%H", time.gmtime(th)),
            "c": p, "v": round(vols.get(t, 0)), "o": None, "h": None, "l": None
        })
    seen = {}
    for c in out:
        seen.setdefault(c["iso"], c)
    return list(seen.values())[-hours:]
def _fetch_src(symbol, hours, quote="USDT"):
    """Cascade inter-source des flux horaires (mission 17/12) :
    binance_spot -> coinbase -> coingecko. Un seul essai par source, timeout strict
    (via _get), aucun reessai exponentiel. Le resultat du repli entre dans le cache
    par (symbole, hours, quote). Renvoie (candles, source)."""
    key = f"{symbol}-{hours}-{quote.upper()}"
    now = time.time()
    ttl = CACHE_TTL_LONG if hours >= 100 else CACHE_TTL
    if key in CACHE and now - CACHE[key][0] < ttl:
        return CACHE[key][1]
    if key in NEGCACHE and now - NEGCACHE[key] < 60:
        raise RuntimeError("limite de debit recente, reessayer dans une minute ou repli web")
    out = None
    src = None
    if symbol.upper() not in FORCE_CG:
        try:
            out = _fetch_binance(symbol, hours, quote=quote)
            src = "binance_spot"
        except Exception:
            out = None
    if not out:
        try:
            out = _fetch_coinbase_hourly(symbol, hours, quote)
            src = "coinbase"
        except Exception:
            out = None
    if not out:
        try:
            out = _fetch_coingecko(symbol, hours)
            src = "coingecko"
        except Exception:
            NEGCACHE[key] = time.time()
            raise
    CACHE[key] = (now, (out, src))
    return out, src

def _fetch(symbol, hours, quote="USDT"):
    """Compat : ne renvoie que les bougies (les outils existants itèrent dessus)."""
    candles, _src = _fetch_src(symbol, hours, quote=quote)
    return candles
def _clamp(hours):
    return max(24, min(2000, int(hours)))

# Cache long des bougies JOURNALIERES (6 a 12 h) : le ratio de volume sur 30 jours
# utilise par get_market_movers / get_volume_spikes ne change qu'une fois par jour.
# Objectif : un appel sur 13 tokens passe en un seul lot sans erreur SSE ni skipped.
DAILY_CACHE = {}
CACHE_TTL_DAILY = 8 * 3600

def _fetch_daily_src(symbol, days, quote="USDT"):
    """Bougies journalieres avec cascade spot profond -> futures -> Coinbase,
    cachees 8 h par (symbole, days, quote). Renvoie (candles, source)."""
    s = symbol.upper()
    q = quote.upper()
    for qq in ("USDC", "FDUSD", "USDT"):
        if s.endswith(qq) and len(s) > len(qq):
            s = s[:-len(qq)]
            q = qq
            break
    d = max(30, min(4000, int(days)))
    key = f"D:{s}-{d}-{q}"
    now = time.time()
    if key in DAILY_CACHE and now - DAILY_CACHE[key][0] < CACHE_TTL_DAILY:
        return DAILY_CACHE[key][1]
    best = None
    src = None
    try:
        best = _fetch_binance_deep(s, d, quote=q)
        src = "binance_spot"
    except Exception:
        pass
    if not best:
        try:
            f = _fetch_binance_futures(s, min(d, 1500))
            if f:
                best = f
                src = "binance_futures"
        except Exception:
            pass
    if not best:
        try:
            cb = _fetch_coinbase_daily(s, d)
            if cb:
                best = cb
                src = "coinbase"
        except Exception:
            pass
    if not best:
        raise RuntimeError(f"{symbol}: aucune source ; paire {s}{q} inexistante sur Binance spot, futures et Coinbase")
    DAILY_CACHE[key] = (now, (best, src))
    return best, src

@mcp.tool()
def get_hourly_prices(symbol: str, hours: int = 720) -> dict:
    """Bougies horaires OHLCV d'un symbole (Binance en priorite, repli CoinGecko)."""
    try:
        c = _fetch(symbol, _clamp(hours))
        return {"symbol": symbol.upper(), "count": len(c), "candles": c}
    except Exception as e:
        return {"error": f"{symbol}: {str(e)[:150]} ; reessayer ou repli web"}

@mcp.tool()
def get_hourly_batch(symbols: str, hours: int = 720, deadline_s: float = 45) -> dict:
    """Plusieurs symboles en un appel, separes par virgule ex. 'INJ,AKT,FET'."""
    out = {}
    _start_deadline(deadline_s)
    incomplete = False
    syms = [x.strip() for x in symbols.split(",") if x.strip()][:12]
    scanned = 0
    for s in syms:
        if _deadline_left() <= 0:
            incomplete = True
            break
        scanned += 1
        try:
            c = _fetch(s, _clamp(hours))
            out[s.upper()] = {"count": len(c), "candles": c}
        except Exception as e:
            out[s.upper()] = {"error": str(e)[:150]}
    return {"hours": _clamp(hours), "batch": out, "scanned": scanned, "incomplete": incomplete}
def _rsi(closes, n=14):
    if len(closes) < n + 1:
        return None
    g = l = 0
    for i in range(1, n + 1):
        d = closes[i] - closes[i - 1]
        if d > 0:
            g += d
        else:
            l -= d
    ag, al = g / n, l / n
    for i in range(n + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        ag = (ag * (n - 1) + max(d, 0)) / n
        al = (al * (n - 1) + max(-d, 0)) / n
    return round(100 - 100 / (1 + (100 if al == 0 else ag / al)), 1)
def _macd(closes):
    if len(closes) < 35:
        return None
    ka, kb = 2 / 13, 2 / 27
    a = b = closes[0]
    lines = []
    for c in closes:
        a = c * ka + a * (1 - ka)
        b = c * kb + b * (1 - kb)
        lines.append(a - b)
    ks = 2 / 10
    s = lines[0]
    sig = []
    for v in lines:
        s = v * ks + s * (1 - ks)
        sig.append(s)
    return {"macd": round(lines[-1], 6), "signal": round(sig[-1], 6), "bullish": lines[-1] > sig[-1]}
def _macd_hist(closes):
    """Histogramme MACD sur les 2 dernieres bougies, pour la regle d'entree (hist en hausse)."""
    if len(closes) < 36:
        return None
    ka, kb = 2 / 13, 2 / 27
    a = b = closes[0]
    lines = []
    for c in closes:
        a = c * ka + a * (1 - ka)
        b = c * kb + b * (1 - kb)
        lines.append(a - b)
    ks = 2 / 10
    s = lines[0]
    hist = []
    for v in lines:
        s = v * ks + s * (1 - ks)
        hist.append(v - s)
    return {"hist": round(hist[-1], 6), "hist_prev": round(hist[-2], 6),
            "hist_rising": hist[-1] > hist[-2]}
def _atr_pct(candles, n=14):
    """ATR n en pourcentage du dernier close. Necessite o/h/l (bougies Binance)."""
    if len(candles) < n + 1:
        return None
    trs = []
    for i in range(1, len(candles)):
        h, l, pc = candles[i]["h"], candles[i]["l"], candles[i - 1]["c"]
        if h is None or l is None:
            return None
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    return round((sum(trs[-n:]) / n) / candles[-1]["c"] * 100, 2)
def _stoch_k(candles, n=14):
    """Stochastique %K n sur bougies horaires. Necessite h/l."""
    if len(candles) < n:
        return None
    win = candles[-n:]
    if any(c["h"] is None or c["l"] is None for c in win):
        return None
    hh = max(c["h"] for c in win)
    ll = min(c["l"] for c in win)
    if hh == ll:
        return 50.0
    return round(100 * (candles[-1]["c"] - ll) / (hh - ll), 1)

@mcp.tool()
def get_indicators(symbol: str, hours: int = 720) -> dict:
    """RSI 14, MACD, volume relatif, ATR 14 et stochastique 14 sur bougies horaires."""
    try:
        c, src = _fetch_src(symbol, _clamp(hours))
        closes = [x["c"] for x in c]
        vols = [x["v"] for x in c]
        avg30 = sum(vols[-50:-20]) / 30 if len(vols) >= 50 else None
        return {
            "symbol": symbol.upper(),
            "source": src,
            "last_close": closes[-1],
            "rsi14_h": _rsi(closes),
            "rsi14_4h": _rsi(closes[-1::-4][::-1]),
            "macd": _macd(closes),
            "macd_hist": _macd_hist(closes),
            "vol_vs_avg30": round(vols[-1] / avg30, 2) if avg30 else None,
            "atr14_pct": _atr_pct(c),
            "stoch14_k": _stoch_k(c),
            "chg_24h_pct": round((closes[-1] / closes[-25] - 1) * 100, 2) if len(closes) >= 25 else None
        }
    except Exception as e:
        return {"error": f"{symbol}: {str(e)[:150]}"}

@mcp.tool()
def check_signal(symbol: str, rsi_buy: float = 30.0) -> dict:
    """Condition d'entree V1 (RSI 14 horaire sous le seuil) remplie maintenant ?"""
    try:
        c = _fetch(symbol, 200)
        r = _rsi([x["c"] for x in c])
        return {"symbol": symbol.upper(), "rsi14_h": r, "signal": bool(r is not None and r < rsi_buy)}
    except Exception as e:
        return {"error": f"{symbol}: {str(e)[:150]}"}

@mcp.tool()
def get_price_now(symbol: str) -> dict:
    """Dernier prix horaire et variations 1 h / 24 h d'un symbole."""
    try:
        c, src = _fetch_src(symbol, 48)  # cache 10 min (CACHE_TTL) : prix frais sans 429
        closes = [x["c"] for x in c]
        return {
            "symbol": symbol.upper(), "source": src, "price": closes[-1], "at": c[-1]["iso"],
            "chg_1h_pct": round((closes[-1] / closes[-2] - 1) * 100, 2),
            "chg_24h_pct": round((closes[-1] / closes[-25] - 1) * 100, 2)
        }
    except Exception as e:
        return {"error": f"{symbol}: {str(e)[:150]}"}


_EURUSD_CACHE = [0.0, 0.0]  # [taux, timestamp]

def _eurusd_rate() -> float:
    """Taux EUR/USD via Frankfurter (API gratuite, pas de cle). Cache 1 h."""
    now = time.time()
    if _EURUSD_CACHE[0] and now - _EURUSD_CACHE[1] < 3600:
        return _EURUSD_CACHE[0]
    try:
        d = _get("https://api.frankfurter.dev/v1/latest?base=USD&symbols=EUR")
        rate = float(d["rates"]["EUR"])
        _EURUSD_CACHE[0] = rate
        _EURUSD_CACHE[1] = now
        return rate
    except Exception:
        # Fallback : taux fixe raisonnable si Frankfurter est down
        return _EURUSD_CACHE[0] or 0.92


@mcp.tool()
def get_price_now_eur(symbol: str) -> dict:
    """Dernier prix en EUR et variations 1 h / 24 h d'un symbole.
    Conversion USD->EUR via Frankfurter (cache 1 h)."""
    r = get_price_now(symbol)
    if "error" in r:
        return r
    eur_usd = _eurusd_rate()
    price_eur = round(r["price"] * eur_usd, 6)
    return {
        "symbol": r["symbol"],
        "price_usd": r["price"],
        "price_eur": price_eur,
        "eurusd_rate": round(eur_usd, 5),
        "at": r["at"],
        "chg_1h_pct": r["chg_1h_pct"],
        "chg_24h_pct": r["chg_24h_pct"]
    }

@mcp.tool()
def get_symbols(check: str = "INJ,AKT,ATOM,GRT,ANKR,FET,JASMY,ARB,SOL,RSR,IO,HYPE,SYRUP,SNX,QNT") -> dict:
    """Couverture d'une liste de symboles et source qui les fournit."""
    out = {}
    for s in [x.strip() for x in check.split(",") if x.strip()][:20]:
        try:
            c = _fetch(s, 48)
            src = "coingecko"
            if s.upper() not in FORCE_CG:
                try:
                    _fetch_binance(s, 48)
                    src = "binance"
                except Exception:
                    pass
            out[s.upper()] = {"ok": True, "source": src, "last": c[-1]["iso"] if c else None}
        except Exception as e:
            out[s.upper()] = {"ok": False, "error": str(e)[:80]}
    return {"coverage": out}

@mcp.tool()
def get_market_regime() -> dict:
    """Regime de marche global base sur BTC : prix vs EMA 200 horaire + pente 24 h.
    Retourne regime = 'bull' (prix>EMA et pente>0) | 'bear' (prix<EMA et pente<0) | 'range'."""
    try:
        c, src = _fetch_src("BTC", 300)
        if len(c) < 250:
            return {"error": f"donnees BTC insuffisantes ({len(c)} bougies)"}
        closes = [x["c"] for x in c]
        k = 2 / 201
        e = closes[0]
        emas = [e]
        for cl in closes[1:]:
            e = cl * k + e * (1 - k)
            emas.append(e)
        price, ema_now, ema_24h = closes[-1], emas[-1], emas[-25]
        slope = (ema_now - ema_24h) / ema_24h * 100
        if price > ema_now and slope > 0:
            regime = "bull"
        elif price < ema_now and slope < 0:
            regime = "bear"
        else:
            regime = "range"
        return {"regime": regime, "price": price, "source": src,
                "ema200_h": round(ema_now, 2), "slope_24h_pct": round(slope, 3),
                "at": c[-1]["iso"]}
    except Exception as e:
        return {"error": f"BTC: {str(e)[:150]} ; reessayer ou repli web"}

@mcp.tool()
def get_regime_board() -> dict:
    """Boitier v2 : etat du regime journalier BTC avec hysteresis 3 clotures, bande range +/-3 %,
    anciennete du regime et zone grise. base du filtre de commutation du wallet d'essai."""
    try:
        c, _src = _fetch_daily_src("BTC", 310)
        if len(c) < 210:
            return {"error": f"donnees BTC insuffisantes ({len(c)})"}
        closes = [x["c"] for x in c]
        k = 2 / 201
        e = closes[0]
        emas = [e]
        for cl in closes:
            e = cl * k + e * (1 - k)
            emas.append(e)
        cons = 0
        prev = ""
        confirmed = ""
        age = -1
        dev = 0.0
        grey = True
        for i in range(200, len(c)):
            dev = (closes[i] / emas[i] - 1) * 100
            raw = "range" if abs(dev) < 3 else ("bull" if dev > 0 else "bear")
            cons = cons + 1 if raw == prev else 1
            prev = raw
            if not confirmed:
                if cons >= 3:
                    confirmed = raw
                    age = 3
            elif raw != confirmed and cons >= 3:
                confirmed = raw
                age = 0
            elif raw == confirmed:
                age += 1
            grey = raw != confirmed
        return {
            "regime": confirmed, "grey": grey, "dev_pct": round(dev, 2),
            "age_days": age, "cable_entree_bull_ok": (not grey and confirmed == "bull" and age >= 5),
            "at": c[-1]["iso"]
        }
    except Exception as e:
        return {"error": f"BTC: {str(e)[:150]}"}


@mcp.tool()
def get_daily_klines(symbol: str, days: int = 365) -> dict:
    """Bougies journalieres pour calibrage long terme. Jusqu'a 4000 jours sur Binance spot
    (pagination, profondeur jusqu'a l'origine de la paire). Pas de repli CoinGecko.
    Repli futures Binance puis Coinbase (livre -USD adosse USDC) seulement si la paire
    spot n'existe pas ; le champ source donne la provenance."""
    d = max(30, min(4000, int(days)))
    try:
        best, src = _fetch_daily_src(symbol, d)
    except Exception as e:
        return {"error": str(e)[:200]}
    return {"symbol": symbol.upper(), "source": src, "days": len(best), "candles": best}


@mcp.tool()
def get_daily_klines_csv(symbol: str, days: int = 4000) -> dict:
    """Bougies journalieres au format CSV compact (date,open,high,low,close,volume).
    Meme cascade de sources que get_daily_klines ; sortie compacte pour gros volumes."""
    r = get_daily_klines(symbol, days)
    if "error" in r:
        return r
    lines = [f"{c['iso']},{c['o']},{c['h']},{c['l']},{c['c']},{c['v']}" for c in r["candles"]]
    return {"symbol": r["symbol"], "source": r["source"], "days": r["days"], "csv": "\n".join(lines)}


UNIVERSE = ["BTC", "ETH", "BNB", "SOL", "XRP", "DOGE", "ADA", "AVAX", "LINK", "DOT", "LTC", "BCH", "TRX", "ATOM", "NEAR", "UNI", "AAVE", "ETC", "FIL", "ARB", "OP", "SUI", "SEI", "TIA", "INJ", "JASMY", "ANKR", "FET", "GRT", "RSR", "RENDER", "HYPE", "ENA", "ONDO", "JUP", "PYTH", "AKT", "XLM", "HBAR"]

from concurrent.futures import ThreadPoolExecutor, as_completed

# Scan movers/spikes : les symboles sont scannes en parallele (8 workers) pour
# reduire le temps a froid (cache vide apres reveil Render) sous le delai SSE.
def _scan_movers_one(sym, hours, min_chg_pct, min_vol_ratio):
    c = _fetch(sym, max(hours, 48))
    closes = [x["c"] for x in c]
    if len(closes) < 25:
        return None
    chg = round((closes[-1] / closes[-25] - 1) * 100, 2)
    cd, _dsrc = _fetch_daily_src(sym, 31)
    vols_d = [x["v"] for x in cd]
    prev = vols_d[:-1][-30:]
    avg_vol = sum(prev) / len(prev) if prev else None
    vol_ratio = round(vols_d[-1] / avg_vol, 2) if avg_vol else None
    rsi = _rsi(closes)
    if chg >= min_chg_pct and vol_ratio and vol_ratio >= min_vol_ratio:
        return {"symbol": sym, "chg_24h_pct": chg, "vol_ratio": vol_ratio,
                "rsi14_h": rsi, "price": closes[-1], "at": c[-1]["iso"]}
    return None

def _scan_spikes_one(sym, hours, min_vol_ratio):
    c = _fetch(sym, max(hours, 48))
    closes = [x["c"] for x in c]
    cd, _dsrc = _fetch_daily_src(sym, 31)
    vols_d = [x["v"] for x in cd]
    prev = vols_d[:-1][-30:]
    avg_vol = sum(prev) / len(prev) if prev else 0
    vol_ratio = round(vols_d[-1] / avg_vol, 2) if avg_vol else None
    chg = round((closes[-1] / closes[-25] - 1) * 100, 2) if len(closes) >= 25 else None
    if vol_ratio and vol_ratio >= min_vol_ratio:
        return {"symbol": sym, "vol_ratio": vol_ratio, "chg_24h_pct": chg,
                "price": closes[-1] if closes else None, "rsi14_h": _rsi(closes),
                "at": c[-1]["iso"] if c else None}
    return None

def _run_scan(syms, worker, deadline_s, *wargs):
    """Lance le scan en parallele, respecte la deadline : renvoie
    (found, skipped, scanned, incomplete)."""
    found = []
    skipped = []
    _start_deadline(deadline_s)
    incomplete = False
    scanned = 0
    ex = ThreadPoolExecutor(max_workers=8)
    try:
        futs = {ex.submit(worker, sym, *wargs): sym for sym in syms}
        for fut in as_completed(futs):
            if _deadline_left() <= 0:
                incomplete = True
                break
            scanned += 1
            sym = futs[fut]
            try:
                r = fut.result()
                if r:
                    found.append(r)
            except Exception as e:
                skipped.append(f"{sym}: {str(e)[:60]}")
    finally:
        ex.shutdown(wait=False)
    return found, skipped, scanned, incomplete

@mcp.tool()
def get_signals(timeframe: str = "1h", deadline_s: float = 45) -> dict:
    """Scan du wallet d'essai : signaux d'entree de la regle active sur l'univers de 39 tokens fiables.
    timeframe='1h' (regle baissiere) : RSI 14 h < 25 ET histogramme MACD en hausse ; renvoie le prix limite -1 %.
    timeframe='1d' (entree haussiere) : RSI 14 j entre 40 et 50, prix > EMA 200 j, stochastique 14 j < 30.
    Les tokens en erreur (debit, paire inexistante) sont listes a part, jamais silencieux."""
    out = []
    errors = []
    _start_deadline(deadline_s)
    incomplete = False
    scanned = 0
    for sym in UNIVERSE:
        if _deadline_left() <= 0:
            incomplete = True
            break
        scanned += 1
        try:
            if timeframe == "1d":
                c, _s = _fetch_daily_src(sym, 260)
                closes = [x["c"] for x in c]
                r = _rsi(closes)
                st = _stoch_k(c)
                k = 2 / 201
                e = closes[0]
                for cl in closes:
                    e = cl * k + e * (1 - k)
                if r is not None and 40 <= r <= 50 and closes[-1] > e and st is not None and st < 30:
                    out.append({"symbol": sym, "close": closes[-1], "rsi14d": r,
                                "stoch14d": st, "at": c[-1]["iso"]})
            else:
                c = _fetch(sym, 120)
                closes = [x["c"] for x in c]
                r = _rsi(closes)
                h = _macd_hist(closes)
                if r is not None and r < 25 and h and h["hist_rising"]:
                    out.append({"symbol": sym, "close": closes[-1], "rsi14h": r,
                                "hist": h["hist"],
                                "limit_price": round(closes[-1] * 0.99, 8),
                                "at": c[-1]["iso"]})
        except Exception as e:
            errors.append(f"{sym}: {str(e)[:60]}")
        time.sleep(0.15)
    return {"timeframe": timeframe, "signals": out, "errors": errors[:8],
            "scanned": scanned, "incomplete": incomplete,
            "scanned": len(UNIVERSE)}

@mcp.tool()
def get_position_status(symbol: str, rule: str = "bear", entry_price: float = 0.0, entry_iso: str = "") -> dict:
    """Statut de sortie d'une position ouverte, calcule cote serveur (fonction sans etat :
    l'entree reste dans le journal du wallet).
    rule='bear' : sortie si RSI 14 h > 65, stop -10 %, plafond 72 h.
    rule='bull' : sortie si RSI 14 j > 70, stop -10 %, plafond 10 jours (240 h).
    Inclut le basculement du regime journalier BTC (cloture sous l'EMA 200 j).
    entry_iso au format 'YYYY-MM-DDThh' ou 'YYYY-MM-DD'."""
    sym = symbol.upper()
    t0 = None
    try:
        fmt = "%Y-%m-%dT%H" if "T" in entry_iso else "%Y-%m-%d"
        t0 = time.mktime(time.strptime(entry_iso[:13] if "T" in entry_iso else entry_iso[:10], fmt))
    except Exception:
        t0 = None
    held_h = int(max(0, (time.time() - t0) / 3600)) if t0 else None
    stop = False
    r = None
    price = None
    try:
        hours = max(48, (held_h or 48) + 2)
        c = _fetch(sym, min(hours, 1000))
        closes = [x["c"] for x in c]
        r = _rsi(closes)
        price = closes[-1] if closes else None
        if t0 and entry_price > 0:
            ref = entry_iso[:13]
            for x in c:
                if x["iso"] >= ref and x["l"] is not None and x["l"] <= entry_price * 0.90:
                    stop = True
                    break
    except Exception as e:
        return {"error": f"{sym}: {str(e)[:120]}"}
    flip = False
    try:
        btc, _s = _fetch_daily_src("BTC", 220)
        cb = [x["c"] for x in btc]
        k = 2 / 201
        e = cb[0]
        for cl in cb:
            e = cl * k + e * (1 - k)
        flip = cb[-1] < e
    except Exception:
        flip = None
    if rule == "bull":
        exit_rsi = r is not None and r > 70
        cap = held_h is not None and held_h >= 240
    else:
        exit_rsi = r is not None and r > 65
        cap = held_h is not None and held_h >= 72
    return {"symbol": sym, "rule": rule, "price": price, "rsi14": r,
            "hours_held": held_h, "stop_hit": stop,
            "exit_rsi_reached": exit_rsi, "time_cap_reached": cap,
            "regime_flip_btc": flip,
            "exit_now": bool(stop or exit_rsi or cap or flip)}

def _binance_hourly_paginated(pair, hours):
    """Bougies 1h Binance spot paginees (endTime) jusqu'a `hours` bougies. Liste compacte."""
    out = []
    end = None
    while len(out) < hours:
        url = f"https://api.binance.com/api/v3/klines?symbol={pair}&interval=1h&limit=1000"
        if end:
            url += f"&endTime={end}"
        data = _get(url)
        if not data:
            break
        page = [{"iso": time.strftime("%Y-%m-%dT%H", time.gmtime(c[0] / 1000)),
                 "o": float(c[1]), "h": float(c[2]), "l": float(c[3]),
                 "c": float(c[4]), "v": round(float(c[7]))} for c in data]
        out = page + out
        end = data[0][0] - 3600000
        if len(data) < 1000:
            break
    return out[-hours:]

def _fetch_hourly_deep_src(symbol, hours, quote="USDT"):
    """Historique horaire profond avec cascade binance_spot -> coinbase -> coingecko,
    cache long (CACHE_TTL_LONG). Renvoie (candles, source).
    Limite documentée : CoinGecko market_chart couvre ~90 jours max, donc au-delà
    de ~2160 h le repli coingecko renvoie un historique partiel."""
    s = symbol.upper()
    q = quote.upper()
    pair = s if s.endswith(q) and len(s) > len(q) else s + q
    key = f"H:{pair}-{hours}"
    now = time.time()
    if key in CACHE and now - CACHE[key][0] < CACHE_TTL_LONG:
        return CACHE[key][1]
    out = None
    src = None
    if s not in FORCE_CG:
        try:
            out = _binance_hourly_paginated(pair, hours)
            src = "binance_spot"
        except Exception:
            out = None
    if not out:
        try:
            out = _fetch_coinbase_hourly(s, hours, quote)
            src = "coinbase"
        except Exception:
            out = None
    if not out:
        out = _fetch_coingecko(s, hours)
        src = "coingecko"
    CACHE[key] = (now, (out, src))
    return out, src

@mcp.tool()
def get_hourly_history(symbol: str, hours: int = 3000, quote: str = "USDT") -> dict:
    """Historique horaire avec pagination, jusqu'a 3000 heures (backtests,
    transposition horaire des regles). Cascade binance_spot -> coinbase -> coingecko
    (champ source ; CoinGecko limité à ~90 jours, partiel au-delà de ~2160 h).
    quote = devise de cotation (USDT par defaut, USDC possible)."""
    h = max(2, min(3000, int(hours)))
    sym = symbol.upper()
    q = quote.upper()
    try:
        out, src = _fetch_hourly_deep_src(sym, h, q)
        return {"symbol": sym, "quote": q, "source": src, "hours": len(out), "candles": out}
    except Exception as e:
        return {"error": f"{symbol}: {str(e)[:150]}"}

@mcp.tool()
def get_fear_greed_history(days: int = 365) -> dict:
    """Historique du Fear and Greed index (alternative.me, gratuit, sans cle).
    Jusqu'a 730 jours. Pour la calibration des regles de contexte macro."""
    d = max(1, min(730, int(days)))
    try:
        data = _get(f"https://api.alternative.me/fng/?limit={d}&format=json")
        rows = [{"date": time.strftime("%Y-%m-%d", time.gmtime(int(x["timestamp"]))),
                 "value": int(x["value"]), "label": x["value_classification"]}
                for x in data["data"]]
        rows.reverse()
        return {"days": len(rows), "history": rows}
    except Exception as e:
        return {"error": f"FNG indisponible : {str(e)[:150]}"}

@mcp.tool()
def get_indicators_batch(symbols: str, hours: int = 200, deadline_s: float = 45) -> dict:
    """get_indicators pour une liste de symboles separes par des virgules, en un seul appel
    (portefeuille et liste de surveillance). Maximum 20 symboles."""
    out = {}
    errs = []
    _start_deadline(deadline_s)
    incomplete = False
    scanned = 0
    for sym in [s.strip().upper() for s in symbols.split(",") if s.strip()][:20]:
        if _deadline_left() <= 0:
            incomplete = True
            break
        scanned += 1
        try:
            out[sym] = get_indicators(sym, hours)
        except Exception as e:
            errs.append(f"{sym}: {str(e)[:60]}")
        time.sleep(0.1)
    return {"indicators": out, "errors": errs, "scanned": scanned,
            "incomplete": incomplete}


@mcp.tool()
def get_market_movers(min_chg_pct: float = 5.0, min_vol_ratio: float = 2.0,
                      universe: str = "", hours: int = 48, max_tokens: int = 6,
                      deadline_s: float = 45) -> dict:
    """Detecte les mouvements haussiers massifs avec explosion de volume sur l'univers.
    Retourne les tokens avec chg_24h >= min_chg_pct ET volume >= min_vol_ratio x moyenne 30j.
    universe par defaut = UNIVERSE (39 tokens). max_tokens limite le scan (6 par defaut, plafond validé 5-6 tokens par appel pour tenir dans le budget Render free tier),
    recommande : portefeuille perso ~13 tokens pour eviter le timeout Render free tier).
    Les tokens en erreur (429, paire inexistante) sont ignores silencieusement."""
    syms = [s.strip().upper() for s in (universe or ",".join(UNIVERSE)).split(",") if s.strip()][:max_tokens]
    movers, skipped, scanned, incomplete = _run_scan(
        syms, _scan_movers_one, deadline_s, hours, min_chg_pct, min_vol_ratio)
    movers.sort(key=lambda x: x["chg_24h_pct"], reverse=True)
    return {"movers": movers, "count": len(movers),
            "criteria": {"min_chg_pct": min_chg_pct, "min_vol_ratio": min_vol_ratio},
            "skipped": skipped[:8], "scanned": scanned, "incomplete": incomplete}


@mcp.tool()
def get_volume_spikes(min_vol_ratio: float = 3.0, universe: str = "", hours: int = 48,
                    max_tokens: int = 6, deadline_s: float = 45) -> dict:
    """Detecte les explosions de volume seules (sans filtre de prix), ex. accumulation avant mouvement.
    Volume du jour >= min_vol_ratio x moyenne 30 jours precedents.
    max_tokens limite le scan (6 par defaut, plafond validé 5-6 tokens par appel pour tenir dans le budget Render free tier), recommande portefeuille ~13 tokens).
    Les tokens en erreur (429, paire inexistante) sont ignores silencieusement."""
    syms = [s.strip().upper() for s in (universe or ",".join(UNIVERSE)).split(",") if s.strip()][:max_tokens]
    spikes, skipped, scanned, incomplete = _run_scan(
        syms, _scan_spikes_one, deadline_s, hours, min_vol_ratio)
    spikes.sort(key=lambda x: x["vol_ratio"], reverse=True)
    return {"spikes": spikes, "count": len(spikes),
            "criteria": {"min_vol_ratio": min_vol_ratio},
            "skipped": skipped[:8], "scanned": scanned, "incomplete": incomplete}


# =====================================================================
# BRIQUES AJOUTÉES 16/12/2026 — ajout pur, aucune fonction existante modifiée
# =====================================================================

# ------------------------------------------------------------------
# BRIQUE 1 : HISTORIQUE HORAIRE/JOURNALIER PAR PLAGE (Binance REST)
# ------------------------------------------------------------------

KLINES_MAX_PER_RESP = 1500  # plafond de bougies par réponse (limite mémoire client)

def _parse_iso(ts: str) -> int:
    """Parse une date ISO (YYYY-MM-DD ou YYYY-MM-DDTHH:MM) en timestamp ms."""
    from datetime import datetime, timezone
    ts = ts.strip()
    for fmt in ("%Y-%m-%dT%H:%M", "%Y-%m-%dT%H", "%Y-%m-%d"):
        try:
            return int(datetime.strptime(ts, fmt).replace(tzinfo=timezone.utc).timestamp() * 1000)
        except ValueError:
            continue
    raise ValueError(f"date ISO invalide: {ts!r} (attendu: YYYY-MM-DD ou YYYY-MM-DDTHH:MM)")


def _klines_to_compact(data: list, interval: str) -> list[dict]:
    fmt = "%Y-%m-%dT%H" if interval == "1h" else "%Y-%m-%d"
    return [{
        "iso": time.strftime(fmt, time.gmtime(c[0] / 1000)),
        "o": float(c[1]), "h": float(c[2]), "l": float(c[3]),
        "c": float(c[4]), "v": round(float(c[7]))
    } for c in data]


def _binance_range_raw(pair, start_ms, end_ms, interval):
    """Bougies brutes Binance (format 12 colonnes) sur [start_ms, end_ms], paginé."""
    limit = 1000
    out: list = []
    cursor = start_ms
    while cursor < end_ms and len(out) < KLINES_MAX_PER_RESP + limit:
        url = (f"https://api.binance.com/api/v3/klines?symbol={pair}"
               f"&interval={interval}&limit={limit}&startTime={cursor}&endTime={end_ms}")
        data = _get(url)
        if not isinstance(data, list) or not data:
            break
        out.extend(data)
        if len(data) < limit:
            break
        cursor = data[-1][0] + (3600000 if interval == "1h" else 86400000)
    return out


def _coinbase_range_raw(symbol, start_ms, end_ms, interval):
    """Repli Coinbase sur plage de dates. granularity 3600 (1h) ou 86400 (1d),
    max 300 bougies/appel, pagination. Renvoie des bougies au format brut Binance
    [ts_ms, o, h, l, c, 0, 0, v], triées par ts croissant."""
    product = f"{symbol.upper()}-USD"
    gran = 3600 if interval == "1h" else 86400
    step = gran * 1000
    rows = {}
    cursor_end = end_ms
    while cursor_end > start_ms and len(rows) < KLINES_MAX_PER_RESP + 300:
        st = max(start_ms, cursor_end - 300 * step)
        url = (f"https://api.exchange.coinbase.com/products/{product}/candles"
               f"?granularity={gran}&start={st // 1000}&end={cursor_end // 1000}")
        data = _get(url)
        if not isinstance(data, list) or not data:
            break
        for c in data:
            ts = int(c[0]) * 1000
            if start_ms <= ts <= end_ms:
                rows[ts] = [ts, float(c[3]), float(c[2]), float(c[1]), float(c[4]), 0, 0, float(c[5])]
        if len(data) < 300:
            break
        cursor_end = min(int(c[0]) for c in data) * 1000 - step
        time.sleep(0.3)
    return [rows[t] for t in sorted(rows)]


def _fetch_range_src(symbol, pair, start_ms, end_ms, interval):
    """Cascade de plage : binance_spot -> coinbase. Renvoie (raw_candles, source)."""
    try:
        out = _binance_range_raw(pair, start_ms, end_ms, interval)
        if out:
            return out, "binance_spot"
    except Exception:
        pass
    out = _coinbase_range_raw(symbol, start_ms, end_ms, interval)
    if out:
        return out, "coinbase"
    raise RuntimeError(f"paire {pair} indisponible sur Binance spot et Coinbase ({interval})")


@mcp.tool()
def get_klines_range(symbol: str, start: str, end: str = "", interval: str = "1h") -> dict:
    """Bougies sur une plage de dates. symbol ex. BTC (paire {symbol}USDT).
    start/end en ISO (YYYY-MM-DD ou YYYY-MM-DDTHH:MM). interval: '1h' ou '1d'.
    Paginé côté serveur: max ~1500 bougies par réponse, champ next_start pour chaîner.
    Cascade binance_spot -> coinbase (champ source). CoinGecko non utilisable ici :
    market_chart ne couvre pas une plage de dates arbitraire (échec attendu documente)."""
    if interval not in ("1h", "1d"):
        return {"error": f"interval invalide: {interval!r} (attendu: '1h' ou '1d')"}
    try:
        start_ms = _parse_iso(start)
        end_ms = _parse_iso(end) if end else int(time.time() * 1000)
    except ValueError as e:
        return {"error": str(e)}
    if end_ms <= start_ms:
        return {"error": "end doit être postérieur à start"}
    pair = symbol.upper() + "USDT"
    try:
        out, src = _fetch_range_src(symbol, pair, start_ms, end_ms, interval)
    except Exception as e:
        return {"error": f"{symbol} {interval} [{start}..{end or 'now'}]: aucune source ({str(e)[:120]})"}
    out = out[:KLINES_MAX_PER_RESP + 1]  # +1 pour détecter s'il reste des données
    has_more = len(out) > KLINES_MAX_PER_RESP
    candles = _klines_to_compact(out[:KLINES_MAX_PER_RESP], interval)
    result = {
        "symbol": symbol.upper(), "pair": pair, "source": src, "interval": interval,
        "count": len(candles), "candles": candles,
        "start": start, "end": end or "now",
    }
    if has_more and candles:
        # next_start = timestamp de la bougie suivante (dernier close + 1 interval)
        last_ts = out[KLINES_MAX_PER_RESP - 1][0]
        step = 3600000 if interval == "1h" else 86400000
        result["next_start"] = time.strftime(
            "%Y-%m-%dT%H:%M" if interval == "1h" else "%Y-%m-%d",
            time.gmtime((last_ts + step) / 1000))
    else:
        result["next_start"] = None
    return result


# ------------------------------------------------------------------
# BRIQUE 2 : VOLUME DEX QUOTIDIEN (Etherscan getLogs, agrégé serveur)
# ------------------------------------------------------------------

ETHERSCAN_API_KEY = os.environ.get("ETHERSCAN_API_KEY", "")
# Thèmes de swap des principaux DEX (Uniswap V2/V3, SushiSwap)
SWAP_TOPICS = {
    "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822",  # Swap V2
    "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67",  # Swap V3
}

# Pools majeurs par token — surchargé/étendu via env DEX_POOLS_JSON si besoin.
# Pools vérifiés actifs 16/12/2026 (UNI V2+V3 0.3%, LINK V2+V3 0.3%, PEPE V2).
DEFAULT_DEX_POOLS = {
    "0x1f9840a85d5af5bf1d1762f925bdaddc4201f984": [  # UNI
        "0xd3d2e2692501a5c9ca623199d38826e513033a17",  # UNI V2
        "0x1d42064fc4beb5f8aaf85f4617ae8b3b5b8bd801",  # UNI V3 0.3%
    ],
    "0x514910771af9ca656af840dff83e8264ecf986ca": [  # LINK
        "0xa2107fa5b38d9bbd2c461d6edf11b11a50f6b974",  # LINK V2
        "0xa6cc3c2531fdaa6ae1a3ca84c2855806728693e8",  # LINK V3 0.3%
    ],
    "0x6982508145454ce325ddbe47a25d4ec3d2311933": [  # PEPE
        "0xa43fe16908251ee70ef74718545e4fe6c5ccec9f",  # PEPE V2
    ],
}
try:
    extra = json.loads(os.environ.get("DEX_POOLS_JSON", "{}"))
    DEFAULT_DEX_POOLS.update({k.lower(): v for k, v in extra.items()})
except Exception:
    pass
DEX_POOLS = DEFAULT_DEX_POOLS


def _etherscan_api(params: dict) -> dict:
    import urllib.parse as _up
    url = "https://api.etherscan.io/v2/api?" + _up.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": "demcp-hourly/0.1"})
    with urllib.request.urlopen(req, timeout=30) as _r:
        return json.loads(_r.read().decode())


def _int_field(v) -> int:
    """Champ numerique Etherscan : la V1 renvoie du decimal en string, la V2 peut renvoyer
    de l'hexadecimal ('0x...'). Gere les deux, plus les entiers natifs."""
    s = str(v)
    return int(s, 16) if s.lower().startswith("0x") else int(s)


def _block_by_ts(ts: int, closest: str = "before") -> int:
    d = _etherscan_api({"chainid": 1, "module": "block", "action": "getblocknobytime",
                        "timestamp": ts, "closest": closest, "apikey": ETHERSCAN_API_KEY})
    if isinstance(d, dict) and d.get("status") == "1":
        return _int_field(d["result"])
    raise RuntimeError(str(d.get("result", d.get("message", "erreur inconnue")))[:120])


# Topic Swap exact par pool connu (V2 a gauche, V3 a droite) ; les pools ajoutes via
# DEX_POOLS_JSON et absents de cette table sont interroges sans topic0 (filtre serveur).
POOL_SWAP_TOPIC = {
    "0xd3d2e2692501a5c9ca623199d38826e513033a17": "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822",
    "0x1d42064fc4beb5f8aaf85f4617ae8b3b5b8bd801": "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67",
    "0xa2107fa5b38d9bbd2c461d6edf11b11a50f6b974": "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822",
    "0xa6cc3c2531fdaa6ae1a3ca84c2855806728693e8": "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67",
    "0xa43fe16908251ee70ef74718545e4fe6c5ccec9f": "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822",
}


def _dex_scan(pool: str, topic0, b: int, tb: int, depth: int = 0, fails: list = None) -> dict:
    """Swaps du pool entre blocs b et tb : dict {date: nb}. Paginé (1000/page).
    Toute fenêtre incomplète est SCINDÉE en deux moitiés rescannées (jamais de perte
    silencieuse) : plafond 'PageNo x Offset <= 10000', timeouts Etherscan sur les pages
    hautes des gros volumes, erreurs persistantes. Les ranges sous la granularité minimale
    sont listés dans fails et signalés dans la réponse."""
    if fails is None:
        fails = []
    local: dict = {}
    if tb - b < 1500 or depth > 10:
        fails.append(f"b{b}-b{tb}")
        return local
    page = 1
    retries = 0
    confirmed = False
    while True:
        time.sleep(0.22)
        params = {"chainid": 1, "module": "logs", "action": "getLogs",
                  "fromBlock": b, "toBlock": tb, "address": pool,
                  "page": page, "offset": 1000, "apikey": ETHERSCAN_API_KEY}
        if topic0:
            params["topic0"] = topic0
        try:
            d = _etherscan_api(params)
        except Exception:
            d = None
        if isinstance(d, dict) and d.get("status") == "1":
            logs = d.get("result") or []
        else:
            raw = (str(d.get("result") or "") + " " + str(d.get("message", ""))) if isinstance(d, dict) else "erreur reseau"
            mlow = raw.lower()
            if "no records found" in mlow:
                return local
            if not ("too large" in mlow or "pageno" in mlow or "timeout" in mlow):
                retries += 1
                if retries <= 2:
                    time.sleep(5.0 if "rate limit" in mlow else 2.0)
                    continue
            mid = (b + tb) // 2
            local = {}
            for part in (_dex_scan(pool, topic0, b, mid, depth + 1, fails),
                         _dex_scan(pool, topic0, mid + 1, tb, depth + 1, fails)):
                for k, v in part.items():
                    local[k] = local.get(k, 0) + v
            return local
        for log in logs:
            topics = log.get("topics") or []
            if not topic0 and (not topics or topics[0] not in SWAP_TOPICS):
                continue
            ts = _int_field(log.get("timeStamp", 0))
            day = time.strftime("%Y-%m-%d", time.gmtime(ts))
            local[day] = local.get(day, 0) + 1
        if len(logs) < 1000:
            if page == 1:
                return local
            # quirk Etherscan : une page peut renvoyer 999 logs avec des pages restantes ;
            # page partielle -> une sonde de confirmation avant de terminer.
            if confirmed:
                return local
            confirmed = True
            page += 1
            continue
        confirmed = False
        if page >= 10:
            mid = (b + tb) // 2
            local = {}
            for part in (_dex_scan(pool, topic0, b, mid, depth + 1, fails),
                         _dex_scan(pool, topic0, mid + 1, tb, depth + 1, fails)):
                for k, v in part.items():
                    local[k] = local.get(k, 0) + v
            return local
        page += 1


@mcp.tool()
def get_dex_daily_volume(token_address: str, days: int = 30,
                          start_date: str = "", end_date: str = "") -> dict:
    """Nombre de swaps quotidien d'un token ERC-20 sur Ethereum mainnet (pools Uniswap V2/V3,
    SushiSwap). token_address = adresse du contrat ERC-20.
    Fenêtre: start_date/end_date en ISO (YYYY-MM-DD) prioritaires sur days (days <= 365,
    ignoré si start_date est fournie). Reponse compacte: une ligne par jour (date, nb de swaps).
    Resultat en cache 6 h. Token inconnu ou cle manquante: erreur explicite."""
    if not ETHERSCAN_API_KEY:
        return {"error": "ETHERSCAN_API_KEY non configurée côté serveur"}
    if not token_address.lower().startswith("0x") or len(token_address) != 42:
        return {"error": "token_address invalide (contrat ERC-20 attendu, 0x...)"}
    now = time.time()
    if start_date:
        try:
            start_ts = _parse_iso(start_date) // 1000
        except ValueError as e:
            return {"error": str(e)}
        end_ts = _parse_iso(end_date) // 1000 if end_date else int(now)
        if end_ts <= start_ts:
            return {"error": "end_date doit être postérieur à start_date"}
        days = max(1, min(365, (end_ts - start_ts) // 86400 + 1))
    else:
        days = max(1, min(365, int(days)))
        end_ts = int(now)
        start_ts = end_ts - days * 86400
    ckey = f"dexvolv4:{token_address.lower()}:{start_ts}:{end_ts}"
    if ckey in CACHE and now - CACHE[ckey][0] < CACHE_TTL_LONG:
        return CACHE[ckey][1]
    pools = DEX_POOLS.get(token_address.lower(), [])
    if not pools:
        return {"error": f"aucun pool DEX connu pour {token_address} — définir DEX_POOLS_JSON côté serveur"}
    # Correctifs 16/12/2026 : (1) blocs exacts via getblocknobytime (l'ancienne estimation
    # 12 s/bloc plaçait la fenêtre au-delà du sommet de chaîne -> 0 swap), (2) timeStamp
    # V2 en hexadécimal -> _int_field, (3) topic Swap V3 exact, (4) pagination : arrêt sur
    # page vide uniquement, (5) plafond PageNo x Offset <= 10000 -> scission de fenêtre,
    # (6) timeout Etherscan sur les pages hautes -> scission aussi, ranges perdus signalés.
    try:
        start_block = _block_by_ts(start_ts, "before")
        end_block = _block_by_ts(end_ts, "before")
    except Exception as e:
        return {"error": f"Etherscan getblocknobytime: {str(e)[:150]}"}
    daily = {}
    fails: list = []
    WINDOW = 7200  # ~1 jour de blocs : requêtes légères, pagination rare
    block = start_block
    while block <= end_block:
        to_block = min(block + WINDOW, end_block)
        for pool in pools:
            topic0 = POOL_SWAP_TOPIC.get(pool.lower())
            part = _dex_scan(pool, topic0, block, to_block, 0, fails)
            for k, v in part.items():
                daily[k] = daily.get(k, 0) + v
        block = to_block + 1
    total_tx = sum(daily.values())
    rows = [{"date": d, "tx_count": v} for d, v in sorted(daily.items())]
    result = {
        "token": token_address, "chain": "ethereum",
        "pools": pools, "days": days,
        "start_date": time.strftime("%Y-%m-%d", time.gmtime(start_ts)),
        "end_date": time.strftime("%Y-%m-%d", time.gmtime(end_ts)),
        "start_block": start_block, "end_block": end_block,
        "total_tx": total_tx,
        "daily": rows,
        "note": "tx_count = nombre de swaps par jour (proxy d'activite DEX) ; volume_usd non calcule"
    }
    if fails:
        result["incomplete_ranges"] = fails[:20]
    CACHE[ckey] = (now, result)
    return result


# ------------------------------------------------------------------
# BRIQUE 3 : HYPERLIQUID (API publique, aucune clé requise)
# ------------------------------------------------------------------

HL_API = "https://api.hyperliquid.xyz/info"

def _hl_post(payload: dict) -> Any:
    import urllib.request as _ur
    req = _ur.Request(HL_API, data=json.dumps(payload).encode(),
                      headers={"Content-Type": "application/json", "User-Agent": "demcp-hourly/0.1"})
    with _ur.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode())


@mcp.tool()
def get_hl_funding(coin: str) -> dict:
    """Taux de funding actuel du perp Hyperliquid pour coin (ex. BTC, ETH, HYPE)."""
    try:
        meta = _hl_post({"type": "metaAndAssetCtxs"})
        universe = meta[0].get("universe", [])
        ctxs = meta[1] if len(meta) > 1 else []
        idx = next((i for i, a in enumerate(universe) if a.get("name", "").upper() == coin.upper()), None)
        if idx is None:
            return {"error": f"coin {coin} introuvable sur Hyperliquid"}
        ctx = ctxs[idx] if idx < len(ctxs) else {}
        return {"coin": coin.upper(), "funding_rate": ctx.get("funding"),
                "mark_price": ctx.get("markPx"), "oracle_price": ctx.get("oraclePx"),
                "open_interest": ctx.get("openInterest"), "prev_day_price": ctx.get("prevDayPx")}
    except Exception as e:
        return {"error": f"Hyperliquid funding {coin}: {str(e)[:150]}"}


@mcp.tool()
def get_hl_open_interest(coin: str) -> dict:
    """Open interest du perp Hyperliquid pour coin (ex. BTC, ETH, HYPE)."""
    r = get_hl_funding(coin)
    if "error" in r:
        return r
    return {"coin": r["coin"], "open_interest": r.get("open_interest"),
            "mark_price": r.get("mark_price")}


@mcp.tool()
def get_hl_liquidations(user: str = "", hours: int = 24) -> dict:
    """Liquidations Hyperliquid. user = adresse 0x pour ses liquidations (type userLiquidations, startTime en ms).
    Sans user: renvoie une erreur explicite (pas d'endpoint global public).
    hours <= 72."""
    h = max(1, min(72, int(hours)))
    if not user:
        return {"error": "paramètre 'user' (adresse 0x) requis — l'API Hyperliquid n'expose pas de liquidations globales publiques. Pour un coin: utiliser get_hl_funding / get_hl_open_interest."}
    if not user.lower().startswith("0x") or len(user) != 42:
        return {"error": "user invalide (0x... 42 caractères)"}
    try:
        start_ms = int(time.time() * 1000) - h * 3600000
        data = _hl_post({"type": "userLiquidations", "user": user, "startTime": start_ms})
        rows = []
        for liq in (data or []):
            rows.append({"coin": liq.get("coin"), "side": liq.get("side"),
                         "size": liq.get("sz"), "price": liq.get("px"),
                         "time": time.strftime("%Y-%m-%dT%H:%M", time.gmtime(liq.get("time", 0) / 1000))})
        return {"user": user, "hours": h, "count": len(rows), "liquidations": rows[:100]}
    except Exception as e:
        return {"error": f"Hyperliquid liquidations: {str(e)[:150]}"}


@mcp.tool()
def get_hl_user_fills(address: str, limit: int = 50) -> dict:
    """Fills (exécutions) récents d'une adresse sur Hyperliquid (audit wallet).
    address = 0x... limit <= 200."""
    if not address.lower().startswith("0x") or len(address) != 42:
        return {"error": "address invalide (0x... 42 caractères)"}
    n = max(1, min(200, int(limit)))
    try:
        data = _hl_post({"type": "userFills", "user": address})
        fills = (data or [])[:n]
        rows = [{
            "coin": f.get("coin"), "side": f.get("side"), "size": f.get("sz"),
            "price": f.get("px"), "time": time.strftime("%Y-%m-%dT%H:%M", time.gmtime(f.get("time", 0) / 1000)),
            "fee": f.get("fee"), "tid": f.get("tid"),
        } for f in fills]
        return {"address": address, "count": len(rows), "fills": rows}
    except Exception as e:
        return {"error": f"Hyperliquid userFills {address[:10]}...: {str(e)[:150]}"}

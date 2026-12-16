import os
import time
import json
import base64
import threading
import urllib.request
import urllib.error
import numpy as np
import pandas as pd
import yfinance as yf
from datetime import datetime, timezone
from flask import Flask, render_template_string

app = Flask(__name__)

# ==============================================================================
# 1. CONFIGURATION & VARIABLES D'ENVIRONNEMENT RENDER
# ==============================================================================
IG_API_KEY    = os.getenv("API_KEY", "")
IG_USERNAME   = os.getenv("USERNAME", "")
IG_PASSWORD   = os.getenv("PASSWORD", "")
IG_ACCOUNT_ID = os.getenv("ACCOUNT_ID", "")

IG_HOST     = "demo-api." + "ig." + "com"
IG_URL_BASE = "https://" + IG_HOST + "/gateway/deal"

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")
GITHUB_REPO  = os.getenv("GITHUB_REPO", "")
GITHUB_FILE  = os.getenv("GITHUB_FILE", "stats_gravite_h1.json")

CAPITAL_VIRTUEL  = 10000.0
RISQUE_PAR_TRADE = 0.015

# ==============================================================================
# 2. CONFIGURATION DES 5 ACTIFS CHAMPIONS (PARAMÈTRES VALIDÉS 10 ANS)
# ==============================================================================
ACTIFS = {
    "OR": {
        "nom": "Or (XAU/USD)", "epic": "CS.D.CFEGOLD.CFE.IP", "yf": "GC=F",
        "fenetre": 60, "z_seuil": 1.8, "pente_cg_max": 0.35, "pente_ema_min": 0.35,
        "mult_sl": 1.6, "rr": 3.0, "h_deb": 6, "h_fin": 20,
        "rayon_min": 2.8, "sl_min": 3.0, "rayon_mult": None, "sl_mult_min": None
    },
    "DAX": {
        "nom": "DAX 40", "epic": "IX.D.DAX.IFMM.IP", "yf": "^GDAXI",
        "fenetre": 60, "z_seuil": 1.8, "pente_cg_max": 0.40, "pente_ema_min": 0.25,
        "mult_sl": 2.2, "rr": 2.0, "h_deb": 7, "h_fin": 19,
        "rayon_min": None, "sl_min": None, "rayon_mult": 6.0, "sl_mult_min": 7.0
    },
    "NASDAQ": {
        "nom": "Nasdaq 100", "epic": "IX.D.NASDAQ.IEN.IP", "yf": "^NDX",
        "fenetre": 60, "z_seuil": 2.1, "pente_cg_max": 0.38, "pente_ema_min": 0.15,
        "mult_sl": 1.8, "rr": 2.5, "h_deb": 8, "h_fin": 20,
        "rayon_min": None, "sl_min": None, "rayon_mult": 4.0, "sl_mult_min": 5.0
    },
    "SP500": {
        "nom": "S&P 500", "epic": "IX.D.SPTRD.IFE.IP", "yf": "^GSPC",
        "fenetre": 60, "z_seuil": 1.5, "pente_cg_max": 0.38, "pente_ema_min": 0.15,
        "mult_sl": 1.8, "rr": 3.0, "h_deb": 8, "h_fin": 20,
        "rayon_min": None, "sl_min": None, "rayon_mult": 4.5, "sl_mult_min": 5.5
    },
    "NIKKEI": {
        "nom": "Nikkei 225", "epic": "IX.D.NIKKEI.IFM.IP", "yf": "^N225",
        "fenetre": 60, "z_seuil": 1.5, "pente_cg_max": 0.38, "pente_ema_min": 0.35,
        "mult_sl": 2.2, "rr": 3.0, "h_deb": 0, "h_fin": 14,
        "rayon_min": None, "sl_min": None, "rayon_mult": 4.5, "sl_mult_min": 5.5
    },
}

# ==============================================================================
# 3. SESSION IG REST (ANTI-BAN AKAMAI) + SECOURS TEMPS RÉEL YAHOO FINANCE
# ==============================================================================
ig_tokens = {"cst": "", "xst": ""}
prices_lock = threading.Lock()
last_call_ms = 0
last_login_attempt_s = 0

SPREADS_SECOURS = {
    "CS.D.CFEGOLD.CFE.IP": 0.80,
    "IX.D.DAX.IFMM.IP":    2.00,
    "IX.D.NASDAQ.IEN.IP":  1.50,
    "IX.D.SPTRD.IFE.IP":   0.90,
    "IX.D.NIKKEI.IFM.IP":  7.00,
}

def login_ig(forcer=False):
    global ig_tokens, last_login_attempt_s
    now_s = time.time()
    if not forcer and last_login_attempt_s > 0 and (now_s - last_login_attempt_s) < 1800:
        return False
    last_login_attempt_s = now_s

    k = IG_API_KEY.strip().strip('"').strip("'")
    u = IG_USERNAME.strip().strip('"').strip("'")
    p = IG_PASSWORD.strip().strip('"').strip("'")

    if not k or not u or not p:
        ajouter_log("⚠️ Identifiants IG manquants dans Render.")
        return False

    url = IG_URL_BASE + "/session"
    payload = json.dumps({"identifier": u, "password": p}).encode("utf-8")
    req = urllib.request.Request(url, data=payload, method="POST")
    req.add_header("X-IG-API-KEY", k)
    req.add_header("Version", "2")
    req.add_header("Content-Type", "application/json; charset=UTF-8")
    req.add_header("Accept", "application/json; charset=UTF-8")
    req.add_header("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")

    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            ig_tokens["cst"] = resp.headers.get("CST", "")
            ig_tokens["xst"] = resp.headers.get("X-SECURITY-TOKEN", "")
            ajouter_log("🔑 Connexion IG Group REST établie (OK).")
            return True
    except urllib.error.HTTPError as e:
        if e.code == 403:
            ajouter_log("🛡️ Pare-feu IG (403) sur IP Render -> Relais temps réel actif (nouvel essai IG dans 5 min).")
        else:
            ajouter_log(f"❌ Login IG HTTP {e.code}")
    except Exception as e:
        ajouter_log(f"❌ Exception Login IG : {e}")
    return False

def wait_ig_rate_limit(delai_ms=2000):
    global last_call_ms
    with prices_lock:
        now_ms = int(time.time() * 1000)
        elapsed = now_ms - last_call_ms
        if last_call_ms > 0 and elapsed < delai_ms:
            time.sleep((delai_ms - elapsed) / 1000.0)
        last_call_ms = int(time.time() * 1000)

def fetch_secours_live(epic):
    yf_sym = None
    for cfg in ACTIFS.values():
        if cfg["epic"] == epic:
            yf_sym = cfg["yf"]
            break
    if not yf_sym:
        return None
    try:
        t = yf.Ticker(yf_sym)
        px = t.fast_info.get("lastPrice") or t.fast_info.get("regularMarketPrice")
        if px is None or float(px) <= 0:
            return None
        px = float(px)
        sp = SPREADS_SECOURS.get(epic, 1.0)
        return px - sp / 2.0, px + sp / 2.0
    except Exception:
        return None

def fetch_ig_snapshot(epic):
    wait_ig_rate_limit(2000)
    k = IG_API_KEY.strip().strip('"').strip("'")
    url = f"{IG_URL_BASE}/markets/{epic}"

    def _get_snap():
        req = urllib.request.Request(url, method="GET")
        req.add_header("X-IG-API-KEY", k)
        req.add_header("CST", ig_tokens["cst"])
        req.add_header("X-SECURITY-TOKEN", ig_tokens["xst"])
        req.add_header("Version", "3")
        req.add_header("Accept", "application/json; charset=UTF-8")
        req.add_header("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36")
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))

    if not ig_tokens["cst"]:
        if not login_ig():
            return fetch_secours_live(epic)

    try:
        try:
            data = _get_snap()
        except urllib.error.HTTPError as e:
            if e.code in (401, 403):
                ig_tokens["cst"] = ""
                if login_ig():
                    data = _get_snap()
                else:
                    return fetch_secours_live(epic)
            else:
                return fetch_secours_live(epic)

        snap = data.get("snapshot", {})
        bid, ask = snap.get("bid"), snap.get("offer")
        if bid is None or ask is None:
            return fetch_secours_live(epic)
        return float(bid), float(ask)

    except Exception:
        return fetch_secours_live(epic)

def initialiser_historique_h1(sym, cfg):
    snap = fetch_ig_snapshot(cfg["epic"])
    sp_reel = (snap[1] - snap[0]) if snap else SPREADS_SECOURS.get(cfg["epic"], 1.0)

    try:
        df = yf.download(cfg["yf"], period="60d", interval="1h", progress=False)
        if df is None or len(df) < 215:
            ajouter_log(f"⚠️ {cfg['nom']} : Historique insuffisant ({0 if df is None else len(df)} bougies)")
            return None
        if isinstance(df.columns, pd.MultiIndex):
            df.columns = df.columns.get_level_values(0)
        df = df.reset_index()
        ts_col = "Datetime" if "Datetime" in df.columns else "Date"
        df["timestamp"] = pd.to_datetime(df[ts_col], utc=True)

        rows = []
        demi = sp_reel / 2.0
        for _, r in df.iterrows():
            o, h, l, c = float(r["Open"]), float(r["High"]), float(r["Low"]), float(r["Close"])
            rows.append({
                "timestamp": r["timestamp"],
                "bid_open": o - demi, "ask_open": o + demi,
                "bid_high": h - demi, "ask_high": h + demi,
                "bid_low":  l - demi, "ask_low":  l + demi,
                "bid_close": c - demi, "ask_close": c + demi,
                "spread": sp_reel
            })
        res = pd.DataFrame(rows).sort_values("timestamp").tail(250).reset_index(drop=True)
        if snap:
            now_h = pd.Timestamp.now(tz="UTC").floor("1h")
            res.loc[res.index[-1], ["timestamp", "bid_close", "ask_close", "spread"]] = [now_h, snap[0], snap[1], sp_reel]
            ajouter_log(f"✅ {cfg['nom']} : 250 bougies H1 prêtes | Prix={snap[0]:.2f} | Spread={sp_reel:.2f}")
        return res
    except Exception as e:
        ajouter_log(f"❌ Erreur init {cfg['nom']} : {e}")
        return None






# ==============================================================================
# 4. MOTEUR MATHÉMATIQUE GRAVITÉ INERTIELLE H1 + JAUGE DIRECTIONNELLE
# ==============================================================================
def analyser_signal_gravite(df, cfg):
    if df is None or len(df) < 215:
        return None, {"pct": 0, "z": 0.0, "info": "Chargement...", "pret": False}

    spread_med = df["spread"].median()
    h_o, h_h, h_l, h_c = df["bid_open"].values, df["bid_high"].values, df["bid_low"].values, df["bid_close"].values
    h_ts = df["timestamp"]

    fen = cfg["fenetre"]
    tailles = np.maximum(h_h - h_l, spread_med * 1.4)
    poids = 1.0 / tailles
    s_p = pd.Series(poids).rolling(fen).sum().shift(1).values
    s_cp = pd.Series(h_c * poids).rolling(fen).sum().shift(1).values
    s_c2p = pd.Series((h_c**2) * poids).rolling(fen).sum().shift(1).values

    cg_h1 = np.divide(s_cp, s_p, out=np.zeros_like(h_c), where=s_p != 0)
    var_h1 = np.divide(s_c2p, s_p, out=np.zeros_like(h_c), where=s_p != 0) - (cg_h1**2)
    rayon_h1 = np.sqrt(np.maximum(var_h1, 0.0))
    ema200_h1 = pd.Series(h_c).ewm(span=200, adjust=False).mean().values

    j = len(df) - 2
    rayon = rayon_h1[j]
    cg = cg_h1[j]
    heure_utc = h_ts.iloc[j].hour

    rayon_min = cfg["rayon_min"] if cfg["rayon_min"] is not None else spread_med * cfg["rayon_mult"]
    sl_min = cfg["sl_min"] if cfg["sl_min"] is not None else spread_med * cfg["sl_mult_min"]

    if rayon <= 0 or rayon < rayon_min:
        return None, {"pct": 5, "z": 0.0, "info": f"Volatilité faible ({rayon:.1f}<{rayon_min:.1f})", "pret": False}

    z_now = (h_c[j] - cg) / rayon
    z_prev = (h_c[j - 1] - cg_h1[j - 1]) / rayon_h1[j - 1] if rayon_h1[j - 1] > 0 else 0.0
    pente_cg = abs(cg - cg_h1[j - 12]) / rayon
    pente_200 = (ema200_h1[j] - ema200_h1[j - 24]) / rayon

    z_utile = z_now if pente_200 > 0 else -z_now
    pct_z = max(0, min(99, int((z_utile / cfg["z_seuil"]) * 100)))

    if heure_utc < cfg["h_deb"] or heure_utc > cfg["h_fin"]:
        diag = {"pct": pct_z, "z": round(z_now, 2), "info": f"💤 Hors horaire ({heure_utc}h UTC)", "pret": False}
    elif pente_cg > cfg["pente_cg_max"]:
        diag = {"pct": pct_z, "z": round(z_now, 2), "info": f"⏳ CG dérive ({pente_cg:.2f}>{cfg['pente_cg_max']})", "pret": False}
    elif abs(pente_200) < cfg["pente_ema_min"]:
        diag = {"pct": pct_z, "z": round(z_now, 2), "info": f"⏳ EMA200 plate ({pente_200:+.2f})", "pret": False}
    else:
        sens = "HAUSSE" if pente_200 > 0 else "BAISSE"
        diag = {"pct": pct_z, "z": round(z_now, 2), "info": f"✅ Prêt {sens} (Z={z_now:+.2f}/{cfg['z_seuil']})", "pret": True}

    direction = None
    if (z_now > cfg["z_seuil"] and z_prev <= cfg["z_seuil"]
            and h_c[j] > h_o[j] and h_c[j] > ema200_h1[j]
            and pente_200 >= cfg["pente_ema_min"]):
        direction = "BUY"
    elif (z_now < -cfg["z_seuil"] and z_prev >= -cfg["z_seuil"]
            and h_c[j] < h_o[j] and h_c[j] < ema200_h1[j]
            and pente_200 <= -cfg["pente_ema_min"]):
        direction = "SELL"

    if direction is None:
        return None, diag

    diag["pct"] = 100
    dist_sl = max(rayon * cfg["mult_sl"], sl_min)
    dist_tp = dist_sl * cfg["rr"]
    return {
        "direction": direction, "dist_sl": dist_sl, "dist_tp": dist_tp,
        "rr": cfg["rr"], "z_now": round(z_now, 2), "rayon": round(rayon, 2)
    }, diag

# ==============================================================================
# 5. ÉTAT GLOBAL (VERROU RÉENTRANT RLock) & SAUVEGARDE GITHUB
# ==============================================================================
lock_etat = threading.RLock()
etat = {
    "capital": CAPITAL_VIRTUEL, "gain_total": 0.0,
    "wins": 0, "losses": 0,
    "dernier_scan": "Démarrage...",
    "positions_ouvertes": {},
    "actifs": {
        sym: {
            "nom": cfg["nom"], "gain": 0.0, "w": 0, "l": 0,
            "dernier_prix": 0.0, "spread": 0.0,
            "pct": 0, "z": 0.0, "info": "En attente...", "pret": False
        }
        for sym, cfg in ACTIFS.items()
    },
    "journal": []
}

caches_h1 = {}
dernier_ts_h1 = {}


GH_HOST = "api." + "github." + "com"

def ajouter_log(msg):
    horo = datetime.now(timezone.utc).strftime("[%Y-%m-%d %H:%M:%S]")
    with lock_etat:
        etat["journal"].insert(0, f"{horo} {msg}")
        etat["journal"] = etat["journal"][:100]

def github_headers():
    return {
        "Authorization": f"token {GITHUB_TOKEN.strip()}",
        "Accept": "application/vnd.github.v3+json",
        "User-Agent": "IG-Bot-Render"
    }

def sauvegarder_github():
    if not GITHUB_TOKEN or not GITHUB_REPO:
        return
    url = f"https://{GH_HOST}/repos/{GITHUB_REPO.strip()}/contents/{GITHUB_FILE}"
    headers = github_headers()

    for tentative in range(1, 3):
        try:
            with lock_etat:
                contenu = json.dumps(etat, indent=2, default=str)
            req_get = urllib.request.Request(url, headers=headers, method="GET")
            sha = None
            try:
                with urllib.request.urlopen(req_get, timeout=6) as r_get:
                    sha = json.loads(r_get.read().decode("utf-8")).get("sha")
            except Exception:
                pass
            payload = {
                "message": f"Update Gravite H1 {datetime.now(timezone.utc).strftime('%H:%M')}",
                "content": base64.b64encode(contenu.encode("utf-8")).decode("utf-8"),
            }
            if sha:
                payload["sha"] = sha
            req_put = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers=headers, method="PUT")
            urllib.request.urlopen(req_put, timeout=6)
            return
        except Exception as e:
            if tentative == 1:
                time.sleep(3)
                continue
            ajouter_log(f"⚠️ GitHub Save : {e}")

def restaurer_github():
    global etat
    if not GITHUB_TOKEN or not GITHUB_REPO:
        return
    try:
        url = f"https://{GH_HOST}/repos/{GITHUB_REPO.strip()}/contents/{GITHUB_FILE}"
        headers = github_headers()
        req = urllib.request.Request(url, headers=headers, method="GET")
        with urllib.request.urlopen(req, timeout=6) as r:
            raw = base64.b64decode(json.loads(r.read().decode("utf-8"))["content"]).decode("utf-8")
            data = json.loads(raw)
            with lock_etat:
                etat.update(data)
                etat.setdefault("dernier_scan", "Restauré")
                for sym, cfg in ACTIFS.items():
                    if sym in etat["actifs"]:
                        etat["actifs"][sym].setdefault("pct", 0)
                        etat["actifs"][sym].setdefault("z", 0.0)
                        etat["actifs"][sym].setdefault("info", "En attente...")
                        etat["actifs"][sym].setdefault("pret", False)
                for sym, pos in etat.get("positions_ouvertes", {}).items():
                    pos.setdefault("pnl_latent", 0.0)
            print("[GITHUB OK] Historique Gravité H1 restauré.")
    except Exception as e:
        print(f"[GITHUB WARN] Pas d'historique existant : {e}")

# ==============================================================================
# 6. MISE À JOUR DES BOUGIES H1 EN DIRECT (SANS BOUGIES PLATES WEEK-END)
# ==============================================================================
def est_marche_ferme_weekend(now_utc):
    wd = now_utc.weekday()
    hr = now_utc.hour
    if wd == 4 and hr >= 22:
        return True
    if wd == 5:
        return True
    if wd == 6 and hr < 22:
        return True
    return False

def mettre_a_jour_bougie_h1(df, bid, ask, now_utc):
    if est_marche_ferme_weekend(now_utc):
        return df

    now_h = pd.Timestamp(now_utc).floor("1h")
    sp = ask - bid
    last_ts = df.iloc[-1]["timestamp"]

    if now_h > last_ts:
        nouvelle = pd.DataFrame([{
            "timestamp": now_h,
            "bid_open": bid, "ask_open": ask,
            "bid_high": bid, "ask_high": ask,
            "bid_low":  bid, "ask_low":  ask,
            "bid_close": bid, "ask_close": ask,
            "spread": sp
        }])
        df = pd.concat([df, nouvelle], ignore_index=True).tail(260).reset_index(drop=True)
    else:
        idx = df.index[-1]
        df.at[idx, "bid_high"]  = max(df.at[idx, "bid_high"], bid)
        df.at[idx, "ask_high"]  = max(df.at[idx, "ask_high"], ask)
        df.at[idx, "bid_low"]   = min(df.at[idx, "bid_low"], bid)
        df.at[idx, "ask_low"]   = min(df.at[idx, "ask_low"], ask)
        df.at[idx, "bid_close"] = bid
        df.at[idx, "ask_close"] = ask
        df.at[idx, "spread"]    = sp
    return df

def verifier_sl_tp_et_weekend(sym, row_cur, now_utc):
    with lock_etat:
        etat["actifs"][sym]["dernier_prix"] = round((row_cur["bid_close"] + row_cur["ask_close"]) / 2.0, 2)
        etat["actifs"][sym]["spread"] = round(row_cur["spread"], 2)

        if sym not in etat["positions_ouvertes"]:
            return

        pos = etat["positions_ouvertes"][sym]
        direction = pos["direction"]
        sl, tp = pos["sl"], pos["tp"]

        prix_actuel_sortie = row_cur["bid_close"] if direction == "BUY" else row_cur["ask_close"]
        diff_latente = (prix_actuel_sortie - pos["entry"]) if direction == "BUY" else (pos["entry"] - prix_actuel_sortie)
        pos["pnl_latent"] = round((diff_latente / pos["dist_sl"]) * pos["risque_eur"], 2)

        pnl_cloture = None
        motif = ""

        if direction == "BUY":
            if row_cur["bid_low"] <= sl:
                pnl_cloture, motif = -pos["risque_eur"], "🛑 SL TOUCHÉ"
            elif row_cur["bid_high"] >= tp:
                pnl_cloture, motif = pos["risque_eur"] * pos["rr"], "🎯 TP TOUCHÉ"
        else:
            if row_cur["ask_high"] >= sl:
                pnl_cloture, motif = -pos["risque_eur"], "🛑 SL TOUCHÉ"
            elif row_cur["ask_low"] <= tp:
                pnl_cloture, motif = pos["risque_eur"] * pos["rr"], "🎯 TP TOUCHÉ"

        if pnl_cloture is None and now_utc.weekday() == 4 and now_utc.hour >= 21:
            pnl_cloture = pos["pnl_latent"]
            motif = "🔒 CLÔTURE WEEK-END"

        if pnl_cloture is not None:
            etat["positions_ouvertes"].pop(sym)
            etat["capital"] += pnl_cloture
            etat["gain_total"] += pnl_cloture
            etat["actifs"][sym]["gain"] += pnl_cloture
            if pnl_cloture >= 0:
                etat["wins"] += 1
                etat["actifs"][sym]["w"] += 1
            else:
                etat["losses"] += 1
                etat["actifs"][sym]["l"] += 1
            ajouter_log(f"[{sym}] {motif} {direction} ({pnl_cloture:+.2f} €) | Capital={etat['capital']:,.2f} €")


def ouvrir_trade_simule(sym, sig_info, row_cur):
    with lock_etat:
        if sym in etat["positions_ouvertes"]:
            return
        direction = sig_info["direction"]
        entry = row_cur["ask_open"] if direction == "BUY" else row_cur["bid_open"]
        dist_sl, dist_tp = sig_info["dist_sl"], sig_info["dist_tp"]
        sl = entry - dist_sl if direction == "BUY" else entry + dist_sl
        tp = entry + dist_tp if direction == "BUY" else entry - dist_tp
        risque_eur = etat["capital"] * RISQUE_PAR_TRADE

        etat["positions_ouvertes"][sym] = {
            "direction": direction, "entry": entry, "sl": sl, "tp": tp,
            "dist_sl": dist_sl, "rr": sig_info["rr"], "risque_eur": risque_eur,
            "pnl_latent": 0.0
        }
        ajouter_log(
            f"[{sym}] 🚀 OUVERTURE {direction} (Z={sig_info['z_now']} | Rayon={sig_info['rayon']}) "
            f"| Entry={entry:.2f} | SL={sl:.2f} | TP={tp:.2f} | Risque={risque_eur:.2f} €"
        )

def boucle_bot():
    restaurer_github()
    login_ig()
    ajouter_log("🟢 Démarrage Moteur Gravité Inertielle H1/M5 (Filtre Week-End actif)")

    for sym, cfg in ACTIFS.items():
        df = initialiser_historique_h1(sym, cfg)
        if df is not None and len(df) >= 215:
            caches_h1[sym] = df
            dernier_ts_h1[sym] = df.iloc[-2]["timestamp"]
            _, diag = analyser_signal_gravite(df, cfg)
            verifier_sl_tp_et_weekend(sym, df.iloc[-1], datetime.now(timezone.utc))
            with lock_etat:
                etat["actifs"][sym].update(diag)

    ajouter_log("📊 Préchargement des 5 actifs terminé. Surveillance IG live active.")
    sauvegarder_github()

    while True:
        try:
            now_utc = datetime.now(timezone.utc)
            for sym, cfg in ACTIFS.items():
                df_old = caches_h1.get(sym)
                if df_old is None:
                    df_init = initialiser_historique_h1(sym, cfg)
                    if df_init is not None and len(df_init) >= 215:
                        caches_h1[sym] = df_init
                        dernier_ts_h1[sym] = df_init.iloc[-2]["timestamp"]
                    continue

                snap = fetch_ig_snapshot(cfg["epic"])
                if snap is not None:
                    df_comb = mettre_a_jour_bougie_h1(df_old, snap[0], snap[1], now_utc)
                    caches_h1[sym] = df_comb
                    verifier_sl_tp_et_weekend(sym, df_comb.iloc[-1], now_utc)

                    sig, diag = analyser_signal_gravite(df_comb, cfg)
                    with lock_etat:
                        etat["actifs"][sym].update(diag)

                    ts_cloture = df_comb.iloc[-2]["timestamp"]
                    if ts_cloture > dernier_ts_h1[sym]:
                        dernier_ts_h1[sym] = ts_cloture
                        if sig:
                            ouvrir_trade_simule(sym, sig, df_comb.iloc[-1])

            with lock_etat:
                etat["dernier_scan"] = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")

            threading.Thread(target=sauvegarder_github, daemon=True).start()
        except Exception as e:
            ajouter_log(f"⚠️ Erreur boucle : {e}")
        time.sleep(120)

bot_demarre = False
lock_boot = threading.Lock()
def lancer_bot_unique():
    global bot_demarre
    with lock_boot:
        if not bot_demarre:
            bot_demarre = True
            threading.Thread(target=boucle_bot, daemon=True).start()

lancer_bot_unique()

# ==============================================================================
# 7. INTERFACE WEB DARK MODE (RENDER)
# ==============================================================================
HTML_DASHBOARD = """
<!DOCTYPE html>
<html lang="fr">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <meta http-equiv="refresh" content="20">
  <title>Gravité Inertielle H1 — IG Group</title>
  <style>
    body { background: #0d1117; color: #e6edf3; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 0; padding: 14px; }
    .top-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; margin-bottom: 10px; }
    .card { background: #161b22; border: 1px solid #30363d; border-radius: 10px; padding: 12px; }
    .card-full { background: #161b22; border: 1px solid #30363d; border-radius: 10px; padding: 12px; margin-bottom: 14px; display: flex; justify-content: space-between; align-items: center; }
    .big-green { color: #3fb950; font-size: 1.35rem; font-weight: 700; }
    .big-red { color: #f85149; font-size: 1.35rem; font-weight: 700; }
    .sub-title { color: #8b949e; font-size: 0.72rem; text-transform: uppercase; margin-bottom: 4px; }
    .section-title { font-size: 1.02rem; font-weight: 700; margin: 14px 0 8px 0; }
    table { width: 100%; border-collapse: collapse; background: #161b22; border-radius: 10px; overflow: hidden; font-size: 0.85rem; }
    th { text-align: left; color: #8b949e; font-size: 0.72rem; padding: 10px 8px; border-bottom: 1px solid #30363d; }
    td { padding: 10px 8px; border-bottom: 1px solid #21262d; }
    .pos { color: #3fb950; font-weight: 700; }
    .neg { color: #f85149; font-weight: 700; }
    .badge-open { background: #1f6feb; color: #fff; padding: 3px 7px; border-radius: 4px; font-size: 0.72rem; font-weight: 700; display: inline-block; }
    .log-box { background: #161b22; border: 1px solid #30363d; border-radius: 10px; padding: 10px; max-height: 360px; overflow-y: auto; font-size: 0.78rem; line-height: 1.45; }
    .log-item { padding: 6px 0; border-bottom: 1px solid #21262d; }
  </style>
</head>
<body>
  <div class="top-grid">
    <div class="card">
      <div class="sub-title">Capital Clôturé (Départ 10 000 €)</div>
      <div class="{{ 'big-green' if etat.gain_total >= 0 else 'big-red' }}">
        {{ "%.2f"|format(etat.capital) }} € ({{ "%+.2f"|format(etat.gain_total) }} €)
      </div>
    </div>
    <div class="card">
      <div class="sub-title">Bilan • Scan IG : {{ etat.dernier_scan }}</div>
      <div style="font-size: 1.05rem; font-weight: 700; margin-top: 4px;">
        {{ etat.wins }} W • {{ etat.losses }} L • {{ etat.positions_ouvertes|length }}/5 En cours
      </div>
    </div>
  </div>

  <div class="card-full">
    <div>
      <div class="sub-title">Gains / Pertes Latents en Cours</div>
      <div class="{{ 'big-green' if total_latent >= 0 else 'big-red' }}">
        {{ "%+.2f"|format(total_latent) }} €
      </div>
    </div>
    <div style="text-align: right;">
      <div class="sub-title">Capital Total Estimé (Avec Latent)</div>
      <div class="{{ 'big-green' if (etat.capital + total_latent) >= 10000 else 'big-red' }}">
        {{ "%.2f"|format(etat.capital + total_latent) }} €
      </div>
    </div>
  </div>

  <div class="section-title">⚡ Portefeuille Gravité Inertielle H1 (Prix Réels IG Group)</div>
  <table>
    <thead>
      <tr>
        <th>ACTIF</th>
        <th>CLÔTURÉ</th>
        <th>LATENT</th>
        <th>PROGRESSION & STATUT</th>
      </tr>
    </thead>
    <tbody>
      {% for sym, st in etat.actifs.items() %}
      <tr>
        <td><strong>{{ st.nom }}</strong><br><span style="color:#8b949e;font-size:0.72rem;">Prix: {{ st.dernier_prix }} • Sp: {{ st.spread }}</span></td>
        <td class="{{ 'pos' if st.gain >= 0 else 'neg' }}">{{ "%+.2f"|format(st.gain) }} €<br><span style="color:#8b949e;font-size:0.7rem;font-weight:400;">{{ st.w }}W • {{ st.l }}L</span></td>
        <td>
          {% if sym in etat.positions_ouvertes %}
            {% set lat = etat.positions_ouvertes[sym].pnl_latent %}
            <span class="{{ 'pos' if lat >= 0 else 'neg' }}">{{ "%+.2f"|format(lat) }} €</span>
          {% else %}
            <span style="color:#8b949e;">—</span>
          {% endif %}
        </td>
        <td style="min-width:130px;">
          {% if sym in etat.positions_ouvertes %}
            {% set pos = etat.positions_ouvertes[sym] %}
            <span class="badge-open">{{ pos.direction }} EN COURS</span>
          {% else %}
            <div style="background:#21262d;border-radius:4px;height:7px;width:100%;overflow:hidden;margin-bottom:4px;">
              <div style="background:{{ '#3fb950' if st.pret else '#58a6ff' }};height:100%;width:{{ st.pct }}%;"></div>
            </div>
            <div style="font-size:0.72rem;color:{{ '#3fb950' if st.pret else '#8b949e' }};">{{ st.pct }}% • {{ st.info }}</div>
          {% endif %}
        </td>
      </tr>
      {% endfor %}
    </tbody>
  </table>

  <div class="section-title">Journal en direct (Cassures Gravité H1 & Exécutions)</div>
  <div class="log-box">
    {% for line in etat.journal %}
      <div class="log-item">{{ line }}</div>
    {% endfor %}
  </div>
</body>
</html>
"""

@app.route("/")
def index():
    with lock_etat:
        total_latent = sum(pos.get("pnl_latent", 0.0) for pos in etat["positions_ouvertes"].values())
        return render_template_string(HTML_DASHBOARD, etat=etat, total_latent=total_latent)

if __name__ == "__main__":
    port = int(os.getenv("PORT", 10000))
    app.run(host="0.0.0.0", port=port)



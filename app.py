import os
import time
import json
import base64
import threading
import requests
import joblib
import numpy as np
import pandas as pd
from datetime import datetime, timezone, timedelta
from flask import Flask, render_template_string

app = Flask(__name__)

# ==============================================================================
# 1. CONFIGURATION & VARIABLES D'ENVIRONNEMENT RENDER
# ==============================================================================
IG_API_KEY    = os.getenv("API_KEY", "")
IG_USERNAME   = os.getenv("USERNAME", "")
IG_PASSWORD   = os.getenv("PASSWORD", "")
IG_ACCOUNT_ID = os.getenv("ACCOUNT_ID", "")
IG_API_BASE   = "https://ig.com"

GITHUB_TOKEN  = os.getenv("GITHUB_TOKEN", "")
GITHUB_REPO   = os.getenv("GITHUB_REPO", "")
GITHUB_FILE   = os.getenv("GITHUB_FILE", "stats_ig_ml.json")

SEUIL_CONFIANCE_ML = float(os.getenv("SEUIL_ML", "0.55"))
CAPITAL_VIRTUEL    = 10000.0
RISQUE_PAR_TRADE   = 0.015

# ==============================================================================
# 2. CONFIGURATION DES 5 ACTIFS IG GROUP
# ==============================================================================
ACTIFS = {
    "EURUSD": {
        "epic": "CS.D.EURUSD.CEFM.IP", "pip": 0.0001, "max_spread": 0.00008,
        "modele_path": "modele_EURUSD.pkl"
    },
    "USDJPY": {
        "epic": "CS.D.USDJPY.MINI.IP", "pip": 0.01, "max_spread": 0.01,
        "modele_path": "modele_USDJPY.pkl"
    },
    "AUDUSD": {
        "epic": "CS.D.AUDUSD.MINI.IP", "pip": 0.0001, "max_spread": 0.00006,
        "modele_path": "modele_AUDUSD.pkl"
    },
    "GBPCHF": {
        "epic": "CS.D.GBPCHF.MINI.IP", "pip": 0.0001, "max_spread": 0.00050,
        "modele_path": "modele_GBPCHF.pkl"
    },
    "NZDCAD": {
        "epic": "CS.D.NZDCAD.MINI.IP", "pip": 0.0001, "max_spread": 0.00070,
        "modele_path": "modele_NZDCAD.pkl"
    },
}

TIMEFRAMES = [
    {"id": "EMA1H", "res": "HOUR",   "minutes": 60,   "hours": 1},
    {"id": "EMA4H", "res": "HOUR_4", "minutes": 240,  "hours": 4},
    {"id": "EMA1D", "res": "DAY",    "minutes": 1440, "hours": 24},
]

MODELES_ML = {}
for sym, cfg in ACTIFS.items():
    if os.path.exists(cfg["modele_path"]):
        MODELES_ML[sym] = joblib.load(cfg["modele_path"])
        print(f"[ML OK] Modèle chargé : {cfg['modele_path']}")
    else:
        print(f"[ML WARN] Fichier introuvable : {cfg['modele_path']}")


# ==============================================================================
# 3. SESSION IG REST (IDENTIQUE AU CODE JAVA HttpURLConnection)
# ==============================================================================
import urllib.request
import urllib.error

ig_tokens = {"cst": "", "xst": ""}
prices_lock = threading.Lock()
last_prices_call_ms = 0

def login_ig():
    global ig_tokens
    k = IG_API_KEY.strip().strip('"').strip("'")
    u = IG_USERNAME.strip().strip('"').strip("'")
    p = IG_PASSWORD.strip().strip('"').strip("'")

    if not k or not u or not p:
        ajouter_log("⚠️ Identifiants IG manquants dans Render.")
        return False

    url = f"{IG_API_BASE}/session"
    payload = json.dumps({"identifier": u, "password": p}).encode("utf-8")
    req = urllib.request.Request(url, data=payload, method="POST")
    req.add_header("X-IG-API-KEY", k)
    req.add_header("Version", "2")
    req.add_header("Content-Type", "application/json; charset=UTF-8")
    req.add_header("Accept", "application/json")
    req.add_header("User-Agent", "Java/17.0.2")

    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            ig_tokens["cst"] = resp.headers.get("CST", "")
            ig_tokens["xst"] = resp.headers.get("X-SECURITY-TOKEN", "")
            ajouter_log("🔑 Connexion IG Group REST établie (OK).")
            return True
    except urllib.error.HTTPError as e:
        err_body = e.read().decode("utf-8", errors="ignore")[:120]
        ajouter_log(f"❌ Erreur Login IG HTTP {e.code} : {err_body}")
    except Exception as e:
        ajouter_log(f"❌ Exception Login IG : {e}")
    return False

def wait_ig_rate_limit(delai_ms=10000):
    global last_prices_call_ms
    with prices_lock:
        now_ms = int(time.time() * 1000)
        elapsed = now_ms - last_prices_call_ms
        if last_prices_call_ms > 0 and elapsed < delai_ms:
            time.sleep((delai_ms - elapsed) / 1000.0)
        last_prices_call_ms = int(time.time() * 1000)

def fetch_ig_candles(epic, resolution, count=120):
    wait_ig_rate_limit(10000)
    k = IG_API_KEY.strip().strip('"').strip("'")
    url = f"{IG_API_BASE}/prices/{epic}?resolution={resolution}&max={count}&pageSize={count}&pageNumber=1"

    def _do_get():
        req = urllib.request.Request(url, method="GET")
        req.add_header("X-IG-API-KEY", k)
        req.add_header("CST", ig_tokens["cst"])
        req.add_header("X-SECURITY-TOKEN", ig_tokens["xst"])
        req.add_header("Version", "3")
        req.add_header("Accept", "application/json")
        req.add_header("User-Agent", "Java/17.0.2")
        with urllib.request.urlopen(req, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))

    try:
        try:
            data = _do_get()
        except urllib.error.HTTPError as e:
            if e.code in (401, 403) and login_ig():
                data = _do_get()
            else:
                err_body = e.read().decode("utf-8", errors="ignore")[:120]
                ajouter_log(f"⚠️ IG /prices {epic} ({resolution}) HTTP {e.code} : {err_body}")
                return None

        prices = data.get("prices", [])
        rows = []
        for p in prices:
            cp, hp, lp = p.get("closePrice", {}), p.get("highPrice", {}), p.get("lowPrice", {})
            if cp.get("bid") is None or cp.get("ask") is None:
                continue
            ts_str = p.get("snapshotTimeUTC") or p.get("snapshotTime", "")
            ts = pd.to_datetime(ts_str.replace("/", "-"), utc=True, errors="coerce")
            if pd.isna(ts):
                continue
            rows.append({
                "timestamp": ts,
                "high": (hp["bid"] + hp["ask"]) / 2.0,
                "low": (lp["bid"] + lp["ask"]) / 2.0,
                "close": (cp["bid"] + cp["ask"]) / 2.0,
                "spread": cp["ask"] - cp["bid"],
                "bid": cp["bid"], "ask": cp["ask"],
            })
        if not rows:
            ajouter_log(f"⚠️ IG /prices {epic} ({resolution}) : 0 bougie valide.")
            return None

        df = pd.DataFrame(rows).sort_values("timestamp").reset_index(drop=True)
        if count >= 60:
            ajouter_log(f"✅ IG {epic} ({resolution}) : {len(df)} bougies | Prix={df.iloc[-1]['close']:.5f}")
        return df
    except Exception as e:
        ajouter_log(f"❌ Exception IG /prices {epic} : {e}")
        return None



# ==============================================================================
# 4. CALCUL DES 11 FEATURES & PRÉDICTION LIGHTGBM
# ==============================================================================
def calculer_indicateurs_df(df):
    c, h, l = df["close"], df["high"], df["low"]
    df["ema11"] = c.ewm(span=11, adjust=False).mean()
    df["ema56"] = c.ewm(span=56, adjust=False).mean()

    tr = pd.concat([h - l, (h - c.shift(1)).abs(), (l - c.shift(1)).abs()], axis=1).max(axis=1)
    df["atr"] = tr.ewm(alpha=1/14, adjust=False).mean()

    delta = c.diff()
    gain = delta.clip(lower=0).ewm(alpha=1/14, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1/14, adjust=False).mean()
    df["rsi"] = 100 - (100 / (1 + (gain / loss.replace(0, np.nan))))

    up_move, down_move = h.diff(), -l.diff()
    plus_dm = np.where((up_move > down_move) & (up_move > 0), up_move, 0.0)
    minus_dm = np.where((down_move > up_move) & (down_move > 0), down_move, 0.0)
    plus_di = 100 * pd.Series(plus_dm, index=df.index).ewm(alpha=1/14, adjust=False).mean() / df["atr"]
    minus_di = 100 * pd.Series(minus_dm, index=df.index).ewm(alpha=1/14, adjust=False).mean() / df["atr"]
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np.nan)
    df["adx"] = dx.ewm(alpha=1/14, adjust=False).mean()
    return df

def evaluer_signal_ml(sym, tf_cfg, df_tf, df_4h, df_1d):
    if sym not in MODELES_ML or len(df_tf) < 60:
        return None, 0.0
    i = len(df_tf) - 2
    prev = i - 1
    row, row_prev = df_tf.iloc[i], df_tf.iloc[prev]

    signal = None
    if row_prev["ema11"] <= row_prev["ema56"] and row["ema11"] > row["ema56"]:
        signal = "BUY"
    elif row_prev["ema11"] >= row_prev["ema56"] and row["ema11"] < row["ema56"]:
        signal = "SELL"
    if signal is None:
        return None, 0.0

    atr = max(row["atr"], 1e-8)
    ema56_4h = df_4h.iloc[-2]["ema56"] if df_4h is not None and len(df_4h) >= 2 else row["ema56"]
    ema56_1d = df_1d.iloc[-2]["ema56"] if df_1d is not None and len(df_1d) >= 2 else row["ema56"]

    features = pd.DataFrame([{
        "adx": row["adx"], "rsi": row["rsi"],
        "ecart_emas_atr": (row["ema11"] - row["ema56"]) / atr,
        "dist_prix_ema56_atr": (row["close"] - row["ema56"]) / atr,
        "pente_ema56_atr": (row["ema56"] - row_prev["ema56"]) / atr,
        "pente_ema11_atr": (row["ema11"] - row_prev["ema11"]) / atr,
        "dist_ema56_4h_atr": (row["close"] - ema56_4h) / atr,
        "dist_ema56_1d_atr": (row["close"] - ema56_1d) / atr,
        "tf_minutes": tf_cfg["minutes"],
        "heure": row["timestamp"].hour,
        "jour_semaine": row["timestamp"].weekday(),
    }])
    proba = float(MODELES_ML[sym][signal]["model"].predict_proba(features)[0][1])
    return signal, proba

# ==============================================================================
# 5. ÉTAT GLOBAL & SAUVEGARDE GITHUB
# ==============================================================================
lock_etat = threading.Lock()
etat = {
    "capital": CAPITAL_VIRTUEL, "gain_total": 0.0,
    "wins": 0, "losses": 0, "filtres_ml": 0,
    "positions_ouvertes": {},
    "actifs": {
        sym: {"gain": 0.0, "w": 0, "l": 0, "filtres": 0, "derniere_proba": 0.0, "dernier_prix": 0.0}
        for sym in ACTIFS
    },
    "journal": []
}
caches_bougies = {sym: {} for sym in ACTIFS}
dernier_ts_traite = {sym: {} for sym in ACTIFS}

def ajouter_log(msg):
    horo = datetime.now(timezone.utc).strftime("[%Y-%m-%d %H:%M:%S]")
    with lock_etat:
        etat["journal"].insert(0, f"{horo} {msg}")
        etat["journal"] = etat["journal"][:100]

def sauvegarder_github():
    if not GITHUB_TOKEN or not GITHUB_REPO:
        return
    try:
        with lock_etat:
            contenu = json.dumps(etat, indent=2, default=str)
        url = f"https://github.com{GITHUB_REPO}/contents/{GITHUB_FILE}"
        headers = {"Authorization": f"token {GITHUB_TOKEN}", "Accept": "application/vnd.github.v3+json"}
        r_get = requests.get(url, headers=headers, timeout=5)
        sha = r_get.json().get("sha") if r_get.status_code == 200 else None
        payload = {
            "message": f"Update IG ML Sim {datetime.now(timezone.utc).strftime('%H:%M')}",
            "content": base64.b64encode(contenu.encode("utf-8")).decode("utf-8"),
        }
        if sha:
            payload["sha"] = sha
        requests.put(url, headers=headers, json=payload, timeout=5)
    except Exception:
        pass

def restaurer_github():
    global etat
    if not GITHUB_TOKEN or not GITHUB_REPO:
        return
    try:
        url = f"https://github.com{GITHUB_REPO}/contents/{GITHUB_FILE}"
        headers = {"Authorization": f"token {GITHUB_TOKEN}", "Accept": "application/vnd.github.v3+json"}
        r = requests.get(url, headers=headers, timeout=5)
        if r.status_code == 200:
            raw = base64.b64decode(r.json()["content"]).decode("utf-8")
            with lock_etat:
                etat.update(json.loads(raw))
            print("[GITHUB OK] Historique restauré.")
    except Exception as e:
        print(f"[GITHUB WARN] Pas d'historique existant : {e}")


def traiter_execution_simulee(sym, tf_id, signal, proba, row_prix, spread_max):
    cle_pos = f"{sym}_{tf_id}"
    bid, ask, spread = row_prix["bid"], row_prix["ask"], row_prix["spread"]
    atr = max(row_prix["atr"], 1e-8)

    with lock_etat:
        etat["actifs"][sym]["derniere_proba"] = round(proba * 100, 1)
        etat["actifs"][sym]["dernier_prix"] = round((bid + ask) / 2.0, 5)

        if cle_pos in etat["positions_ouvertes"]:
            pos = etat["positions_ouvertes"][cle_pos]
            if pos["direction"] != signal:
                prix_sortie = bid if pos["direction"] == "BUY" else ask
                diff = (prix_sortie - pos["entry"]) if pos["direction"] == "BUY" else (pos["entry"] - prix_sortie)
                pnl = (diff / pos["dist_sl"]) * pos["risque_eur"]
                etat["capital"] += pnl
                etat["gain_total"] += pnl
                etat["actifs"][sym]["gain"] += pnl
                if pnl >= 0:
                    etat["wins"] += 1
                    etat["actifs"][sym]["w"] += 1
                    ajouter_log(f"[{sym} {tf_id}] ✅ CLÔTURE {pos['direction']} ({pnl:+.2f} €) | Sortie={prix_sortie:.5f}")
                else:
                    etat["losses"] += 1
                    etat["actifs"][sym]["l"] += 1
                    ajouter_log(f"[{sym} {tf_id}] ❌ CLÔTURE {pos['direction']} ({pnl:+.2f} €) | Sortie={prix_sortie:.5f}")
                del etat["positions_ouvertes"][cle_pos]
            else:
                return

        if proba < SEUIL_CONFIANCE_ML:
            etat["filtres_ml"] += 1
            etat["actifs"][sym]["filtres"] += 1
            ajouter_log(f"[{sym} {tf_id}] 🤖 FILTRÉ PAR ML : Signal {signal} rejeté (Proba {proba*100:.1f}% < {SEUIL_CONFIANCE_ML*100:.0f}%)")
            return

        if spread > spread_max:
            ajouter_log(f"[{sym} {tf_id}] 🛡️ SPREAD TROP ÉLEVÉ ({spread:.5f} > {spread_max:.5f}) : {signal} ignoré")
            return

        entry = ask if signal == "BUY" else bid
        dist_sl = atr * 1.5
        sl = entry - dist_sl if signal == "BUY" else entry + dist_sl
        tp = entry + (dist_sl * 2.5) if signal == "BUY" else entry - (dist_sl * 2.5)
        risque_eur = etat["capital"] * RISQUE_PAR_TRADE

        etat["positions_ouvertes"][cle_pos] = {
            "sym": sym, "tf": tf_id, "direction": signal,
            "entry": entry, "sl": sl, "tp": tp,
            "dist_sl": dist_sl, "risque_eur": risque_eur,
            "proba": round(proba * 100, 1)
        }
        ajouter_log(f"[{sym} {tf_id}] 🚀 OUVERTURE {signal} (Proba ML {proba*100:.1f}%) | Entry={entry:.5f} | SL={sl:.5f} | TP={tp:.5f}")

def verifier_sl_tp_en_cours(sym, row_prix):
    bid, ask = row_prix["bid"], row_prix["ask"]
    with lock_etat:
        a_fermer = []
        for cle_pos, pos in etat["positions_ouvertes"].items():
            if pos["sym"] != sym:
                continue
            if pos["direction"] == "BUY":
                if bid <= pos["sl"]:
                    a_fermer.append((cle_pos, pos["sl"], -pos["risque_eur"], "SL TOUCHÉ"))
                elif bid >= pos["tp"]:
                    a_fermer.append((cle_pos, pos["tp"], pos["risque_eur"] * 2.5, "TP TOUCHÉ"))
            else:
                if ask >= pos["sl"]:
                    a_fermer.append((cle_pos, pos["sl"], -pos["risque_eur"], "SL TOUCHÉ"))
                elif ask <= pos["tp"]:
                    a_fermer.append((cle_pos, pos["tp"], pos["risque_eur"] * 2.5, "TP TOUCHÉ"))

        for cle_pos, prix_s, pnl, motif in a_fermer:
            pos = etat["positions_ouvertes"].pop(cle_pos)
            etat["capital"] += pnl
            etat["gain_total"] += pnl
            etat["actifs"][sym]["gain"] += pnl
            if pnl >= 0:
                etat["wins"] += 1
                etat["actifs"][sym]["w"] += 1
                ajouter_log(f"[{sym} {pos['tf']}] 🎯 {motif} ({pnl:+.2f} €) | Proba ML était {pos['proba']}%")
            else:
                etat["losses"] += 1
                etat["actifs"][sym]["l"] += 1
                ajouter_log(f"[{sym} {pos['tf']}] 🛑 {motif} ({pnl:+.2f} €) | Proba ML était {pos['proba']}%")

def boucle_bot():
    restaurer_github()
    login_ig()
    ajouter_log("🟢 Démarrage Simulateur IG Group + Machine Learning (tempo 10s)")

    for sym, cfg in ACTIFS.items():
        for tf in TIMEFRAMES:
            df = fetch_ig_candles(cfg["epic"], tf["res"], count=120)
            if df is not None:
                df = calculer_indicateurs_df(df)
                caches_bougies[sym][tf["id"]] = df
                dernier_ts_traite[sym][tf["id"]] = df.iloc[-2]["timestamp"]
                with lock_etat:
                    etat["actifs"][sym]["dernier_prix"] = round(df.iloc[-1]["close"], 5)

    ajouter_log("📊 Préchargement des 15 séries historiques terminé. Surveillance active.")
    sauvegarder_github()

    while True:
        try:
            now_utc = datetime.now(timezone.utc)
            for sym, cfg in ACTIFS.items():
                for tf in TIMEFRAMES:
                    df_old = caches_bougies[sym].get(tf["id"])
                    if df_old is None:
                        continue
                    last_ts = dernier_ts_traite[sym].get(tf["id"])
                    if tf["id"] == "EMA1H" or (now_utc - last_ts) >= timedelta(hours=tf["hours"] + 1):
                        df_recent = fetch_ig_candles(cfg["epic"], tf["res"], count=3)
                        if df_recent is not None and len(df_recent) >= 2:
                            df_comb = pd.concat([df_old, df_recent]).drop_duplicates(subset=["timestamp"], keep="last").sort_values("timestamp").tail(120).reset_index(drop=True)
                            df_comb = calculer_indicateurs_df(df_comb)
                            caches_bougies[sym][tf["id"]] = df_comb
                            verifier_sl_tp_en_cours(sym, df_comb.iloc[-1])

                            ts_cloture = df_comb.iloc[-2]["timestamp"]
                            if ts_cloture > last_ts:
                                dernier_ts_traite[sym][tf["id"]] = ts_cloture
                                sig, proba = evaluer_signal_ml(
                                    sym, tf, df_comb,
                                    caches_bougies[sym].get("EMA4H"),
                                    caches_bougies[sym].get("EMA1D")
                                )
                                if sig:
                                    traiter_execution_simulee(sym, tf["id"], sig, proba, df_comb.iloc[-1], cfg["max_spread"])

            threading.Thread(target=sauvegarder_github, daemon=True).start()
        except Exception as e:
            ajouter_log(f"⚠️ Erreur boucle : {e}")
        time.sleep(300)


HTML_DASHBOARD = """
<!DOCTYPE html>
<html lang="fr">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <meta http-equiv="refresh" content="15">
  <title>IG Group ML Simulator</title>
  <style>
    body { background: #0d1117; color: #e6edf3; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 0; padding: 14px; }
    .top-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; margin-bottom: 14px; }
    .card { background: #161b22; border: 1px solid #30363d; border-radius: 10px; padding: 12px; }
    .big-green { color: #3fb950; font-size: 1.45rem; font-weight: 700; }
    .big-red { color: #f85149; font-size: 1.45rem; font-weight: 700; }
    .sub-title { color: #8b949e; font-size: 0.72rem; text-transform: uppercase; margin-bottom: 4px; }
    .section-title { font-size: 1.02rem; font-weight: 700; margin: 14px 0 8px 0; }
    table { width: 100%; border-collapse: collapse; background: #161b22; border-radius: 10px; overflow: hidden; font-size: 0.85rem; }
    th { text-align: left; color: #8b949e; font-size: 0.72rem; padding: 10px 8px; border-bottom: 1px solid #30363d; }
    td { padding: 10px 8px; border-bottom: 1px solid #21262d; }
    .pos { color: #3fb950; font-weight: 700; }
    .neg { color: #f85149; font-weight: 700; }
    .log-box { background: #161b22; border: 1px solid #30363d; border-radius: 10px; padding: 10px; max-height: 360px; overflow-y: auto; font-size: 0.78rem; line-height: 1.45; }
    .log-item { padding: 6px 0; border-bottom: 1px solid #21262d; }
  </style>
</head>
<body>
  <div class="top-grid">
    <div class="card">
      <div class="sub-title">Capital Simulé (Départ 10 000 €)</div>
      <div class="{{ 'big-green' if etat.gain_total >= 0 else 'big-red' }}">
        {{ "%.2f"|format(etat.capital) }} € ({{ "%+.2f"|format(etat.gain_total) }} €)
      </div>
    </div>
    <div class="card">
      <div class="sub-title">Activité & Filtrage ML</div>
      <div style="font-size: 1.1rem; font-weight: 700; margin-top: 4px;">
        {{ etat.wins }} W • {{ etat.losses }} L • {{ etat.filtres_ml }} Filtrés ML
      </div>
    </div>
  </div>

  <div class="section-title">🤖 Performance par Actif (Prix Réels IG Group + LightGBM)</div>
  <table>
    <thead>
      <tr>
        <th>ACTIF</th>
        <th>GAIN NET</th>
        <th>TRADES / FILTRÉS</th>
        <th>DERNIÈRE PROBA ML</th>
      </tr>
    </thead>
    <tbody>
      {% for sym, st in etat.actifs.items() %}
      <tr>
        <td><strong>{{ sym }}</strong><br><span style="color:#8b949e;font-size:0.72rem;">Prix: {{ st.dernier_prix }}</span></td>
        <td class="{{ 'pos' if st.gain >= 0 else 'neg' }}">{{ "%+.2f"|format(st.gain) }} €</td>
        <td>{{ st.w }}W • {{ st.l }}L ({{ st.filtres }} bloqués)</td>
        <td style="color:#58a6ff;font-weight:700;">{{ st.derniere_proba }}%</td>
      </tr>
      {% endfor %}
    </tbody>
  </table>

  <div class="section-title">Journal en direct (Signaux EMA 11/56 & Décisions ML)</div>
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
        return render_template_string(HTML_DASHBOARD, etat=etat)

if __name__ == "__main__":
    t = threading.Thread(target=boucle_bot, daemon=True)
    t.start()
    port = int(os.getenv("PORT", 10000))
    app.run(host="0.0.0.0", port=port)
    

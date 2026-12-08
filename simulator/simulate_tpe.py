"""Simulateur de TPE (MVP 1 etape 2, etendu au MVP 2 etape B).

Lit les fichiers du generateur de la banque (cartes, commercants, profils, terminaux),
fabrique des transactions coherentes avec les habitudes de chaque carte, injecte des fraudes
et des messages invalides, puis les publie en MQTT.

Profil mvp2 (defaut) :
  - chaque carte paie dans SA ville (terminal choisi dans la ville de la carte)
  - topics  tpe/<ville>/<terminal_id>/transactions  et  tpe/<ville>/<terminal_id>/status
  - telemetrie normale : un message par terminal a intervalle fixe (--telemetry-interval, en minutes)
  - quelques messages de telemetrie invalides (batterie, signal, date future, doublon, champ manquant)
Profil mvp1 : comportement du MVP 1 a l'identique (topic tpe/<terminal_id>/transactions,
  pas de telemetrie, meme graine -> memes messages).

Fraudes injectees :   rafale (>5 transactions sur une carte en 2 minutes)  et  montant anormal.
Messages invalides :  montant negatif, champ manquant, doublon, date dans le futur.
Cas legitimes inhabituels : gros achats (label 0), pour que le modele ait quelque chose a apprendre.

Sorties :
  data/sim/ground_truth.csv        verite terrain (HORS chaine, jamais envoyee)
  data/sim/counts.json             comptages d'injection et d'emission (preuve de l'etape)
  data/bank/fraudes_confirmees.csv fraudes confirmees avec un delai (mode accelere seulement)

Le label is_fraud ne figure JAMAIS dans les messages.

Exemples :
  python simulator/simulate_tpe.py --dry-run                      # sans Mosquitto, ecrit un fichier JSONL
  python simulator/simulate_tpe.py                                # mode accelere, publie sur Mosquitto
  python simulator/simulate_tpe.py --mode realtime --days 1 --speed 600   # demonstration
"""
import argparse
import copy
import json
import os
import time
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pandas as pd

MISSING_CHOICES = ["card_id", "amount", "timestamp", "merchant_id"]
INVALID_KINDS = ["negative_amount", "missing_field", "duplicate", "future_date"]
SANS_CONTACT_LIMIT = 300.0

# ---- MVP 2 : telemetrie ----
CARD_CITY_COLUMNS = ["ville_habituelle", "ville_carte", "ville"]    # nom de la colonne ville de cartes.csv
TELE_FIELDS = ["terminal_id", "timestamp", "status", "battery_level", "tamper_alert",
               "firmware_version", "signal_strength", "reader_error_count"]
TELE_INVALID_KINDS = ["battery_out_of_range", "signal_absurd", "future_date", "duplicate", "missing_field"]
DEFAULT_FIRMWARE = "2.4.1"
P_OFFLINE_MESSAGE = 0.003      # part des mesures normales qui annoncent hors_ligne


def topic_segment(ville):
    """Segment de topic MQTT : minuscules, sans espace (= city_slug du generateur, identique dans edge/gateway.py)."""
    return str(ville).strip().lower().replace(" ", "_")


def _iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _day_start(day0, index):
    return datetime.combine(day0, datetime.min.time()) + timedelta(days=index)


def _rand_time(rng, day0, day_index, hours):
    h = int(rng.integers(hours[0], hours[1] + 1))
    return _day_start(day0, day_index) + timedelta(
        hours=h, minutes=int(rng.integers(0, 60)), seconds=int(rng.integers(0, 60)))


def _entry_mode(rng, amount):
    r = rng.random()
    if r < 0.55:
        mode, pin = "puce", True
    elif r < 0.90:
        mode, pin = "sans_contact", False
    elif r < 0.95:
        mode, pin = "bande_magnetique", bool(rng.random() < 0.5)
    else:
        mode, pin = "saisie_manuelle", False
    if mode == "sans_contact" and amount > SANS_CONTACT_LIMIT:
        mode, pin = "puce", True
    return mode, pin


def _tx(card_id, terminal, mcc_of, t, amount, entry_mode, pin):
    return {
        "transaction_id": None,
        "terminal_id": terminal["terminal_id"],
        "merchant_id": terminal["merchant_id"],
        "timestamp": _iso(t),
        "amount": round(float(amount), 2),
        "currency": "MAD",
        "card_id": card_id,
        "entry_mode": entry_mode,
        "pin_verified": bool(pin),
        "auth_response": "approuvee",
        "mcc": int(mcc_of[terminal["merchant_id"]]),
    }


def build_events(cards, profiles, terminals, mcc_of, start=date(2026, 1, 5), days=35,
                 fraud_rate=0.02, invalid_rate=0.02, legit_rate=0.005,
                 confirm_days=(3, 21), seed=42, id_prefix="TX", city_aware=False):
    """Fonction pure : retourne (events, ground_truth, fraudes_confirmees, counts).

    city_aware=False : comportement du MVP 1 (terminal tire au hasard, memes nombres aleatoires).
    city_aware=True  : chaque carte paie dans sa ville (cartes.csv doit avoir une colonne ville,
                       terminals doit avoir la cle "ville"). Les evenements portent alors "ville".
    """
    rng = np.random.default_rng(seed)
    active = cards[cards["statut"] == "Active"].sort_values("card_id").reset_index(drop=True)
    plafond = dict(zip(cards["card_id"], cards["plafond_transaction"]))
    events = []

    city_of_card, by_city = {}, {}
    if city_aware:
        col = next((c for c in CARD_CITY_COLUMNS if c in cards.columns), None)
        if col is None:
            raise ValueError(f"cartes.csv n'a aucune colonne ville parmi {CARD_CITY_COLUMNS}")
        if any("ville" not in t for t in terminals):
            raise ValueError("terminals : la cle 'ville' manque (registre des terminaux incomplet)")
        city_of_card = dict(zip(cards["card_id"], cards[col]))
        for t_ in terminals:
            by_city.setdefault(t_["ville"], []).append(t_)

    def add(t, terminal, tx, kind, detail="", dup_of=None):
        events.append({"t": t, "terminal_id": terminal["terminal_id"], "tx": tx,
                       "kind": kind, "detail": detail, "dup_of": dup_of,
                       "stream": "transactions",
                       "ville": (terminal.get("ville") if city_aware else None)})

    def pick_terminal(card_id=None):
        if city_aware:
            pool = by_city.get(city_of_card.get(card_id)) or terminals   # ville sans terminal : repli sur tous
            return pool[int(rng.integers(len(pool)))]
        return terminals[int(rng.integers(len(terminals)))]

    def pick_card():
        return active.iloc[int(rng.integers(len(active)))]["card_id"]

    # ---- 1. transactions normales (et quelques cas legitimes inhabituels) ----
    for card_id in active["card_id"]:
        p = profiles[card_id]
        for d in range(days):
            for _ in range(int(rng.poisson(p["tx_per_day"]))):
                terminal = pick_terminal(card_id)
                t = _rand_time(rng, start, d, p["active_hours"])
                legit_hard = rng.random() < legit_rate
                if legit_hard:
                    amount = p["mean_amount"] * rng.uniform(3, 5)
                else:
                    amount = max(1.0, rng.normal(p["mean_amount"], p["std_amount"]))
                amount = min(amount, plafond[card_id] * 0.95)
                mode, pin = _entry_mode(rng, amount)
                add(t, terminal, _tx(card_id, terminal, mcc_of, t, amount, mode, pin),
                    "legit_unusual" if legit_hard else "normal")

    n_base = len(events)

    # ---- 2. fraudes : moitie rafales, moitie montants anormaux ----
    target = int(round(fraud_rate * n_base / (1 - fraud_rate)))
    burst_target = target // 2
    burst_tx, burst_n = 0, 0
    while burst_tx < burst_target:
        card_id = pick_card()
        p = profiles[card_id]
        terminal = pick_terminal(card_id)
        t = _rand_time(rng, start, int(rng.integers(0, days)), p["active_hours"])
        k = int(rng.integers(6, 11))               # 6 a 10 transactions
        burst_n += 1
        for j in range(k):
            if j:
                t += timedelta(seconds=int(rng.integers(4, 13)))   # 9 ecarts max = 108 s < 2 min
            amount = min(max(5.0, p["mean_amount"] * rng.uniform(0.5, 2.0)), plafond[card_id] * 0.95)
            mode = str(rng.choice(["sans_contact", "bande_magnetique", "saisie_manuelle"]))
            if mode == "sans_contact" and amount > SANS_CONTACT_LIMIT:
                mode = "bande_magnetique"
            add(t, terminal, _tx(card_id, terminal, mcc_of, t, amount, mode, False),
                "fraud_burst", detail=f"burst_{burst_n}")
        burst_tx += k

    for _ in range(max(0, target - burst_tx)):
        card_id = pick_card()
        p = profiles[card_id]
        terminal = pick_terminal(card_id)
        t = _day_start(start, int(rng.integers(0, days))) + timedelta(
            hours=int(rng.integers(1, 6)), minutes=int(rng.integers(0, 60)), seconds=int(rng.integers(0, 60)))
        amount = min(p["mean_amount"] * rng.uniform(8, 20), plafond[card_id] * 0.98)
        mode = str(rng.choice(["saisie_manuelle", "bande_magnetique"]))
        add(t, terminal, _tx(card_id, terminal, mcc_of, t, amount, mode, False), "fraud_amount")

    # ---- 3. messages invalides, repartis entre les 4 types ----
    n_valid = len(events)
    n_invalid = int(round(invalid_rate * n_valid))
    per_kind = {k: n_invalid // 4 + (1 if i < n_invalid % 4 else 0) for i, k in enumerate(INVALID_KINDS)}
    normal_idx = [i for i, e in enumerate(events) if e["kind"] == "normal"]
    for kind, n in per_kind.items():
        for _ in range(n):
            if kind == "duplicate":
                src = int(normal_idx[int(rng.integers(len(normal_idx)))])
                add(events[src]["t"] + timedelta(seconds=int(rng.integers(1, 6))),
                    {"terminal_id": events[src]["terminal_id"], "ville": events[src]["ville"]},
                    None, "invalid_duplicate", dup_of=src)
                continue
            card_id = pick_card()
            p = profiles[card_id]
            terminal = pick_terminal(card_id)
            t = _rand_time(rng, start, int(rng.integers(0, days)), p["active_hours"])
            amount = min(max(1.0, rng.normal(p["mean_amount"], p["std_amount"])), plafond[card_id] * 0.95)
            mode, pin = _entry_mode(rng, amount)
            detail = str(rng.choice(MISSING_CHOICES)) if kind == "missing_field" else ""
            add(t, terminal, _tx(card_id, terminal, mcc_of, t, amount, mode, pin),
                f"invalid_{kind}", detail=detail)

    # ---- 4. tri chronologique, identifiants, application des defauts ----
    order = sorted(range(len(events)), key=lambda i: (events[i]["t"], i))
    final, n_id = [], 0
    for i in order:
        e = events[i]
        if e["dup_of"] is not None:
            msg = copy.deepcopy(events[e["dup_of"]]["clean"])
        else:
            n_id += 1
            e["tx"]["transaction_id"] = f"{id_prefix}-{n_id:07d}"
            e["clean"] = copy.deepcopy(e["tx"])
            msg = e["tx"]
            if e["kind"] == "invalid_negative_amount":
                msg["amount"] = -abs(msg["amount"])
            elif e["kind"] == "invalid_missing_field":
                del msg[e["detail"]]
            elif e["kind"] == "invalid_future_date":
                msg["timestamp"] = _iso(e["t"] + timedelta(days=1825))   # ~5 ans : toujours dans le futur, meme en mode accelere
        e["msg"] = msg
        final.append(e)

    # ---- 5. verite terrain, fraudes confirmees, comptages ----
    gt, fraudes = [], []
    for e in final:
        if e["kind"] == "normal":
            continue
        c = e["clean"] if "clean" in e else events[e["dup_of"]]["clean"]
        category = ("fraud" if e["kind"].startswith("fraud") else
                    "legit_hard" if e["kind"] == "legit_unusual" else "invalid")
        gt.append({"transaction_id": e["msg"]["transaction_id"], "category": category,
                   "injected_type": e["kind"], "detail": e["detail"], "card_id": c["card_id"],
                   "terminal_id": c["terminal_id"], "timestamp": _iso(e["t"]), "amount": c["amount"]})
        if category == "fraud":
            delay = int(rng.integers(confirm_days[0], confirm_days[1] + 1))
            fraudes.append({
                "fraud_id": f"F-{len(fraudes) + 1:05d}",
                "transaction_id": e["msg"]["transaction_id"],
                "card_id": c["card_id"], "terminal_id": c["terminal_id"],
                "date_transaction": e["t"].date().isoformat(),
                "date_confirmation": (e["t"].date() + timedelta(days=delay)).isoformat(),
                "source_confirmation": str(rng.choice(["chargeback", "signalement_client"])),
                "montant": c["amount"],
                "type_fraude": "rafale" if e["kind"] == "fraud_burst" else "montant_anormal",
            })

    kinds = pd.Series([e["kind"] for e in final]).value_counts().to_dict()
    n_dup = kinds.get("invalid_duplicate", 0)
    n_rej = sum(v for k, v in kinds.items() if k.startswith("invalid_") and k != "invalid_duplicate")
    n_fraud = kinds.get("fraud_burst", 0) + kinds.get("fraud_amount", 0)
    n_ok = len(final) - n_dup - n_rej
    counts = {
        "emitted_expected": len(final),
        "by_kind": {k: int(v) for k, v in sorted(kinds.items())},
        "expected_duplicates": int(n_dup),
        "expected_rejected_by_edge": int(n_rej),
        "expected_valid_after_edge": int(n_ok),
        "fraud_transactions": int(n_fraud),
        "fraud_rate_among_valid": round(n_fraud / n_ok, 4) if n_ok else 0.0,
        "params": {"start": start.isoformat(), "days": days, "fraud_rate": fraud_rate,
                   "invalid_rate": invalid_rate, "legit_rate": legit_rate,
                   "confirm_days": list(confirm_days), "seed": seed, "id_prefix": id_prefix},
    }
    return final, pd.DataFrame(gt), pd.DataFrame(fraudes), counts


def load_inputs(bank_dir, aux_dir):
    cards = pd.read_csv(os.path.join(bank_dir, "cartes.csv"))
    merchants = pd.read_csv(os.path.join(bank_dir, "commercants.csv"))
    with open(os.path.join(aux_dir, "card_profiles.json"), encoding="utf-8") as f:
        profiles = json.load(f)
    with open(os.path.join(aux_dir, "terminals.json"), encoding="utf-8") as f:
        terminals = json.load(f)
    # MVP 2 : complete avec le registre des terminaux s'il existe (ville, type, firmware...)
    registre = os.path.join(bank_dir, "terminaux.csv")
    if os.path.exists(registre):
        reg = pd.read_csv(registre).set_index("terminal_id").to_dict("index")
        for t in terminals:
            for k, v in reg.get(t["terminal_id"], {}).items():
                t.setdefault(k, v)
    return cards, profiles, terminals, dict(zip(merchants["merchant_id"], merchants["mcc"]))


def build_telemetry(terminals, start=date(2026, 1, 5), days=35, interval_min=5,
                    invalid_rate=0.01, seed=42):
    """Telemetrie normale (un message par terminal a intervalle fixe) + messages invalides.

    Generateur de nombres aleatoires independant de celui des transactions : activer la
    telemetrie ne change jamais les transactions. Retourne une liste d'evenements triables
    par "t" (memes cles que les transactions, avec stream = "status").
    """
    rng = np.random.default_rng(seed + 1000)
    day0 = _day_start(start, 0)
    n_slots = int(days * 1440 // interval_min)
    events = []
    for term in sorted(terminals, key=lambda x: x["terminal_id"]):
        offset = int(rng.integers(0, interval_min * 60))               # decalage propre au terminal
        firmware = str(term.get("firmware_reference") or DEFAULT_FIRMWARE)
        mobile = str(term.get("type_terminal", "fixe")).lower() == "mobile"
        k = np.arange(n_slots)
        hours = k * interval_min / 60.0
        if mobile:                                                     # decharge lente, recharge sous 20 %
            level0, rate = rng.uniform(60, 100), rng.uniform(0.03, 0.08)
            battery = 100 - ((100 - level0) + rate * hours) % 80
        else:                                                          # fixe : sur secteur
            battery = np.clip(rng.normal(97, 1.5, n_slots), 90, 100)
        battery = np.clip(np.rint(battery), 0, 100).astype(int)
        base = float(np.clip(rng.normal(-72, 5), -90, -55))
        signal = np.clip(np.rint(base + rng.normal(0, 3, n_slots)), -100, -40).astype(int)
        errors = rng.poisson(0.02 * interval_min, n_slots)
        offline = rng.random(n_slots) < P_OFFLINE_MESSAGE
        for i in range(n_slots):
            t = day0 + timedelta(seconds=offset + int(k[i]) * interval_min * 60)
            msg = {"terminal_id": term["terminal_id"], "timestamp": _iso(t),
                   "status": "hors_ligne" if offline[i] else "en_ligne",
                   "battery_level": int(battery[i]), "tamper_alert": False,
                   "firmware_version": firmware, "signal_strength": int(signal[i]),
                   "reader_error_count": int(errors[i])}
            events.append({"t": t, "terminal_id": term["terminal_id"], "tx": None, "msg": msg,
                           "kind": "telemetry_normal", "detail": "", "dup_of": None,
                           "stream": "status", "ville": term.get("ville")})

    # ---- messages invalides : AJOUTES a la telemetrie normale (la grille de mesures reste complete) ----
    normal = list(events)
    n_invalid = int(round(invalid_rate * len(normal))) if normal else 0
    per_kind = {kd: n_invalid // 5 + (1 if i < n_invalid % 5 else 0) for i, kd in enumerate(TELE_INVALID_KINDS)}
    for kind, n in per_kind.items():
        for _ in range(n):
            src = normal[int(rng.integers(len(normal)))]
            msg = copy.deepcopy(src["msg"])
            t = src["t"] + timedelta(seconds=int(rng.integers(1, 6) if kind == "duplicate"
                                                  else rng.integers(20, 100)))
            detail, ref = "", None
            if kind == "duplicate":
                ref = src                                   # meme (terminal_id, timestamp) : doublon exact
            else:
                msg["timestamp"] = _iso(t)                  # horodatage propre, donc distinct de la grille
                if kind == "battery_out_of_range":
                    msg["battery_level"] = int(rng.choice([-10, 101, 150, 300]))
                elif kind == "signal_absurd":
                    msg["signal_strength"] = int(rng.choice([35, 120, -300, -999]))
                elif kind == "future_date":
                    msg["timestamp"] = _iso(t + timedelta(days=1825))
                else:
                    detail = str(rng.choice(TELE_FIELDS))
                    del msg[detail]
            events.append({"t": t, "terminal_id": src["terminal_id"], "tx": None, "msg": msg,
                           "kind": f"invalid_tele_{kind}", "detail": detail, "dup_of": None,
                           "ref": ref, "stream": "status", "ville": src["ville"]})
    events.sort(key=lambda e: e["t"])
    return events


def summarize(events):
    """Comptages attendus par flux (transactions / status), au total et par ville.

    Un doublon (invalid_duplicate, invalid_tele_duplicate) est ecarte sans rejet ; les autres
    messages invalides sont rejetes ; le reste est valide.
    """
    def bucket():
        return {"emitted": 0, "duplicates": 0, "rejected": 0, "valid": 0}

    out = {"transactions": bucket(), "status": bucket(), "by_ville": {}}
    for e in events:
        stream = e.get("stream", "transactions")
        if e["kind"].endswith("_duplicate"):
            field = "duplicates"
        elif e["kind"].startswith("invalid_"):
            field = "rejected"
        else:
            field = "valid"
        targets = [out[stream]]
        if e.get("ville"):
            targets.append(out["by_ville"].setdefault(e["ville"], {"transactions": bucket(), "status": bucket()})[stream])
        for b in targets:
            b["emitted"] += 1
            b[field] += 1
    return out


def _payload_and_topic(e):
    stream = e.get("stream", "transactions")
    if e.get("ville"):                                     # MVP 2 : tpe/<ville>/<terminal_id>/<flux>
        topic = f"tpe/{topic_segment(e['ville'])}/{e['terminal_id']}/{stream}"
    else:                                                  # MVP 1
        topic = f"tpe/{e['terminal_id']}/transactions"
    return topic, json.dumps(e["msg"], ensure_ascii=False)


def _retime(e, target):
    """Mode temps reel : l'horodatage du message devient l'heure d'emission (compressee)."""
    if e.get("ref") is not None:                           # doublon de telemetrie : meme horodatage que l'original
        e["msg"]["timestamp"] = e["ref"]["msg"]["timestamp"]
    elif "timestamp" in e["msg"]:
        future = e["kind"] in ("invalid_future_date", "invalid_tele_future_date")
        shift = timedelta(days=30) if future else timedelta(0)
        e["msg"]["timestamp"] = _iso(target + shift)


def run(events, mode, speed, host, port, dry_run_path=None):
    """Publie les evenements. Retourne le nombre de messages emis."""
    t0 = events[0]["t"]
    wall0 = datetime.now(timezone.utc).replace(tzinfo=None)
    mono0 = time.monotonic()
    client, infos, out = None, [], None

    if dry_run_path:
        os.makedirs(os.path.dirname(dry_run_path) or ".", exist_ok=True)
        out = open(dry_run_path, "w", encoding="utf-8")
    else:
        import paho.mqtt.client as mqtt
        try:
            client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="tpe-simulator")
        except AttributeError:          # paho-mqtt 1.x
            client = mqtt.Client(client_id="tpe-simulator")
        try:
            client.connect(host, port, keepalive=60)
        except OSError as exc:
            raise SystemExit(f"Mosquitto injoignable sur {host}:{port} ({exc}). "
                             f"Lancez 'docker compose up -d' ou utilisez --dry-run.")
        client.loop_start()

    emitted = 0
    try:
        for e in events:
            if mode == "realtime":
                offset = (e["t"] - t0).total_seconds() / speed
                delay = mono0 + offset - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                _retime(e, wall0 + timedelta(seconds=offset))
            topic, payload = _payload_and_topic(e)
            if out:
                out.write(json.dumps({"topic": topic, "payload": json.loads(payload)}, ensure_ascii=False) + "\n")
            else:
                infos.append(client.publish(topic, payload, qos=1))
                if len(infos) >= 2000:              # contre-pression : pas plus de 2000 messages en attente
                    for info in infos:
                        info.wait_for_publish(timeout=30)
                    infos.clear()
            emitted += 1
        for info in infos:
            info.wait_for_publish(timeout=30)
    finally:
        if out:
            out.close()
        if client:
            client.loop_stop()
            client.disconnect()
    return emitted


def main():
    p = argparse.ArgumentParser(description="Simulateur de TPE (donnees synthetiques)")
    p.add_argument("--mode", choices=["accelerated", "realtime"], default="accelerated")
    p.add_argument("--days", type=int, default=35, help="duree simulee en jours")
    p.add_argument("--start", default="2026-01-05", help="premier jour simule (AAAA-MM-JJ)")
    p.add_argument("--fraud-rate", type=float, default=0.02)
    p.add_argument("--invalid-rate", type=float, default=0.02)
    p.add_argument("--legit-rate", type=float, default=0.005)
    p.add_argument("--confirm-min", type=int, default=3)
    p.add_argument("--confirm-max", type=int, default=21)
    p.add_argument("--speed", type=float, default=60.0, help="temps reel : 60 = 1 min simulee par seconde")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--id-prefix", default=None, help="prefixe des transaction_id (TX, ou TXR en temps reel)")
    p.add_argument("--profile", choices=["mvp1", "mvp2"], default="mvp2",
                   help="mvp1 = comportement du MVP 1 (sans ville ni telemetrie) ; mvp2 = villes + telemetrie")
    p.add_argument("--telemetry-interval", type=int, default=5,
                   help="minutes entre deux mesures d'un terminal (5 min -> 288 messages/terminal/jour)")
    p.add_argument("--telemetry-invalid-rate", type=float, default=0.01,
                   help="part de messages de telemetrie invalides ajoutes")
    p.add_argument("--no-telemetry", action="store_true", help="profil mvp2 sans telemetrie")
    p.add_argument("--host", default=os.getenv("MQTT_HOST", "localhost"))
    p.add_argument("--port", type=int, default=int(os.getenv("MQTT_PORT", "1883")))
    p.add_argument("--bank-dir", default="data/bank")
    p.add_argument("--aux-dir", default="data")
    p.add_argument("--sim-dir", default="data/sim")
    p.add_argument("--dry-run", action="store_true", help="ecrit les messages dans un fichier JSONL au lieu de MQTT")
    a = p.parse_args()

    realtime = a.mode == "realtime"
    prefix = a.id_prefix or ("TXR" if realtime else "TX")   # evite les collisions d'identifiants entre les deux modes
    suffix = "_realtime" if realtime else ""

    cards, profiles, terminals, mcc_of = load_inputs(a.bank_dir, a.aux_dir)
    mvp2 = a.profile == "mvp2"
    events, gt, fraudes, counts = build_events(
        cards, profiles, terminals, mcc_of, date.fromisoformat(a.start), a.days,
        a.fraud_rate, a.invalid_rate, a.legit_rate, (a.confirm_min, a.confirm_max), a.seed, prefix,
        city_aware=mvp2)

    with_tele = mvp2 and not a.no_telemetry
    if with_tele:
        expected_tele = len(terminals) * (a.days * 1440 // a.telemetry_interval)
        print(f"telemetrie : {len(terminals)} terminaux x {a.days} j toutes les {a.telemetry_interval} min "
              f"= {expected_tele} mesures (+ invalides)")
        if expected_tele > 400_000:
            print("  ATTENTION : gros volume ; augmentez --telemetry-interval ou verifiez que "
                  "emis = recus = traites avant de continuer.")
        tele = build_telemetry(terminals, date.fromisoformat(a.start), a.days,
                               a.telemetry_interval, a.telemetry_invalid_rate, a.seed)
        events = sorted(events + tele, key=lambda e: e["t"])   # tri stable : a heure egale, transaction d'abord

    summary = summarize(events)
    counts["profile"] = a.profile
    counts["emitted_expected_total"] = len(events)
    if mvp2:
        counts["by_ville"] = summary["by_ville"]
        counts["telemetry"] = {
            "enabled": with_tele, "interval_min": a.telemetry_interval,
            "invalid_rate": a.telemetry_invalid_rate if with_tele else 0.0,
            "emitted_expected": summary["status"]["emitted"],
            "expected_duplicates": summary["status"]["duplicates"],
            "expected_rejected_by_edge": summary["status"]["rejected"],
            "expected_valid_after_edge": summary["status"]["valid"],
            "by_kind": {k: int(v) for k, v in sorted(
                pd.Series([e["kind"] for e in events if e["stream"] == "status"]).value_counts().to_dict().items())},
        }

    os.makedirs(a.sim_dir, exist_ok=True)
    gt.to_csv(os.path.join(a.sim_dir, f"ground_truth{suffix}.csv"), index=False, encoding="utf-8")
    if not realtime:      # le temps reel ne doit pas ecraser les fraudes confirmees du lot accelere
        os.makedirs(a.bank_dir, exist_ok=True)
        fraudes.to_csv(os.path.join(a.bank_dir, "fraudes_confirmees.csv"), index=False, encoding="utf-8")

    dry = os.path.join(a.sim_dir, f"messages{suffix}.jsonl") if a.dry_run else None
    emitted = run(events, a.mode, a.speed, a.host, a.port, dry)
    counts["emitted_dry_run" if a.dry_run else "emitted"] = emitted
    with open(os.path.join(a.sim_dir, f"counts{suffix}.json"), "w", encoding="utf-8") as f:
        json.dump(counts, f, indent=2, ensure_ascii=False)

    print(f"messages emis : {emitted}  (attendus : {counts['emitted_expected_total']})")
    print(f"fraudes : {counts['fraud_transactions']}  |  doublons : {counts['expected_duplicates']}  "
          f"|  rejets attendus a l'Edge : {counts['expected_rejected_by_edge']}  "
          f"|  valides attendus : {counts['expected_valid_after_edge']}")
    print(f"comptages dans {a.sim_dir}/counts{suffix}.json")


if __name__ == "__main__":
    main()
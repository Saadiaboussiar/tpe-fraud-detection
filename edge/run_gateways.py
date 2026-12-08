"""Lance une passerelle Edge par ville (MVP 2, etape C) et verifie les comptages de chacune.

  python edge/run_gateways.py --idle 15              # villes lues dans data/bank/villes.csv
  python edge/run_gateways.py --villes Agadir,Rabat  # sous-ensemble
  ...puis, dans un autre terminal :  python simulator/simulate_tpe.py

Chaque passerelle est un processus gateway.py --ville <V>. Elles s'arretent toutes quand elles n'ont
rien recu depuis --idle secondes (apres avoir recu au moins un message). Le script attend la fin,
lit data/sim/edge_stats_<gateway>.json et ecrit data/sim/edge_stats_all.json.

Code de sortie 0 seulement si, pour CHAQUE passerelle :
  recus = valides + rejetes + doublons (transactions ET telemetrie) et comptages = ceux du simulateur.
"""
import argparse
import json
import os
import subprocess
import sys

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))


def default_gateway_id(ville):
    return "GW-" + str(ville).upper().replace(" ", "-")


def main():
    p = argparse.ArgumentParser(description="Une passerelle Edge par ville")
    p.add_argument("--villes", default=None, help="liste separee par des virgules (defaut : villes.csv)")
    p.add_argument("--villes-csv", default="data/bank/villes.csv")
    p.add_argument("--idle", type=float, default=15.0)
    p.add_argument("--out", default="data/edge_out")
    p.add_argument("--counts", default="data/sim/counts.json")
    p.add_argument("--sim-dir", default="data/sim")
    p.add_argument("--host", default=os.getenv("MQTT_HOST", "localhost"))
    p.add_argument("--port", default=os.getenv("MQTT_PORT", "1883"))
    p.add_argument("--batch-size", type=int, default=1000)
    p.add_argument("--batch-seconds", type=float, default=60.0)
    p.add_argument("--error-threshold", type=int, default=5)
    a = p.parse_args()

    table = pd.read_csv(a.villes_csv) if os.path.exists(a.villes_csv) else None
    villes = ([v.strip() for v in a.villes.split(",") if v.strip()] if a.villes
              else table["ville"].astype(str).tolist())
    if not villes:
        sys.exit("aucune ville")
    gw_of = {}                                           # gateway_id de villes.csv (sinon meme regle que le generateur)
    if table is not None and "gateway_id" in table.columns:
        gw_of = dict(zip(table["ville"].astype(str), table["gateway_id"].astype(str)))

    procs = {}
    for v in villes:
        gw = gw_of.get(v) or default_gateway_id(v)
        cmd = [sys.executable, os.path.join(HERE, "gateway.py"), "--ville", v, "--gateway", gw,
               "--idle", str(a.idle), "--out", a.out, "--counts", a.counts,
               "--stats", os.path.join(a.sim_dir, f"edge_stats_{gw}.json"),
               "--host", a.host, "--port", str(a.port),
               "--batch-size", str(a.batch_size), "--batch-seconds", str(a.batch_seconds),
               "--error-threshold", str(a.error_threshold)]
        procs[gw] = (v, subprocess.Popen(cmd))
    print(f"{len(procs)} passerelles lancees : {', '.join(procs)}. Lancez maintenant le simulateur.")

    try:
        codes = {gw: pr.wait() for gw, (_, pr) in procs.items()}
    except KeyboardInterrupt:
        for _, pr in procs.values():
            pr.terminate()
        codes = {gw: pr.wait() for gw, (_, pr) in procs.items()}

    gateways, tx_tot, tele_tot = {}, {}, {}
    for gw, (ville, _) in procs.items():
        path = os.path.join(a.sim_dir, f"edge_stats_{gw}.json")
        if not os.path.exists(path):
            gateways[gw] = {"ville": ville, "ok": False, "erreur": "pas de fichier de statistiques"}
            continue
        with open(path, encoding="utf-8") as f:
            st = json.load(f)
        tel = st.get("telemetry", {})
        ok = (codes[gw] == 0 and st.get("gate_received_equals_sum", False)
              and tel.get("gate_received_equals_sum", False) and st.get("matches_simulator", True))
        gateways[gw] = {"ville": ville, "ok": bool(ok), "transactions": {k: st[k] for k in
                        ("received", "validated", "rejected", "duplicates", "suspects")},
                        "telemetry": {k: tel.get(k) for k in
                                      ("received", "validated", "rejected", "duplicates", "alertes_techniques")}}
        for k, v in gateways[gw]["transactions"].items():
            tx_tot[k] = tx_tot.get(k, 0) + v
        for k, v in gateways[gw]["telemetry"].items():
            tele_tot[k] = tele_tot.get(k, 0) + (v or 0)

    all_ok = bool(gateways) and all(g["ok"] for g in gateways.values())
    out = {"gateways": gateways, "total_transactions": tx_tot, "total_telemetry": tele_tot, "all_ok": all_ok}
    os.makedirs(a.sim_dir, exist_ok=True)
    with open(os.path.join(a.sim_dir, "edge_stats_all.json"), "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2, ensure_ascii=False)

    print("\nBilan par passerelle (transactions recus/valides/rejetes/doublons | telemetrie idem)")
    for gw, g in gateways.items():
        if "transactions" not in g:
            print(f"  {gw:<22} ECHEC : {g['erreur']}")
            continue
        t, m = g["transactions"], g["telemetry"]
        print(f"  {gw:<22} {'OK ' if g['ok'] else 'ECART'}  "
              f"{t['received']}/{t['validated']}/{t['rejected']}/{t['duplicates']}  |  "
              f"{m['received']}/{m['validated']}/{m['rejected']}/{m['duplicates']}")
    print("TOUT EST COHERENT" if all_ok else "AU MOINS UNE PASSERELLE EST EN ECART")
    sys.exit(0 if all_ok else 1)


if __name__ == "__main__":
    main()
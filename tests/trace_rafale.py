"""Etape 13 (partie locale) : choisir une rafale connue et la suivre jusqu'a la sortie de l'Edge.

Lit la verite terrain (data/sim/ground_truth.csv, jamais envoyee au Cloud) et les fichiers
Parquet ecrits par l'Edge (data/edge_out/transactions). Choisit une rafale de la periode de test
(apres --apres) dont au moins une transaction a ete marquee suspecte par l'Edge, affiche son parcours
local et ecrit data/sim/rafale_trace.json.

La ligne "transaction_ids" affichee a la fin est a coller dans le widget du notebook 13.

Usage : python tests/trace_rafale.py [--apres 2026-01-27T15:38:10Z]
"""
import argparse
import glob
import json
import os

import pandas as pd

p = argparse.ArgumentParser()
p.add_argument("--apres", default="2026-01-27T15:38:10Z",
               help="debut de la periode de test (ligne 'test :' du notebook 11)")
p.add_argument("--sim-dir", default="data/sim")
p.add_argument("--edge-dir", default="data/edge_out/transactions")
a = p.parse_args()

gt = pd.read_csv(os.path.join(a.sim_dir, "ground_truth.csv"))
rafales = gt[gt["injected_type"] == "fraud_burst"].copy()
rafales["timestamp"] = pd.to_datetime(rafales["timestamp"], utc=True)

fichiers = [f for f in glob.glob(os.path.join(a.edge_dir, "*.parquet"))]
assert fichiers, f"aucun fichier Parquet dans {a.edge_dir} : lancer d'abord l'Edge"
edge = pd.concat([pd.read_parquet(f) for f in fichiers], ignore_index=True)
edge = edge[["transaction_id", "suspect", "raison_suspect", "gateway_id"]]

r = rafales.merge(edge, on="transaction_id", how="left")
debut_test = pd.Timestamp(a.apres)
candidates = (r[r["timestamp"] >= debut_test]
              .groupby("detail")
              .agg(n=("transaction_id", "size"), n_suspect=("suspect", "sum"),
                   debut=("timestamp", "min"))
              .query("n_suspect > 0")
              .sort_values("debut"))
assert len(candidates), "aucune rafale marquee suspecte dans la periode de test"

detail = candidates.index[0]
choix = r[r["detail"] == detail].sort_values("timestamp")

print(f"rafale choisie : {detail} | carte {choix['card_id'].iloc[0]} | terminal {choix['terminal_id'].iloc[0]}")
print(f"{len(choix)} transactions entre {choix['timestamp'].min()} et {choix['timestamp'].max()}")
print(choix[["transaction_id", "timestamp", "amount", "suspect", "raison_suspect"]].to_string(index=False))

n_edge = choix["suspect"].notna().sum()
assert n_edge == len(choix), "ECART : une transaction de la rafale n'est pas sortie de l'Edge"
print(f"OK : les {len(choix)} transactions sont sorties de l'Edge, dont {int(choix['suspect'].sum())} marquees suspectes")

sortie = {
    "detail": detail,
    "card_id": choix["card_id"].iloc[0],
    "terminal_id": choix["terminal_id"].iloc[0],
    "transaction_ids": choix["transaction_id"].tolist(),
    "suspect_edge": {t: bool(s) for t, s in zip(choix["transaction_id"], choix["suspect"])},
}
with open(os.path.join(a.sim_dir, "rafale_trace.json"), "w", encoding="utf-8") as f:
    json.dump(sortie, f, indent=2, ensure_ascii=False)

print("\na coller dans le widget transaction_ids du notebook 13 :")
print(",".join(sortie["transaction_ids"]))

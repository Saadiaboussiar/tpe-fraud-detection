"""Jeu de donnees synthetique minimal pour tester le simulateur et l'Edge du MVP 2 (sans le generateur)."""
import json
import os

import numpy as np
import pandas as pd

VILLES = ["Agadir", "Casablanca", "Marrakech", "Beni Mellal"]


def make_inputs(root, n_cards=40, terminals_per_city=3, with_ville=True, seed=1):
    rng = np.random.default_rng(seed)
    bank, aux = os.path.join(root, "bank"), root
    os.makedirs(bank, exist_ok=True)
    terminals, merchants = [], []
    for ci, v in enumerate(VILLES):
        for j in range(terminals_per_city):
            tid, mid = f"T-{ci}{j:02d}", f"M-{ci}{j:02d}"
            t = {"terminal_id": tid, "merchant_id": mid}
            if with_ville:
                t.update({"ville": v, "type_terminal": "mobile" if j == 0 else "fixe",
                          "firmware_reference": "2.4.1" if j < 2 else "2.3.0"})
            terminals.append(t)
            merchants.append({"merchant_id": mid, "mcc": 5411})
    cards = pd.DataFrame({
        "card_id": [f"C-{i:04d}" for i in range(n_cards)],
        "statut": "Active", "plafond_transaction": 5000.0,
        "ville_habituelle": [VILLES[i % len(VILLES)] for i in range(n_cards)]})
    profiles = {c: {"tx_per_day": 1.5, "active_hours": [8, 20], "mean_amount": 120.0, "std_amount": 40.0}
                for c in cards["card_id"]}
    cards.to_csv(os.path.join(bank, "cartes.csv"), index=False)
    pd.DataFrame(merchants).to_csv(os.path.join(bank, "commercants.csv"), index=False)
    json.dump(profiles, open(os.path.join(aux, "card_profiles.json"), "w"))
    json.dump(terminals, open(os.path.join(aux, "terminals.json"), "w"))
    return bank, aux
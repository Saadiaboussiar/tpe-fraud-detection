"""Generateur de la banque (MVP 1 et MVP 2).

Deux profils :
  --profile mvp1   Agadir seulement, 150 clients, 200 cartes, 20 commercants, 10 terminaux.
                   Retrouve exactement les donnees du MVP 1 (meme graine).
  --profile mvp2   10 villes, 450 clients, 600 cartes, 40 commercants, 50 terminaux (par defaut).
                   Ajoute la table des villes et le registre des terminaux.

Produit, de facon reproductible (graine aleatoire) :
  data/bank/clients.csv
  data/bank/cartes.csv
  data/bank/commercants.csv
  data/bank/villes.csv        (mvp2) ville, latitude, longitude, gateway_id
  data/bank/terminaux.csv     (mvp2) registre des terminaux
  data/card_profiles.json     habitudes de chaque carte (lu par le simulateur, hors pipeline)
  data/terminals.json         terminaux et leur commercant (lu par le simulateur)

fraudes_confirmees.csv n'est pas produit ici : il vient du simulateur.

Exemples :
  python generator/generate_bank.py                          # profil mvp2, 10 villes
  python generator/generate_bank.py --profile mvp1           # reproduit le MVP 1
  python generator/generate_bank.py --cities Agadir Rabat Fes --terminals 15
"""
import argparse
import json
import os
from datetime import date, timedelta

import numpy as np
import pandas as pd
from faker import Faker

# secteur -> code MCC (categorie du commercant)
SECTORS = {
    "Supermarche": 5411,
    "Restaurant": 5812,
    "Station-service": 5541,
    "Pharmacie": 5912,
    "Vetements": 5651,
    "Electronique": 5732,
    "Cafe": 5814,
    "Hotel": 7011,
}
AGE_BANDS = ["18-25", "26-35", "36-50", "51-65", "65+"]
BRANDS = ["Visa", "Mastercard"]

# Villes du MVP 2 : coordonnees APPROXIMATIVES choisies par l'equipe (a documenter).
# Noms sans accent. Elles servent a calculer des distances entre villes.
CITY_COORDS = {
    "Agadir":     (30.4278, -9.5981),
    "Casablanca": (33.5731, -7.5898),
    "Marrakech":  (31.6295, -7.9811),
    "Rabat":      (34.0209, -6.8416),
    "Fes":        (34.0181, -5.0078),
    "Tanger":     (35.7595, -5.8340),
    "Meknes":     (33.8935, -5.5473),
    "Oujda":      (34.6814, -1.9086),
    "Tetouan":    (35.5785, -5.3684),
    "Kenitra":    (34.2610, -6.5802),
}
DEFAULT_CITIES = list(CITY_COORDS)

TERMINAL_MODELS = ["PayBox-X1", "PayBox-X2", "TPE-Mini"]      # modeles fictifs
FIRMWARE_CURRENT, FIRMWARE_OLD = "2.4.1", "2.3.0"

PROFILES = {
    "mvp1": dict(clients=150, cards=200, merchants=20, terminals=10, cities=["Agadir"]),
    "mvp2": dict(clients=450, cards=600, merchants=40, terminals=50, cities=DEFAULT_CITIES),
}


def gateway_id(city):
    """Identifiant de la passerelle Edge responsable d'une ville."""
    return "GW-" + city.upper().replace(" ", "-")


def city_slug(city):
    """Ville ecrite pour un topic MQTT : minuscules, sans espace."""
    return city.lower().replace(" ", "_")


def _rand_date(rng, start: date, end: date) -> date:
    return start + timedelta(days=int(rng.integers(0, (end - start).days + 1)))


# ---------------------------------------------------------------------------
# Briques communes. L'ORDRE des tirages aleatoires est celui du MVP 1 : ne pas le changer,
# sinon le profil mvp1 ne retrouverait plus les memes donnees.
# ---------------------------------------------------------------------------
def _make_clients(rng, n_clients, cities, reference_date, balanced=False):
    # balanced : une ville apres l'autre (chaque ville a des clients), sans tirage aleatoire
    villes = [cities[i % len(cities)] for i in range(n_clients)] if balanced \
        else rng.choice(cities, n_clients)
    return pd.DataFrame({
        "client_id": [f"CL-{i:04d}" for i in range(1, n_clients + 1)],
        "ville_residence": villes,
        "tranche_age": rng.choice(AGE_BANDS, n_clients, p=[0.15, 0.30, 0.30, 0.18, 0.07]),
        "segment": rng.choice(["standard", "premium"], n_clients, p=[0.8, 0.2]),
        "date_creation": [_rand_date(rng, date(2015, 1, 1), reference_date - timedelta(days=400)).isoformat()
                          for _ in range(n_clients)],
    })


def _make_cards(rng, clients, n_cards, reference_date):
    """Chaque client a au moins une carte, le reste est reparti au hasard."""
    owners = list(clients["client_id"])
    owners += list(rng.choice(clients["client_id"], n_cards - len(clients)))
    rng.shuffle(owners)
    seg_of = dict(zip(clients["client_id"], clients["segment"]))
    city_of = dict(zip(clients["client_id"], clients["ville_residence"]))

    rows, profiles = [], {}
    for i, cid in enumerate(owners, start=1):
        card_id = f"CARD-{i:05d}"
        premium = seg_of[cid] == "premium"
        plafond_tx = 20000.0 if premium else 5000.0
        issued = _rand_date(rng, reference_date - timedelta(days=1400), reference_date - timedelta(days=200))
        rows.append({
            "card_id": card_id,
            "client_id": cid,
            "type_carte": rng.choice(["debit", "credit"], p=[0.75, 0.25]),
            "marque": rng.choice(BRANDS),
            "ville_habituelle": city_of[cid],
            "plafond_transaction": plafond_tx,
            "plafond_mensuel": plafond_tx * 5,
            "plafond_sans_contact": 300.0,
            "date_emission": issued.isoformat(),
            "date_expiration": (issued + timedelta(days=4 * 365)).isoformat(),
            "statut": "Active" if rng.random() < 0.97 else "Bloquee",
        })
        # habitudes : parametres du generateur, PAS des colonnes du CSV
        mean = float(rng.uniform(150, 900) if premium else rng.uniform(40, 350))
        start_h = int(rng.integers(8, 14))
        profiles[card_id] = {
            "mean_amount": round(mean, 2),
            "std_amount": round(mean * float(rng.uniform(0.3, 0.6)), 2),
            "active_hours": [start_h, int(min(23, start_h + rng.integers(6, 11)))],
            "tx_per_day": round(float(rng.uniform(0.3, 2.0)), 2),
        }
    return pd.DataFrame(rows), profiles


def _make_merchants(rng, fake, n_merchants, cities, balanced=False):
    sectors = rng.choice(list(SECTORS), n_merchants)
    names = [f"{s} {fake.last_name()}" for s in sectors]
    villes = [cities[i % len(cities)] for i in range(n_merchants)] if balanced \
        else rng.choice(cities, n_merchants)
    return pd.DataFrame({
        "merchant_id": [f"M-{i:03d}" for i in range(1, n_merchants + 1)],
        "nom_commercant": names,
        "secteur": sectors,
        "mcc": [SECTORS[s] for s in sectors],
        "ville": villes,
        "statut": "Actif",
    })


# ---------------------------------------------------------------------------
# Profil MVP 1 (inchange)
# ---------------------------------------------------------------------------
def generate(n_clients=150, n_cards=200, n_merchants=20, n_terminals=10,
             seed=42, cities=("Agadir",), reference_date=date(2026, 1, 1)):
    """Profil MVP 1. Retourne (clients, cartes, commercants, profils, terminaux)."""
    if n_cards < n_clients:
        raise ValueError("n_cards doit etre >= n_clients (chaque client a au moins une carte)")
    if n_terminals < 1 or n_merchants < 1:
        raise ValueError("il faut au moins un commercant et un terminal")

    rng = np.random.default_rng(seed)
    fake = Faker("fr_FR")
    Faker.seed(seed)
    cities = list(cities)

    clients = _make_clients(rng, n_clients, cities, reference_date)
    cartes, profiles = _make_cards(rng, clients, n_cards, reference_date)
    commercants = _make_merchants(rng, fake, n_merchants, cities)

    # terminaux simules (chacun appartient a un commercant)
    terminaux = [
        {"terminal_id": f"TPE-{i:03d}",
         "merchant_id": commercants["merchant_id"].iloc[(i - 1) % n_merchants],
         "ville": commercants["ville"].iloc[(i - 1) % n_merchants]}
        for i in range(1, n_terminals + 1)
    ]
    return clients, cartes, commercants, profiles, terminaux


# ---------------------------------------------------------------------------
# Profil MVP 2 : plusieurs villes, table des villes, registre des terminaux
# ---------------------------------------------------------------------------
def _make_registry(rng, commercants, n_terminals, cities, reference_date):
    """Registre des terminaux : chaque terminal est dans la ville de son commercant."""
    n = len(cities)
    per_city = [n_terminals // n + (1 if i < n_terminals % n else 0) for i in range(n)]
    rows, k = [], 0
    for city, count in zip(cities, per_city):
        owners = commercants.loc[commercants["ville"] == city, "merchant_id"].tolist()
        for j in range(count):
            k += 1
            rows.append({
                "terminal_id": f"TPE-{k:03d}",
                "merchant_id": owners[j % len(owners)],
                "ville": city,
                "type_terminal": str(rng.choice(["fixe", "mobile"], p=[0.85, 0.15])),
                "modele": str(rng.choice(TERMINAL_MODELS)),
                # version courante pour la majorite, quelques terminaux en retard de version
                "firmware_reference": str(rng.choice([FIRMWARE_CURRENT, FIRMWARE_OLD], p=[0.85, 0.15])),
                "date_installation": _rand_date(rng, date(2019, 1, 1),
                                                reference_date - timedelta(days=60)).isoformat(),
                "statut": "Actif",
            })
    return pd.DataFrame(rows)


def generate_mvp2(n_clients=450, n_cards=600, n_merchants=40, n_terminals=50,
                  seed=42, cities=tuple(DEFAULT_CITIES), reference_date=date(2026, 1, 1)):
    """Profil MVP 2. Retourne (clients, cartes, commercants, profils, terminaux, registre, villes)."""
    cities = list(cities)
    unknown = [c for c in cities if c not in CITY_COORDS]
    if unknown:
        raise ValueError(f"ville(s) sans coordonnees : {unknown}. Ajoutez-les dans CITY_COORDS")
    if len(set(cities)) != len(cities):
        raise ValueError("une ville est repetee")
    if n_cards < n_clients:
        raise ValueError("n_cards doit etre >= n_clients (chaque client a au moins une carte)")
    n = len(cities)
    if min(n_clients, n_merchants, n_terminals) < n:
        raise ValueError(f"il faut au moins un client, un commercant et un terminal par ville ({n} villes)")

    rng = np.random.default_rng(seed)
    fake = Faker("fr_FR")
    Faker.seed(seed)

    clients = _make_clients(rng, n_clients, cities, reference_date, balanced=True)
    cartes, profiles = _make_cards(rng, clients, n_cards, reference_date)
    commercants = _make_merchants(rng, fake, n_merchants, cities, balanced=True)
    registre = _make_registry(rng, commercants, n_terminals, cities, reference_date)
    villes = pd.DataFrame({
        "ville": cities,
        "latitude": [CITY_COORDS[c][0] for c in cities],
        "longitude": [CITY_COORDS[c][1] for c in cities],
        "gateway_id": [gateway_id(c) for c in cities],
    })
    terminaux = registre[["terminal_id", "merchant_id", "ville"]].to_dict("records")
    return clients, cartes, commercants, profiles, terminaux, registre, villes


def main():
    p = argparse.ArgumentParser(description="Generateur de la banque (donnees synthetiques)")
    p.add_argument("--profile", choices=sorted(PROFILES), default="mvp2")
    p.add_argument("--clients", type=int)
    p.add_argument("--cards", type=int)
    p.add_argument("--merchants", type=int)
    p.add_argument("--terminals", type=int)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--cities", nargs="+")
    p.add_argument("--out", default="data/bank", help="dossier des CSV")
    p.add_argument("--aux", default="data", help="dossier des fichiers hors pipeline (profils, terminaux)")
    a = p.parse_args()

    d = dict(PROFILES[a.profile])                      # valeurs du profil, modifiables par les options
    for key in ("clients", "cards", "merchants", "terminals", "cities"):
        if getattr(a, key) is not None:
            d[key] = getattr(a, key)

    os.makedirs(a.out, exist_ok=True)
    os.makedirs(a.aux, exist_ok=True)
    registre = villes = None
    if a.profile == "mvp1":
        clients, cartes, commercants, profiles, terminaux = generate(
            d["clients"], d["cards"], d["merchants"], d["terminals"], a.seed, d["cities"])
        stale = [f for f in ("villes.csv", "terminaux.csv") if os.path.exists(os.path.join(a.out, f))]
        if stale:
            print(f"ATTENTION : {stale} datent d'un autre profil et seraient envoyes a Databricks. "
                  f"Supprimez-les de {a.out}/ ou videz le dossier avant l'envoi.")
    else:
        clients, cartes, commercants, profiles, terminaux, registre, villes = generate_mvp2(
            d["clients"], d["cards"], d["merchants"], d["terminals"], a.seed, d["cities"])

    clients.to_csv(os.path.join(a.out, "clients.csv"), index=False, encoding="utf-8")
    cartes.to_csv(os.path.join(a.out, "cartes.csv"), index=False, encoding="utf-8")
    commercants.to_csv(os.path.join(a.out, "commercants.csv"), index=False, encoding="utf-8")
    if registre is not None:
        villes.to_csv(os.path.join(a.out, "villes.csv"), index=False, encoding="utf-8")
        registre.to_csv(os.path.join(a.out, "terminaux.csv"), index=False, encoding="utf-8")
    with open(os.path.join(a.aux, "card_profiles.json"), "w", encoding="utf-8") as f:
        json.dump(profiles, f, indent=2)
    with open(os.path.join(a.aux, "terminals.json"), "w", encoding="utf-8") as f:
        json.dump(terminaux, f, indent=2)

    print(f"profil={a.profile} clients={len(clients)} cartes={len(cartes)} commercants={len(commercants)} "
          f"terminaux={len(terminaux)} villes={len(set(d['cities']))} seed={a.seed}")
    if registre is not None:
        print(registre.groupby("ville").size().rename("terminaux").to_string())
    print(f"CSV dans {a.out}/, profils et terminaux dans {a.aux}/")


if __name__ == "__main__":
    main()
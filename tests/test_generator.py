"""Verifications de l'etape 1 : pas de doublons de cle, integrite des references, reproductibilite."""
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

from generator.generate_bank import (CITY_COORDS, DEFAULT_CITIES, city_slug, gateway_id,
                                     generate, generate_mvp2)


@pytest.fixture(scope="module")
def data():
    return generate(seed=42)


def test_no_duplicate_keys(data):
    clients, cartes, commercants, _, terminaux = data
    assert clients["client_id"].is_unique
    assert cartes["card_id"].is_unique
    assert commercants["merchant_id"].is_unique
    assert len({t["terminal_id"] for t in terminaux}) == len(terminaux)


def test_every_card_has_an_existing_client(data):
    clients, cartes, *_ = data
    assert cartes["client_id"].isin(clients["client_id"]).all()


def test_every_client_has_at_least_one_card(data):
    clients, cartes, *_ = data
    assert clients["client_id"].isin(cartes["client_id"]).all()


def test_every_terminal_has_an_existing_merchant(data):
    _, _, commercants, _, terminaux = data
    assert all(t["merchant_id"] in set(commercants["merchant_id"]) for t in terminaux)


def test_profiles_cover_all_cards(data):
    _, cartes, _, profiles, _ = data
    assert set(profiles) == set(cartes["card_id"])


def test_no_habit_columns_in_csv(data):
    _, cartes, *_ = data
    assert not {"mean_amount", "std_amount", "active_hours"} & set(cartes.columns)


def test_columns_match_contract(data):
    clients, cartes, commercants, *_ = data
    assert list(clients.columns) == ["client_id", "ville_residence", "tranche_age", "segment", "date_creation"]
    assert list(cartes.columns) == [
        "card_id", "client_id", "type_carte", "marque", "ville_habituelle", "plafond_transaction",
        "plafond_mensuel", "plafond_sans_contact", "date_emission", "date_expiration", "statut"]
    assert list(commercants.columns) == ["merchant_id", "nom_commercant", "secteur", "mcc", "ville", "statut"]


def test_same_seed_gives_same_data():
    a = generate(seed=1)[1]
    b = generate(seed=1)[1]
    pd.testing.assert_frame_equal(a, b)


def test_cards_fewer_than_clients_is_rejected():
    with pytest.raises(ValueError):
        generate(n_clients=10, n_cards=5)


# ---------------------------------------------------------------------------
# Profil MVP 2 : 10 villes, table des villes, registre des terminaux
# ---------------------------------------------------------------------------
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def mvp2():
    return generate_mvp2(seed=42)


def test_mvp1_profile_keeps_its_size_and_city():
    clients, cartes, commercants, _, terminaux = generate(seed=42)
    assert (len(clients), len(cartes), len(commercants), len(terminaux)) == (150, 200, 20, 10)
    assert set(clients["ville_residence"]) == {"Agadir"}


def test_mvp2_sizes_and_ten_cities(mvp2):
    clients, cartes, commercants, _, terminaux, registre, villes = mvp2
    assert (len(clients), len(cartes), len(commercants), len(terminaux), len(villes)) == (450, 600, 40, 50, 10)
    assert list(villes["ville"]) == DEFAULT_CITIES


def test_mvp2_every_city_has_clients_merchants_and_five_terminals(mvp2):
    clients, _, commercants, _, _, registre, villes = mvp2
    for ville in villes["ville"]:
        assert (clients["ville_residence"] == ville).any()
        assert (commercants["ville"] == ville).any()
        assert (registre["ville"] == ville).sum() == 5


def test_mvp2_keys_are_unique(mvp2):
    clients, cartes, commercants, _, _, registre, villes = mvp2
    assert clients["client_id"].is_unique and cartes["card_id"].is_unique
    assert commercants["merchant_id"].is_unique and registre["terminal_id"].is_unique
    assert villes["ville"].is_unique and villes["gateway_id"].is_unique


def test_mvp2_terminal_is_in_the_city_of_its_merchant(mvp2):
    _, _, commercants, _, _, registre, _ = mvp2
    merchant_city = dict(zip(commercants["merchant_id"], commercants["ville"]))
    assert all(merchant_city[r.merchant_id] == r.ville for r in registre.itertuples())


def test_mvp2_cards_belong_to_clients_of_a_known_city(mvp2):
    clients, cartes, _, _, _, _, villes = mvp2
    assert cartes["ville_habituelle"].isin(villes["ville"]).all()
    city_of = dict(zip(clients["client_id"], clients["ville_residence"]))
    assert all(city_of[r.client_id] == r.ville_habituelle for r in cartes.itertuples())
    assert cartes["client_id"].isin(clients["client_id"]).all()


def test_mvp2_registry_and_cities_columns_match_contract(mvp2):
    _, _, _, _, _, registre, villes = mvp2
    assert list(registre.columns) == ["terminal_id", "merchant_id", "ville", "type_terminal", "modele",
                                      "firmware_reference", "date_installation", "statut"]
    assert list(villes.columns) == ["ville", "latitude", "longitude", "gateway_id"]


def test_mvp2_registry_values(mvp2):
    _, _, _, _, _, registre, villes = mvp2
    assert set(registre["type_terminal"]) <= {"fixe", "mobile"}
    assert set(registre["statut"]) == {"Actif"}
    assert set(registre["firmware_reference"]) <= {"2.4.1", "2.3.0"}
    assert villes["latitude"].between(-90, 90).all() and villes["longitude"].between(-180, 180).all()


def test_mvp2_firmware_mostly_current_with_some_terminals_behind(mvp2):
    registre = mvp2[5]
    share_current = (registre["firmware_reference"] == "2.4.1").mean()
    assert 0.6 < share_current < 1.0


def test_mvp2_terminals_json_matches_the_registry(mvp2):
    _, _, _, _, terminaux, registre, _ = mvp2
    assert terminaux == registre[["terminal_id", "merchant_id", "ville"]].to_dict("records")


def test_mvp2_every_card_has_a_profile(mvp2):
    _, cartes, _, profiles, _, _, _ = mvp2
    assert set(profiles) == set(cartes["card_id"])


def test_mvp2_same_seed_gives_same_data():
    a, b = generate_mvp2(seed=3), generate_mvp2(seed=3)
    pd.testing.assert_frame_equal(a[1], b[1])
    pd.testing.assert_frame_equal(a[5], b[5])


@pytest.mark.parametrize("kwargs", [
    {"cities": ["Agadir", "Atlantis"]},            # ville sans coordonnees
    {"cities": ["Agadir", "Agadir"]},              # ville repetee
    {"n_terminals": 5},                            # moins de terminaux que de villes (10)
    {"n_merchants": 5},
    {"n_clients": 700, "n_cards": 600},            # moins de cartes que de clients
])
def test_mvp2_rejects_bad_inputs(kwargs):
    with pytest.raises(ValueError):
        generate_mvp2(**kwargs)


def test_mvp2_works_with_a_subset_of_cities():
    _, _, _, _, terminaux, registre, villes = generate_mvp2(cities=["Agadir", "Rabat", "Fes"], n_terminals=15)
    assert len(villes) == 3 and set(registre["ville"]) == {"Agadir", "Rabat", "Fes"}
    assert len(terminaux) == 15


def test_all_default_cities_have_coordinates_and_a_gateway():
    assert set(DEFAULT_CITIES) == set(CITY_COORDS)
    assert gateway_id("Agadir") == "GW-AGADIR" and gateway_id("El Jadida") == "GW-EL-JADIDA"
    assert city_slug("Agadir") == "agadir" and city_slug("El Jadida") == "el_jadida"


def test_cli_writes_city_and_registry_files_only_for_mvp2(tmp_path):
    def run(profile, name):
        subprocess.run([sys.executable, "generator/generate_bank.py", "--profile", profile,
                        "--out", str(tmp_path / name / "bank"), "--aux", str(tmp_path / name / "aux")],
                       cwd=ROOT, check=True, capture_output=True)
        return tmp_path / name / "bank"

    bank2 = run("mvp2", "v2")
    assert len(pd.read_csv(bank2 / "villes.csv")) == 10
    assert len(pd.read_csv(bank2 / "terminaux.csv")) == 50
    bank1 = run("mvp1", "v1")
    assert not (bank1 / "villes.csv").exists() and not (bank1 / "terminaux.csv").exists()
    assert len(pd.read_csv(bank1 / "cartes.csv")) == 200
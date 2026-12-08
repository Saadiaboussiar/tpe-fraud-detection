"""Tests MVP 2 etapes B (simulateur) et C (Edge par ville). A copier dans tests/ du depot."""
import json
import os
import sys
from collections import Counter
from datetime import date, datetime

import pyarrow.parquet as pq
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "simulator"))
sys.path.insert(0, os.path.join(ROOT, "edge"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import gateway as gw            # noqa: E402
import mvp2_fixtures as fx      # noqa: E402
import simulate_tpe as sim      # noqa: E402

START, DAYS = date(2026, 1, 5), 7


@pytest.fixture(scope="module")
def inputs(tmp_path_factory):
    d = tmp_path_factory.mktemp("mvp2")
    bank, aux = fx.make_inputs(str(d))
    return sim.load_inputs(bank, aux)


@pytest.fixture(scope="module")
def stream(inputs):
    cards, profiles, terminals, mcc = inputs
    ev, gt, fr, counts = sim.build_events(cards, profiles, terminals, mcc, START, DAYS, city_aware=True)
    tele = sim.build_telemetry(terminals, START, DAYS, 5, 0.01)
    return sorted(ev + tele, key=lambda e: e["t"]), counts


# ---------------- B : simulateur ----------------
def test_topic_segment_sans_espace():
    assert sim.topic_segment("Beni Mellal") == "beni_mellal" == gw.topic_segment("Beni Mellal")
    assert gw.default_gateway_id("Beni Mellal") == "GW-BENI-MELLAL"


def test_transactions_dans_la_ville_de_la_carte(inputs, stream):
    cards = inputs[0]
    city = dict(zip(cards["card_id"], cards["ville_habituelle"]))
    for e in stream[0]:
        if e["stream"] == "transactions" and "card_id" in e["msg"]:
            assert e["ville"] == city[e["msg"]["card_id"]]


def test_topics_mvp2(stream):
    for e in stream[0][:2000]:
        topic, payload = sim._payload_and_topic(e)
        parts = topic.split("/")
        assert parts[0] == "tpe" and parts[1] == sim.topic_segment(e["ville"])
        assert parts[3] == e["stream"]
        assert "is_fraud" not in payload


def test_mvp1_inchange(inputs):
    cards, profiles, terminals, mcc = inputs
    a = sim.build_events(cards, profiles, terminals, mcc, START, DAYS)            # city_aware=False
    b = sim.build_events(cards, profiles, terminals, mcc, START, DAYS)
    assert [e["msg"] for e in a[0]] == [e["msg"] for e in b[0]]
    assert sim._payload_and_topic(a[0][0])[0] == f"tpe/{a[0][0]['terminal_id']}/transactions"


def test_telemetrie_independante_des_transactions(inputs):
    cards, profiles, terminals, mcc = inputs
    a = sim.build_events(cards, profiles, terminals, mcc, START, DAYS, city_aware=True)[0]
    sim.build_telemetry(terminals, START, DAYS, 5, 0.01)
    b = sim.build_events(cards, profiles, terminals, mcc, START, DAYS, city_aware=True)[0]
    assert [e["msg"] for e in a] == [e["msg"] for e in b]


def test_volume_telemetrie_normale(inputs):
    terminals = inputs[2]
    tele = sim.build_telemetry(terminals, START, DAYS, 5, 0.0)
    assert len(tele) == len(terminals) * DAYS * 288
    assert Counter(e["kind"] for e in tele) == {"telemetry_normal": len(tele)}


def test_valeurs_normales_de_telemetrie(inputs):
    terminals = inputs[2]
    fw = {t["terminal_id"]: t["firmware_reference"] for t in terminals}
    for e in sim.build_telemetry(terminals, START, 2, 5, 0.0):
        m = e["msg"]
        assert 0 <= m["battery_level"] <= 100 and -100 <= m["signal_strength"] <= -40
        assert m["tamper_alert"] is False and m["firmware_version"] == fw[m["terminal_id"]]
        assert m["status"] in ("en_ligne", "hors_ligne") and m["reader_error_count"] >= 0


def test_telemetrie_invalide_toutes_les_familles(inputs):
    tele = sim.build_telemetry(inputs[2], START, DAYS, 5, 0.01)
    kinds = Counter(e["kind"] for e in tele if e["kind"] != "telemetry_normal")
    assert set(kinds) == {f"invalid_tele_{k}" for k in sim.TELE_INVALID_KINDS}


def test_summarize_coherent(stream):
    s = sim.summarize(stream[0])
    for flux in ("transactions", "status"):
        b = s[flux]
        assert b["emitted"] == b["duplicates"] + b["rejected"] + b["valid"]
    assert sum(v[f]["emitted"] for v in s["by_ville"].values() for f in ("transactions", "status")) == len(stream[0])


# ---------------- C : Edge ----------------
NOW = datetime(2026, 12, 7, 12, 0, 0)


def good_status(**kw):
    m = {"terminal_id": "T-1", "timestamp": "2026-01-05T10:00:00Z", "status": "en_ligne", "battery_level": 80,
         "tamper_alert": False, "firmware_version": "2.4.1", "signal_strength": -70, "reader_error_count": 0}
    m.update(kw)
    return m


@pytest.mark.parametrize("patch,reason", [
    ({"battery_level": 101}, "batterie_hors_plage"), ({"battery_level": -1}, "batterie_hors_plage"),
    ({"signal_strength": 20}, "signal_hors_plage"), ({"signal_strength": -999}, "signal_hors_plage"),
    ({"firmware_version": "v2"}, "firmware_format_invalide"),
    ({"timestamp": "2030-01-01T00:00:00Z"}, "date_future"),
    ({"timestamp": "pas une date"}, "horodatage_invalide"),
    ({"status": "dort"}, "valeur_invalide:status"),
    ({"battery_level": "80"}, "type_invalide:battery_level"),
    ({"tamper_alert": 1}, "type_invalide:tamper_alert"),
    ({"reader_error_count": -3}, "valeur_invalide:reader_error_count"),
])
def test_validate_status_rejets(patch, reason):
    assert gw.validate_status(good_status(**patch), NOW)[0] == reason


def test_validate_status_champ_manquant():
    m = good_status()
    del m["signal_strength"]
    assert gw.validate_status(m, NOW)[0] == "champ_manquant:signal_strength"
    assert gw.validate_status(good_status(), NOW)[0] is None


def make_proc(ville="Agadir", **kw):
    out = []
    return gw.EdgeProcessor("GW-X", lambda fam, rec: out.append((fam, rec)), now_fn=lambda: NOW,
                            ville=ville, **kw), out


def test_dedup_telemetrie_sur_terminal_et_horodatage():
    proc, out = make_proc()
    for _ in range(3):
        proc.handle_status(json.dumps(good_status()))
    proc.handle_status(json.dumps(good_status(timestamp="2026-01-05T10:05:00Z")))
    proc.handle_status(json.dumps(good_status(terminal_id="T-2")))
    t = proc.tele_stats
    assert (t["received"], t["validated"], t["duplicates"]) == (5, 3, 2)
    assert [f for f, _ in out] == ["etat_tpe"] * 3


def test_alertes_techniques():
    proc, out = make_proc(error_threshold=5)
    proc.handle_status(json.dumps(good_status(timestamp="2026-01-05T10:00:00Z", tamper_alert=True, reader_error_count=9)))
    proc.handle_status(json.dumps(good_status(timestamp="2026-01-05T10:05:00Z", reader_error_count=5)))
    proc.handle_status(json.dumps(good_status(timestamp="2026-01-05T10:10:00Z", reader_error_count=4)))
    recs = [r for _, r in out]
    assert [(r["alerte_technique"], r["raison_alerte"]) for r in recs] == [
        (True, "tamper"), (True, "erreurs_lecteur"), (False, None)]
    assert proc.tele_stats["alertes_techniques"] == 2


def test_rejet_de_telemetrie_va_dans_rejets_avec_flux():
    proc, out = make_proc()
    proc.handle_status("pas du json")
    proc.handle_status(json.dumps(good_status(battery_level=500)))
    assert [f for f, _ in out] == ["rejets", "rejets"]
    assert {r["flux"] for _, r in out} == {"etat_tpe"} and out[0][1]["niveau_rejet"] == "Edge"
    assert proc.tele_stats["rejected"] == 2 and proc.stats["rejected"] == 0   # flux separes
    assert proc.tele_reject_reasons == {"json_invalide": 1, "batterie_hors_plage": 1}


def test_ville_dans_les_enregistrements_et_mvp1_sans_ville():
    proc, out = make_proc(ville="Agadir")
    proc.handle_status(json.dumps(good_status()))
    assert out[0][1]["ville"] == "Agadir"
    proc1, out1 = make_proc(ville=None)          # MVP 1 : schemas et colonnes inchanges
    proc1.handle_status(json.dumps(good_status()))
    assert "ville" not in gw.SCHEMAS["transactions"].names and "flux" not in gw.SCHEMAS["rejets"].names
    assert "ville" in gw.SCHEMAS_V2["transactions"].names and "flux" in gw.SCHEMAS_V2["rejets"].names


def test_handle_message_aiguille_par_topic():
    proc, _ = make_proc()
    proc.handle_message("tpe/Agadir/T-1/status", json.dumps(good_status()))
    proc.handle_message("tpe/Agadir/T-1/transactions", "pas du json")
    assert proc.tele_stats["received"] == 1 and proc.stats["received"] == 1


def route(topic, ville):
    seg = gw.topic_segment(ville)
    p = topic.split("/")
    return len(p) == 4 and p[0] == "tpe" and p[1] == seg and p[3] in ("transactions", "status")


def test_bout_en_bout_par_passerelle(stream, tmp_path):
    """Rejoue le flux du simulateur dans une passerelle par ville : comptages = ceux du simulateur."""
    events, _ = stream
    summary = sim.summarize(events)["by_ville"]
    now_fn = lambda: datetime(2026, 12, 7, 12, 0, 0)
    gws = {}
    for v in summary:
        sink = gw.ParquetSink(str(tmp_path), f"GW-{v}", batch_size=500, schemas=gw.SCHEMAS_V2)
        gws[v] = (gw.EdgeProcessor(f"GW-{v}", sink.publier, now_fn=now_fn, ville=v), sink)
    for e in events:
        topic, payload = sim._payload_and_topic(e)
        hits = [v for v in gws if route(topic, v)]
        assert len(hits) == 1                       # un message n'est lu que par UNE passerelle
        gws[hits[0]][0].handle_message(topic, payload)
    for v, (proc, sink) in gws.items():
        sink.flush_all()
        exp = summary[v]
        for name, st, key in (("transactions", proc.stats, "transactions"), ("telemetry", proc.tele_stats, "status")):
            assert st["received"] == st["validated"] + st["rejected"] + st["duplicates"]
            assert (st["received"], st["validated"], st["rejected"], st["duplicates"]) == (
                exp[key]["emitted"], exp[key]["valid"], exp[key]["rejected"], exp[key]["duplicates"]), (v, name)
    # fichiers Parquet : memes colonnes dans tous les fichiers d'une famille, lignes = valides
    rows = Counter()
    for fam in ("transactions", "etat_tpe", "rejets"):
        for f in (tmp_path / fam).glob("*.parquet"):
            t = pq.read_table(f)
            assert t.schema.names == gw.SCHEMAS_V2[fam].names
            rows[fam] += t.num_rows
    s = sim.summarize(events)
    assert rows["transactions"] == s["transactions"]["valid"]
    assert rows["etat_tpe"] == s["status"]["valid"]
    assert rows["rejets"] == s["transactions"]["rejected"] + s["status"]["rejected"]
    assert not list(tmp_path.rglob("*.tmp"))
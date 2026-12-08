"""Tests du nettoyage --reset de edge/upload.py (faux client Databricks, aucun acces reseau)."""
import importlib.util
import os
import sys
from types import SimpleNamespace

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
spec = importlib.util.spec_from_file_location("upload", os.path.join(ROOT, "edge", "upload.py"))
up = importlib.util.module_from_spec(spec)
spec.loader.exec_module(up)


class FakeFiles:
    def __init__(self, tree):
        self.tree = set(tree)                         # chemins de fichiers
        self.dirs = {os.path.dirname(f) for f in tree}
        self.deleted = []

    def _children(self, path):
        path = path.rstrip("/")
        out = {}
        for f in self.tree:
            if f.startswith(path + "/"):
                first = f[len(path) + 1:].split("/")[0]
                full = f"{path}/{first}"
                out[full] = f != full
        return out

    def list_directory_contents(self, path):
        kids = self._children(path)
        if not kids and path not in self.dirs:
            raise Exception("NOT_FOUND: directory does not exist")
        return [SimpleNamespace(path=p, is_directory=d) for p, d in sorted(kids.items())]

    def delete(self, path):
        self.tree.remove(path)
        self.deleted.append(path)

    def delete_directory(self, path):
        assert not self._children(path), f"dossier non vide : {path}"


IOT, BANK = "/Volumes/tpe_fraud/landing/iot", "/Volumes/tpe_fraud/landing/bank"


def client():
    return SimpleNamespace(files=FakeFiles([
        f"{IOT}/transactions/a.parquet", f"{IOT}/transactions/b.parquet",
        f"{IOT}/etat_tpe/c.parquet", f"{IOT}/rejets/d.parquet",
        f"{BANK}/cartes.csv", f"{BANK}/villes.csv",
        "/Volumes/tpe_fraud/landing/checkpoints/x/offsets"]))


def test_wipe_vide_le_volume_et_pas_les_autres():
    c = client()
    assert up.wipe_volume(c, IOT) == 4
    assert up.wipe_volume(c, BANK) == 2
    assert c.files.tree == {"/Volumes/tpe_fraud/landing/checkpoints/x/offsets"}   # checkpoints intacts


def test_dry_run_ne_supprime_rien():
    c = client()
    assert up.wipe_volume(c, IOT, dry_run=True) == 4
    assert c.files.deleted == []


def test_volume_inexistant_donne_zero():
    c = SimpleNamespace(files=FakeFiles([]))
    assert up.wipe_volume(c, IOT, log=lambda *_: None) == 0


@pytest.mark.parametrize("bad", ["/", "/Volumes", "/Volumes/tpe_fraud", "/Volumes/tpe_fraud/landing",
                                 "/Workspace/x/y/z", "tpe_fraud/landing/iot/x"])
def test_garde_fou_refuse_ce_qui_n_est_pas_un_volume(bad):
    with pytest.raises(ValueError):
        up.wipe_volume(client(), bad)


def test_autre_erreur_est_remontee():
    class Boom(FakeFiles):
        def list_directory_contents(self, path):
            raise Exception("PERMISSION_DENIED")
    with pytest.raises(Exception, match="PERMISSION_DENIED"):
        up.wipe_volume(SimpleNamespace(files=Boom([])), IOT)


def test_reset_puis_envoi_complet(tmp_path):
    """Apres un reset, l'etat local est vide : tout est renvoye."""
    c = client()
    f = tmp_path / "t.csv"; f.write_text("a\n1\n")
    sent = {}
    c.files.upload = lambda remote, fh, overwrite=True: sent.__setitem__(remote, fh.read())
    c.files.get_metadata = lambda remote: SimpleNamespace(content_length=len(sent[remote]))
    c.files.create_directory = lambda p: None
    state = tmp_path / "state.json"
    u = up.Uploader(c, state, sleep=lambda s: None)
    u.run([(f, f"{IOT}/bank_t.csv")])
    assert u.run([(f, f"{IOT}/bank_t.csv")])["skipped_already_sent"] == 1
    up.wipe_volume(c, IOT); state.unlink()
    u2 = up.Uploader(c, state, sleep=lambda s: None)
    assert u2.run([(f, f"{IOT}/bank_t.csv")])["sent"] == [f"{IOT}/bank_t.csv"]
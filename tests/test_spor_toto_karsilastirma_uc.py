"""GET /api/spor-toto/karsilastirma: bir maçın 10 boyutlu kartları + MR. Toto görüşü. Yalnız admin; görüş veritabanındaki MR. Toto yorumundan (yoksa paketteki özetten) AYNEN gelir."""
import json
from datetime import datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.routers import spor_toto_karsilastirma as r

client = TestClient(app)
F = Path(__file__).parent / "fixtures" / "spor_toto_karsilastirma"
ADMIN = {"X-Sunucu-Anahtari": "gizli", "X-Yetki": "admin", "X-Kullanici-Email": "fuat@greysports.tv"}
MAC = json.loads((F / "mac_10.json").read_text())
VERI = json.loads((F / "veri_10.json").read_text())
MAC["ozet"] = "Paket özeti. Tercihim 2 olacak."
PAKET = {"hafta": {"no": 377}, "maclar": [MAC]}
DB_YORUM = {}


@pytest.fixture(autouse=True)
def sahte(monkeypatch):
    DB_YORUM.clear()
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")
    monkeypatch.setattr(r, "paket_oku", lambda d=None: {"donem_no": 377, "kapanis": datetime(2026, 12, 26), "paket": PAKET, "guncellendi": datetime(2026, 12, 21)} if d in (None, 377) else None)
    monkeypatch.setattr(r, "veri_topla", lambda mac, donem_no: VERI)
    monkeypatch.setattr(r, "gorus_oku", lambda donem_no, mac_no: DB_YORUM.get(mac_no))


def al(**q):
    return client.get("/api/spor-toto/karsilastirma", params={"mac_no": 10, **q}, headers=ADMIN)


def test_admin_ister():
    assert client.get("/api/spor-toto/karsilastirma", params={"mac_no": 10}).status_code == 401
    assert client.get("/api/spor-toto/karsilastirma", params={"mac_no": 10}, headers={"X-Sunucu-Anahtari": "gizli", "X-Yetki": "uye"}).status_code == 403


def test_kartlar_ve_olasiliklar_gelir():
    j = al().json()
    assert j["donem_no"] == 377 and j["mac_no"] == 10 and len(j["kartlar"]) == 10 and sum(j["p"]) == 100


def test_gorus_veritabanindaki_yorumdan_aynen():
    DB_YORUM[10] = "DB yorumu. Tercihim 1-0-2 olacak."
    assert al().json()["gorus"] == {"metin": "DB yorumu. Tercihim 1-0-2 olacak.", "kaynak": "yorum"}


def test_gorus_yorum_bos_ya_da_yoksa_paket_ozeti():
    DB_YORUM[10] = "  "
    assert al().json()["gorus"] == {"metin": "Paket özeti. Tercihim 2 olacak.", "kaynak": "paket"}


def test_gorus_hic_yoksa_none():
    m = dict(MAC); m.pop("ozet"); PAKET["maclar"] = [m]
    try:
        assert al().json()["gorus"] is None
    finally:
        PAKET["maclar"] = [MAC]


def test_olmayan_mac_ve_donem_404():
    assert al(mac_no=3).status_code == 404
    assert al(donem_no=1).status_code == 404


def test_yanitta_piyasa_yok():
    metin = al().text.lower()
    assert "iddaa" not in metin and "piyasa" not in metin and "kupon dolduran" not in metin

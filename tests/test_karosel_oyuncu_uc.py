"""Karosel oyuncu uçları: arama (§9) ve sezon istatistiği (§10); anahtar, hata gövdeleri, şema. DB katmanı sahte."""
from fastapi.testclient import TestClient

from app.main import app
from app.routers import karosel as r
from tests.test_karosel_oyuncu import ADAYLAR, KIMLIK, agg

client = TestClient(app)
GW = {"X-Sunucu-Anahtari": "gizli"}


def test_anahtar_gerekli(monkeypatch):
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")
    assert client.get("/api/karosel/oyuncu/ara?q=osimhen").status_code == 401
    assert client.get("/api/karosel/oyuncu/1/istatistik").status_code == 401


def test_arama_kisa_sorgu_400_bos_sonuc_200(monkeypatch):
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")
    monkeypatch.setattr(r, "oyuncu_adaylari", lambda lig: ADAYLAR)
    o = client.get("/api/karosel/oyuncu/ara?q=o", headers=GW)
    assert o.status_code == 400 and o.json()["error"] == "invalid_query"
    o = client.get("/api/karosel/oyuncu/ara?q=zzzzqq", headers=GW)
    assert o.status_code == 200 and o.json() == {"schemaVersion": "1.0", "query": "zzzzqq", "results": []}
    o = client.get("/api/karosel/oyuncu/ara?q=OSİMHEN", headers=GW)
    assert o.json()["results"][0]["id"] == 491340 and o.json()["query"] == "OSİMHEN"


def test_arama_lig_parametresi(monkeypatch):
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")
    gelen = []
    monkeypatch.setattr(r, "oyuncu_adaylari", lambda lig: gelen.append(lig) or ADAYLAR)
    client.get("/api/karosel/oyuncu/ara?q=osimhen", headers=GW)
    client.get("/api/karosel/oyuncu/ara?q=osimhen&lig=tum", headers=GW)
    client.get("/api/karosel/oyuncu/ara?q=osimhen&lig=54", headers=GW)
    assert gelen == [71, "tum", 54]


def test_istatistik_basarili_404_400_503(monkeypatch):
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")
    monkeypatch.setattr(r, "oyuncu_verisi", lambda i, s, l: (KIMLIK, agg(), "2026/2027", {"id": 71, "name": "Trendyol Süper Lig"}))
    o = client.get("/api/karosel/oyuncu/491340/istatistik?sezon=2026/2027&lig=71", headers=GW)
    assert o.status_code == 200 and o.json()["player"]["id"] == 491340 and o.json()["stats"]["goals"] == 11
    monkeypatch.setattr(r, "oyuncu_verisi", lambda i, s, l: None)
    assert client.get("/api/karosel/oyuncu/9/istatistik", headers=GW).json()["error"] == "player_not_found"
    def gecersiz(i, s, l):
        raise ValueError("invalid_season")
    monkeypatch.setattr(r, "oyuncu_verisi", gecersiz)
    assert client.get("/api/karosel/oyuncu/9/istatistik?sezon=2026", headers=GW).json()["error"] == "invalid_season"
    monkeypatch.setattr(r, "oyuncu_verisi", lambda i, s, l: (KIMLIK, agg(starts=99), "2026/2027", {"id": 71, "name": "X"}))
    o = client.get("/api/karosel/oyuncu/491340/istatistik", headers=GW)
    assert o.status_code == 503 and o.json()["error"] == "source_unavailable"

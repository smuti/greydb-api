"""GET /api/maclar/gun: günün maçları (web ve mobil ortak). Veri kaynakları (matchforge, veritabanı) taklit edilir; yanıt biçimi, sınırlar ve hata yolları sınanır."""
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.routers import maclar as mr

client = TestClient(app)


@pytest.fixture(autouse=True)
def onbellegi_temizle():
    mr._onbellek.clear()
    yield
    mr._onbellek.clear()
SIMDI = datetime(2026, 12, 7, 9, 0, tzinfo=timezone.utc)   # 12:00 Türkiye, 7 Aralık


def mac(id_, lig_id, lig, ulke, **o):
    d = {
        "id": id_, "league_id": lig_id, "league": lig, "country": ulke, "kickoff": "2026-12-07T17:00:00Z", "started": False, "finished": False, "cancelled": False,
        "home": {"id": 1, "name": "Kasimpasa", "score": 0}, "away": {"id": 2, "name": "Goztepe", "score": 0},
    }
    d.update(o)
    return d


def kur(monkeypatch, maclar=None, analiz=(), hata=False):
    cagrilar = {"mac": [], "analiz": []}

    def sahte_mac(tarih):
        cagrilar["mac"].append(tarih)
        if hata:
            raise RuntimeError("matchforge yok")
        return maclar if maclar is not None else [mac(10, 71, "Super Lig", "TUR"), mac(11, 999, "Liga X", "XXX")]

    monkeypatch.setattr(mr, "mac_listesi", sahte_mac)
    monkeypatch.setattr(mr, "kurallar_oku", lambda: [])        # boş: varsayılan kurallar
    monkeypatch.setattr(mr, "analizli_idler", lambda tarih: (cagrilar["analiz"].append(tarih), set(analiz))[1])
    monkeypatch.setattr(mr, "simdi", lambda: SIMDI)
    return cagrilar


def test_gunun_maclari_hazir_yanitla_doner(monkeypatch):
    c = kur(monkeypatch, analiz={10})
    r = client.get("/api/maclar/gun?tarih=2026-12-07")
    assert r.status_code == 200
    j = r.json()
    assert j["tarih"] == "2026-12-07" and j["bugun"] == "2026-12-07"
    assert j["sayilar"] == {"tumu": 2, "canli": 0, "biten": 0, "yaklasan": 2}
    assert j["takip"][0]["ad"] == "Süper Lig" and j["takip"][0]["maclar"][0]["skorjin"] is True and j["takip"][0]["maclar"][0]["analiz"] is True and j["takip"][0]["maclar"][0]["etiket"] == "20:00"
    assert j["diger"][0]["ad"] == "Liga X" and j["diger_mac_sayisi"] == 1
    assert c["mac"] == ["20261207"], "matchforge'a YYYYMMDD ile sorulur"
    assert c["analiz"] == ["2026-12-07"]


def test_tarih_verilmezse_bugun_turkiye_gunu(monkeypatch):
    kur(monkeypatch)
    assert client.get("/api/maclar/gun").json()["tarih"] == "2026-12-07"


def test_gun_seridi_varsayilan_dun_dahil_6_gun_ileri_ve_parametrelenir(monkeypatch):
    kur(monkeypatch)
    assert [g["tarih"] for g in client.get("/api/maclar/gun").json()["gunler"]] == [f"2026-12-{d:02d}" for d in range(6, 14)]
    j = client.get("/api/maclar/gun?gecmis=0&ileri=4").json()
    assert [g["ust"] for g in j["gunler"]][:2] == ["Bugün", "Yarın"] and len(j["gunler"]) == 5


def test_en_ileri_gunden_sonrasi_en_ileri_gune_cekilir(monkeypatch):
    c = kur(monkeypatch)
    j = client.get("/api/maclar/gun?tarih=2026-12-30&ileri=4").json()
    assert j["tarih"] == "2026-12-11" and c["mac"] == ["20261211"]


def test_durum_filtresi_yalnizca_listeyi_daraltir_sayilar_ayni_kalir(monkeypatch):
    kur(monkeypatch, maclar=[mac(1, 71, "Super Lig", "TUR", started=True, kickoff=(datetime.now(timezone.utc) - timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M:%SZ")), mac(2, 71, "Super Lig", "TUR")])
    j = client.get("/api/maclar/gun?durum=canli").json()
    assert [m["id"] for g in j["takip"] for m in g["maclar"]] == [1]
    assert j["sayilar"] == {"tumu": 2, "canli": 1, "biten": 0, "yaklasan": 1}


def test_sadece_skorjin_parametresi_takip_ligi_maclarini_verir_analiz_listesinden_bagimsiz(monkeypatch):
    kur(monkeypatch, analiz=())        # analiz listesi boş olsa da takip ligi maçlarında Skorjin düğmesi vardır
    j = client.get("/api/maclar/gun?sadece_skorjin=true").json()
    assert j["sayilar"]["tumu"] == 1 and [m["id"] for g in j["takip"] for m in g["maclar"]] == [10]
    assert j["takip"][0]["maclar"][0]["skorjin"] is True and j["diger"] == []


def test_gecersiz_parametreler_422(monkeypatch):
    kur(monkeypatch)
    assert client.get("/api/maclar/gun?tarih=07-12-2026").status_code == 422
    assert client.get("/api/maclar/gun?tarih=2026-02-30").status_code == 422
    assert client.get("/api/maclar/gun?durum=baska").status_code == 422
    assert client.get("/api/maclar/gun?ileri=99").status_code == 422
    assert client.get("/api/maclar/gun?gecmis=-1").status_code == 422


def test_matchforge_yoksa_502_hata_metniyle(monkeypatch):
    kur(monkeypatch, hata=True)
    r = client.get("/api/maclar/gun")
    assert r.status_code == 502 and r.json()["detail"] == "Maç listesi alınamadı"


def test_analiz_okunamazsa_liste_yine_gelir_rozetsiz(monkeypatch):
    kur(monkeypatch)

    def patlar(tarih):
        raise RuntimeError("db yok")

    monkeypatch.setattr(mr, "analizli_idler", patlar)
    j = client.get("/api/maclar/gun").json()
    assert j["sayilar"]["tumu"] == 2 and not any(m["analiz"] for g in j["takip"] + j["diger"] for m in g["maclar"])


def test_ayni_gun_ikinci_istekte_matchforge_yeniden_sorulmaz_onbellek(monkeypatch):
    c = kur(monkeypatch)
    client.get("/api/maclar/gun?tarih=2026-12-07")
    client.get("/api/maclar/gun?tarih=2026-12-07")
    assert c["mac"] == ["20261207"]

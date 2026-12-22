"""/api/spor-toto/skorjin-paketi: hafta paketi yükleme (admin) ve herkese açık okuma. Veritabanı sahte."""
import copy
from app.services import dis_kimlik as dk
import json
from datetime import datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.routers import spor_toto_skorjin as r

client = TestClient(app)
ADMIN = {"X-Sunucu-Anahtari": "gizli", "X-Yetki": "admin", "X-Kullanici-Email": "fuat@greysports.tv"}
KAPANIS = (datetime.utcnow() + timedelta(days=2)).replace(microsecond=0)


def paket(no=367):
    return {"hafta": {"no": no, "kapanis": KAPANIS.isoformat()}, "dagilim": {"banko": 9, "cift": 2, "uclu": 4},
            "maclar": [{"no": i, "ad": f"A{i}-B{i}", "tip": "banko", "secim": ["1"], "model": {"1": 0.7, "0": 0.2, "2": 0.1}} for i in range(1, 16)],
            "sistemler": [{"hedef": 15, "kolon": 324, "olasilik": 0.036}], "toto_genel": {"uyari": "kesin değildir"}}


DEPO = {}


@pytest.fixture(autouse=True)
def sahte(monkeypatch):
    DEPO.clear()
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")

    def yaz(donem_no, kapanis, p):
        DEPO[donem_no] = {"donem_no": donem_no, "kapanis": kapanis, "paket": p, "guncellendi": datetime(2026, 11, 12, 10, 0)}

    def oku(donem_no=None):
        if donem_no is not None:
            return DEPO.get(donem_no)
        return DEPO[max(DEPO)] if DEPO else None

    monkeypatch.setattr(r, "paket_yaz", yaz)
    monkeypatch.setattr(r, "paket_oku", oku)


def test_yazma_admin_ister():
    assert client.put("/api/spor-toto/skorjin-paketi", json=paket()).status_code == 401
    uye = {"X-Sunucu-Anahtari": "gizli", "X-Yetki": "uye"}
    assert client.put("/api/spor-toto/skorjin-paketi", json=paket(), headers=uye).status_code == 403


def test_yukle_ve_herkese_acik_oku():
    j = client.put("/api/spor-toto/skorjin-paketi", json=paket(), headers=ADMIN).json()
    assert j == {"donem_no": 367, "maclar": 15}
    g = client.get("/api/spor-toto/skorjin-paketi").json()
    assert g["donem_no"] == 367 and g["aktif"] is True and len(g["paket"]["maclar"]) == 15
    assert g["paket"]["sistemler"][0]["kolon"] == 324


def test_aktif_degil_kapanis_gectiyse_ve_donem_secimi():
    eski = paket(366)
    eski["hafta"]["kapanis"] = "2026-11-06T22:40:00"
    client.put("/api/spor-toto/skorjin-paketi", json=eski, headers=ADMIN)
    assert client.get("/api/spor-toto/skorjin-paketi").json()["aktif"] is False
    client.put("/api/spor-toto/skorjin-paketi", json=paket(367), headers=ADMIN)
    assert client.get("/api/spor-toto/skorjin-paketi").json()["donem_no"] == 367          # en yeni dönem
    assert client.get("/api/spor-toto/skorjin-paketi", params={"donem_no": 366}).json()["donem_no"] == 366


def test_paket_yoksa_404():
    assert client.get("/api/spor-toto/skorjin-paketi").status_code == 404
    assert client.get("/api/spor-toto/skorjin-paketi", params={"donem_no": 1}).status_code == 404


@pytest.mark.parametrize("yasak", ["tercih", "yorum", "fuat_tercihi", "kullanici_secimi"])
def test_tercih_ve_yorum_alanlari_reddedilir_icte_bile(yasak):
    p = paket()
    p["maclar"][3][yasak] = "1"
    assert client.put("/api/spor-toto/skorjin-paketi", json=p, headers=ADMIN).status_code == 422
    assert DEPO == {}
    p2 = paket()
    p2["toto_genel"] = {"ic": [{yasak: "x"}]}
    assert client.put("/api/spor-toto/skorjin-paketi", json=p2, headers=ADMIN).status_code == 422


def test_gecersiz_paketler():
    for bozuk in ({k: v for k, v in paket().items() if k != "maclar"},
                  {**paket(), "maclar": paket()["maclar"][:14]},
                  {**paket(), "hafta": {"kapanis": KAPANIS.isoformat()}},
                  {**paket(), "hafta": {"no": 367, "kapanis": "yarın"}}):
        assert client.put("/api/spor-toto/skorjin-paketi", json=bozuk, headers=ADMIN).status_code == 422
    dev = copy.deepcopy(paket())
    dev["toto_genel"] = {"x": "a" * 2_100_000}
    assert client.put("/api/spor-toto/skorjin-paketi", json=dev, headers=ADMIN).status_code == 413


def test_ayni_donem_tekrar_yuklenince_gunceller():
    client.put("/api/spor-toto/skorjin-paketi", json=paket(), headers=ADMIN)
    p = paket()
    p["dagilim"] = {"banko": 8, "cift": 3, "uclu": 4}
    client.put("/api/spor-toto/skorjin-paketi", json=p, headers=ADMIN)
    assert len(DEPO) == 1 and client.get("/api/spor-toto/skorjin-paketi").json()["paket"]["dagilim"]["banko"] == 8


def test_hafta_eslemesi_herkese_acik_yalniz_sira_takim_ve_fotmob_kimligi(monkeypatch):
    satirlar = [{"mac_no": i, "ev_takim": f"A{i}", "deplasman_takim": f"B{i}", "fotmob_match_id": 5000 + i if i != 3 else None, "ev_fotmob_id": 100 + i, "dep_fotmob_id": 200 + i if i != 5 else None,
                 "final_metin": "gizli yorum", "model_p1": 0.7, "secilen_senaryo": "x",
                 "mac_tarihi": datetime(2026, 12, 26, 15, 30) if i == 1 else None} for i in range(1, 16)]
    monkeypatch.setattr(r, "mac_kimlikleri", lambda hafta_no: satirlar if hafta_no == 1542 else [])
    j = client.get("/api/spor-toto/hafta-eslemesi", params={"hafta_no": 1542}).json()
    assert j["hafta_no"] == 1542 and len(j["maclar"]) == 15
    assert j["maclar"][0] == dk.yanit_icin({"sira": 1, "ev": "A1", "dep": "B1", "fotmob_id": 5001, "ev_id": 101, "dep_id": 201, "tarih": "2026-12-26T15:30:00", "oynanma": None})
    assert j["maclar"][1]["tarih"] is None
    assert j["maclar"][4]["dep_id"] is None and j["maclar"][4]["ev_id"] == 105
    assert j["maclar"][2]["fotmob_id"] is None
    assert j["eslesen"] == 14
    ham = str(j).lower()
    assert "gizli" not in ham and "model" not in ham and "senaryo" not in ham
    assert client.get("/api/spor-toto/hafta-eslemesi", params={"hafta_no": 1}).status_code == 404
    assert client.get("/api/spor-toto/hafta-eslemesi").status_code == 422


def test_zengin_paket_dayanaklarla_yuklenir_ve_okunur():
    zengin = copy.deepcopy(paket())
    for m in zengin["maclar"]:
        m["dayanaklar"] = [{"id": f"d{i}", "baslik": "b", "ozet": "o" * 200, "yon": "destek", "guc": 0.5, "notlar": ["n" * 100],
                            "kartlar": [{"type": "table", "alt": "t", "columns": ["a", "b"], "rows": [["x" * 40, "y" * 40]] * 12}]} for i in range(24)]
    assert 450_000 < len(json.dumps(zengin, ensure_ascii=False)) < 1_500_000
    assert client.put("/api/spor-toto/skorjin-paketi", json=zengin, headers=ADMIN).status_code in (200, 201)
    assert len(client.get("/api/spor-toto/skorjin-paketi").json()["paket"]["maclar"][0]["dayanaklar"]) == 24


def test_hafta_eslemesi_oynanma_kapanis_saatiyle_eslesir_numarayla_degil(monkeypatch):
    # iddaa'nın dönem sayacı bizimkinden bağımsızdır (bu hafta 376 / 377): eşleşme yalnız kapanış saatiyle yapılır.
    satirlar = [{"mac_no": i, "ev_takim": f"A{i}", "deplasman_takim": f"B{i}", "fotmob_match_id": 5000 + i, "ev_fotmob_id": 100 + i, "dep_fotmob_id": 200 + i, "mac_tarihi": None} for i in range(1, 16)]
    cagri = []
    monkeypatch.setattr(r, "mac_kimlikleri", lambda hafta_no: satirlar)
    monkeypatch.setattr(r, "paket_oku", lambda donem_no=None: {"donem_no": donem_no, "kapanis": datetime(2026, 12, 26, 15, 25), "paket": {}, "guncellendi": datetime(2026, 12, 20)})
    def oku(kapanis):
        cagri.append(kapanis)
        return {1: (80, 9, 11), 2: (33, 30, 37)}
    monkeypatch.setattr(r, "oynanma_oku", oku)
    j = client.get("/api/spor-toto/hafta-eslemesi", params={"hafta_no": 1552}).json()
    assert cagri == [datetime(2026, 12, 26, 15, 25)]                        # dönem numarası değil, paketin kapanışı
    assert j["maclar"][0]["oynanma"] == {"1": 80, "0": 9, "2": 11} and j["maclar"][1]["oynanma"] == {"1": 33, "0": 30, "2": 37}
    assert j["maclar"][2]["oynanma"] is None


def test_hafta_eslemesi_paket_ya_da_oynanma_okunamazsa_bos_gelir_ve_uc_calisir(monkeypatch):
    satirlar = [{"mac_no": i, "ev_takim": f"A{i}", "deplasman_takim": f"B{i}", "fotmob_match_id": None, "ev_fotmob_id": None, "dep_fotmob_id": None, "mac_tarihi": None} for i in range(1, 16)]
    monkeypatch.setattr(r, "mac_kimlikleri", lambda hafta_no: satirlar)
    monkeypatch.setattr(r, "paket_oku", lambda donem_no=None: None)           # paket yok: kapanış bilinmiyor -> yüzde yok
    j = client.get("/api/spor-toto/hafta-eslemesi", params={"hafta_no": 1552}).json()
    assert len(j["maclar"]) == 15 and all(m["oynanma"] is None for m in j["maclar"])
    monkeypatch.setattr(r, "paket_oku", lambda donem_no=None: {"kapanis": datetime(2026, 12, 26, 15, 25)})
    def patla(kapanis):
        raise RuntimeError("veritabanı yok")
    monkeypatch.setattr(r, "oynanma_oku", patla)
    j = client.get("/api/spor-toto/hafta-eslemesi", params={"hafta_no": 1552}).json()
    assert len(j["maclar"]) == 15 and all(m["oynanma"] is None for m in j["maclar"])

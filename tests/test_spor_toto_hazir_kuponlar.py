"""/api/spor-toto/hazir-kuponlar: haftalık hazır kupon listesi yükleme (admin) ve herkese açık okuma. Veritabanı sahte."""
from datetime import datetime

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.routers import spor_toto_hazir_kuponlar as r

client = TestClient(app)
ADMIN = {"X-Sunucu-Anahtari": "gizli", "X-Yetki": "admin", "X-Kullanici-Email": "fuat@greysports.tv"}


def kupon(ad="Dar Paça", mod="oto", isaret=None, kolon=252, kolonlar=None):
    isaret = isaret or (["1"] * 7 + ["10", "12"] + ["102"] * 6)
    k = {"ad": ad, "mod": mod, "isaret": isaret, "kolon": kolon}
    if kolonlar is not None:
        k["kolonlar"] = kolonlar
    return k


def govde(no=378, kuponlar=None):
    return {"donem_no": no, "kuponlar": kuponlar or [kupon(), kupon("Fuat 14G", "elle", kolon=852)]}


DEPO = {}


@pytest.fixture(autouse=True)
def sahte(monkeypatch):
    DEPO.clear()
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")

    def yaz(donem_no, kuponlar):
        DEPO[donem_no] = {"donem_no": donem_no, "kuponlar": kuponlar, "guncellendi": datetime(2026, 12, 30, 10, 0)}

    def oku(donem_no=None):
        if donem_no is not None:
            return DEPO.get(donem_no)
        return DEPO[max(DEPO)] if DEPO else None

    monkeypatch.setattr(r, "kuponlar_yaz", yaz)
    monkeypatch.setattr(r, "kuponlar_oku", oku)


def test_yazma_admin_ister():
    assert client.put("/api/spor-toto/hazir-kuponlar", json=govde()).status_code == 401
    uye = {"X-Sunucu-Anahtari": "gizli", "X-Yetki": "uye"}
    assert client.put("/api/spor-toto/hazir-kuponlar", json=govde(), headers=uye).status_code == 403


def test_yukle_ve_herkese_acik_oku():
    j = client.put("/api/spor-toto/hazir-kuponlar", json=govde(), headers=ADMIN).json()
    assert j == {"donem_no": 378, "kupon_sayisi": 2}
    g = client.get("/api/spor-toto/hazir-kuponlar").json()
    assert g["donem_no"] == 378 and len(g["kuponlar"]) == 2
    assert g["kuponlar"][0]["ad"] == "Dar Paça" and g["kuponlar"][0]["kolon"] == 252
    assert g["kuponlar"][1]["mod"] == "elle"


def test_donem_secimi_ve_en_yeni():
    client.put("/api/spor-toto/hazir-kuponlar", json=govde(377), headers=ADMIN)
    client.put("/api/spor-toto/hazir-kuponlar", json=govde(378), headers=ADMIN)
    assert client.get("/api/spor-toto/hazir-kuponlar").json()["donem_no"] == 378            # en yeni
    assert client.get("/api/spor-toto/hazir-kuponlar", params={"donem_no": 377}).json()["donem_no"] == 377


def test_yoksa_404():
    assert client.get("/api/spor-toto/hazir-kuponlar").status_code == 404
    assert client.get("/api/spor-toto/hazir-kuponlar", params={"donem_no": 1}).status_code == 404


def test_kolonlar_saklanir():
    k = kupon(kolonlar=["1" * 15, "1" * 14 + "0"])
    client.put("/api/spor-toto/hazir-kuponlar", json=govde(kuponlar=[k]), headers=ADMIN)
    g = client.get("/api/spor-toto/hazir-kuponlar").json()
    assert g["kuponlar"][0]["kolonlar"] == ["1" * 15, "1" * 14 + "0"]


def test_gecersiz_govde():
    bozuklar = [
        {"kuponlar": [kupon()]},                                       # donem_no yok
        {"donem_no": 378, "kuponlar": []},                            # boş liste
        govde(kuponlar=[{**kupon(), "isaret": ["1"] * 14}]),          # 14 maç
        govde(kuponlar=[{**kupon(), "isaret": ["1"] * 15, "ad": ""}]),  # boş ad
        govde(kuponlar=[{**kupon(), "mod": "başka"}]),                # geçersiz mod
        govde(kuponlar=[{**kupon(), "kolon": 0}]),                    # kolon 0
        govde(kuponlar=[{**kupon(), "isaret": ["102"] * 14 + ["3"]}]),  # geçersiz hane
        govde(kuponlar=[{**kupon(), "isaret": ["11"] + ["1"] * 14}]),  # tekrar hane
        govde(kuponlar=[kupon(), kupon()]),                           # ad tekrarı
        govde(kuponlar=[{**kupon(), "kolonlar": ["1" * 14]}]),        # kolon 14 haneli
    ]
    for b in bozuklar:
        assert client.put("/api/spor-toto/hazir-kuponlar", json=b, headers=ADMIN).status_code in (413, 422), b
    assert DEPO == {}


def test_cok_buyuk_413():
    dev = govde(kuponlar=[kupon(kolonlar=["1" * 15] * 300000)])
    assert client.put("/api/spor-toto/hazir-kuponlar", json=dev, headers=ADMIN).status_code == 413

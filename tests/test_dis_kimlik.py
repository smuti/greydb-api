"""Dış kimlik alanları: yanıtta `fotmob_*` anahtarlarının yanına `external_*` kopyası eklenir, istekte `external_*` adları `fotmob_*`a çevrilir.
Geçiş süresince eski ve yeni ad birlikte çalışır (ön yüzler yeni ada geçer, sonra eski ad kaldırılır); veritabanı sütunları değişmez."""
import json
import logging
from typing import List, Optional

import pytest
from fastapi import Body, FastAPI, Query
from fastapi.testclient import TestClient
from pydantic import BaseModel

from app.services import dis_kimlik as dk

ESKI, YENI = "fot" + "mob", "external"


def anahtar(eski: str) -> str:
    return eski.replace("fotmob", ESKI)


def test_yeni_ad_ve_eski_ad_birbirinin_tersi():
    assert dk.yeni_ad("fotmob_id") == "external_id"
    assert dk.yeni_ad("home_team_fotmob_id") == "home_team_external_id"
    assert dk.yeni_ad("match_fotmob_id") == "match_external_id"
    assert dk.yeni_ad("fotmob_match_ids") == "external_match_ids"
    assert dk.eski_ad("external_match_ids") == "fotmob_match_ids"
    assert dk.eski_ad("ev_external_id") == "ev_fotmob_id"
    assert dk.yeni_ad("takim") == "takim" and dk.eski_ad("takim") == "takim"


def test_yanit_ikisi_birlikte_ic_ice_listelerde_de_ve_degerler_ayni():
    girdi = {"fotmob_id": 7, "takim": {"fotmob_team_id": 9, "ad": "A"}, "maclar": [{"home_team_fotmob_id": 1, "away_team_fotmob_id": None}, {"x": 2}], "fotmob_url": "https://x/y"}
    cikti = dk.yanit_icin(girdi)
    assert cikti["fotmob_id"] == 7 and cikti["external_id"] == 7
    assert cikti["takim"] == {"fotmob_team_id": 9, "external_team_id": 9, "ad": "A"}
    assert cikti["maclar"][0] == {"home_team_fotmob_id": 1, "home_team_external_id": 1, "away_team_fotmob_id": None, "away_team_external_id": None}
    assert cikti["maclar"][1] == {"x": 2}
    assert cikti["fotmob_url"] == cikti["external_url"] == "https://x/y"


def test_yanit_girdiyi_degistirmez_ve_olmayan_alanlara_dokunmaz():
    girdi = {"a": [1, 2, {"b": 3}], "fotmob_id": 1}
    kopya = json.loads(json.dumps(girdi))
    dk.yanit_icin(girdi)
    assert girdi == kopya
    assert dk.yanit_icin({"a": [1, {"b": None}], "s": "fotmob_id"}) == {"a": [1, {"b": None}], "s": "fotmob_id"}     # değerler değil yalnız anahtarlar


def test_yeni_ad_zaten_varsa_ustune_yazilmaz():
    assert dk.yanit_icin({"fotmob_id": 1, "external_id": 2}) == {"fotmob_id": 1, "external_id": 2}


# ---- uygulama düzeyi ----
class Govde(BaseModel):
    fotmob_match_ids: List[int]
    iddaa: bool = False


class Takim(BaseModel):
    fotmob_id: int
    ad: str


def kur() -> FastAPI:
    app = FastAPI(default_response_class=dk.DisKimlikYaniti)
    app.add_middleware(dk.DisKimlikIstegi)

    @app.get("/liste")
    def liste():
        return {"takimlar": [{"fotmob_id": 5, "ad": "A"}], "sayi": 1}

    @app.get("/duz")
    def duz():
        return {"sayi": 2}

    @app.get("/sorgu")
    def sorgu(fotmob_ids: Optional[str] = Query(None), x: int = 0):
        return {"alinan": fotmob_ids, "x": x}

    @app.post("/govde")
    def govde(g: Govde):
        return {"ids": g.fotmob_match_ids, "iddaa": g.iddaa}

    @app.get("/model", response_model=Takim)
    def model():
        return {"fotmob_id": 11, "ad": "B"}

    @app.get("/tipli")
    def tipli() -> Takim:
        return Takim(fotmob_id=12, ad="C")

    @app.post("/liste-govde")
    def liste_govde(g: List[dict] = Body(...)):
        return {"g": g}

    return app


c = TestClient(kur())


def test_uygulama_yanitinda_iki_ad_birlikte():
    j = c.get("/liste").json()
    assert j["takimlar"] == [{"fotmob_id": 5, "external_id": 5, "ad": "A"}]


def test_alan_yoksa_yanit_degismez_bayt_bayt():
    assert c.get("/duz").content == json.dumps({"sayi": 2}, ensure_ascii=False, separators=(",", ":")).encode()


def test_sorgu_parametresi_yeni_ve_eski_adla_calisir():
    assert c.get("/sorgu", params={"external_ids": "1,2", "x": 3}).json() == {"alinan": "1,2", "x": 3}
    assert c.get("/sorgu", params={"fotmob_ids": "1,2"}).json() == {"alinan": "1,2", "x": 0}


def test_json_govde_yeni_ve_eski_adla_calisir():
    assert c.post("/govde", json={"external_match_ids": [1, 2], "iddaa": True}).json() == {"ids": [1, 2], "iddaa": True}
    assert c.post("/govde", json={"fotmob_match_ids": [3]}).json() == {"ids": [3], "iddaa": False}


def test_ic_ice_govdede_de_anahtarlar_cevrilir_degerler_degismez():
    j = c.post("/liste-govde", json=[{"home_team_external_id": 1, "ad": "external_id"}]).json()
    assert j["g"][0]["home_team_fotmob_id"] == 1 and j["g"][0]["ad"] == "external_id"                  # anahtar çevrildi, değer aynı
    assert "home_team_external_id" in j["g"][0]                                                           # yanıtta yeni ad de gelir (yanıt katmanı)


def test_json_olmayan_ve_bozuk_govde_dokunulmaz():
    r = c.post("/govde", content=b"{bozuk", headers={"content-type": "application/json"})
    assert r.status_code == 422
    r2 = c.post("/govde", content=b"external_match_ids=1", headers={"content-type": "text/plain"})
    assert r2.status_code == 422


def test_eski_ad_kullanimi_kaydedilir(caplog):
    with caplog.at_level(logging.INFO, logger="dis_kimlik"):
        c.get("/sorgu", params={"fotmob_ids": "1"})
        c.post("/govde", json={"fotmob_match_ids": [1]})
        c.get("/sorgu", params={"external_ids": "1"})
    kayit = [r.getMessage() for r in caplog.records if "eski ad" in r.getMessage()]
    assert len(kayit) == 2 and any("/sorgu" in k for k in kayit) and any("/govde" in k for k in kayit)


def test_response_model_ve_tur_bildirimli_uclarda_da_iki_ad_birlikte():
    assert c.get("/model").json() == {"fotmob_id": 11, "external_id": 11, "ad": "B"}
    assert c.get("/tipli").json() == {"fotmob_id": 12, "external_id": 12, "ad": "C"}


def test_gercek_uygulamaya_bagli():
    from app.main import app
    assert app.router.default_response_class is dk.DisKimlikYaniti
    assert any(m.cls is dk.DisKimlikIstegi for m in app.user_middleware)

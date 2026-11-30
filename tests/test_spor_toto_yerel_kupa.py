"""Yerel kupa maçı (ör. Bayern–Hertha, Almanya Kupası): form takımın kendi güncel liginden gelir, maç "Avrupa Kupası" ya da ev sahibinin ligi diye etiketlenmez.
Spor Toto 1546'da fikstür yalnız upcoming_matches'teydi; turnuva bulunamadı ve kartlara geçen sezonların üst lig maçları girdi."""
import contextlib

import pandas as pd
import pytest

from app.routers import spor_toto as router
from app.services import spor_toto_fetch as stf
from app.services import spor_toto_piyasa as pz

EV, DEP = {"team_id": 1, "name": "Bayern Münih"}, {"team_id": 2, "name": "Hertha BSC Berlin"}
TARIH = "2026-12-01T22:45:00"


def olay():
    return {"hn": "Bayern Münih", "an": "Hertha BSC Berlin", "m": [{"t": 1, "st": 1, "o": [{"n": "1", "odd": 1.1}, {"n": "0", "odd": 7.0}, {"n": "2", "odd": 12.0}]}]}


@pytest.mark.parametrize("turnuva,ev,dep,beklenen", [
    (42, 7, 41, "Almanya Kupası"), (42, 7, 7, "Almanya Kupası"), (43, 8, 44, "İtalya Kupası"),
    (None, 7, 41, "Almanya Kupası"), (None, 8, 44, "İtalya Kupası"), (None, 4, 28, "Türkiye Kupası"), (None, 36, 5, "İngiltere Kupası"),
    (None, 7, 42, "Almanya Kupası"),                       # yalnız kupada görülmüş alt küme takımı (public.teams.league_id = kupa)
    (None, 7, 7, None),                                    # aynı küme, fikstür yok: lig maçı sayılır
    (None, 4, 5, None), (None, 7, 10, None), (None, None, None, None), (None, 7, None, None),
    (7, 7, 41, None),                                      # fikstür lig maçı diyorsa kupa uydurulmaz
    (10, 7, 41, None),
])
def test_yerel_kupa_adi(turnuva, ev, dep, beklenen):
    assert pz.yerel_kupa_adi(turnuva, ev, dep) == beklenen


def test_fikstur_matches_tablosunda_yoksa_yerel_kupa_yaklasan_maclardan_bulunur(monkeypatch):
    sorgular = []

    def sahte(sql, params=None):
        sorgular.append(sql)
        return pd.DataFrame([{"league_id": 42}]) if "upcoming_matches" in sql else pd.DataFrame()

    monkeypatch.setattr(stf, "query_to_df", sahte)
    assert stf.mac_turnuvasi(1, 2, TARIH) == 42
    assert "public.matches" in sorgular[0] and "league_id IN (42, 43)" in sorgular[1]          # yaklaşan maçlardan yalnız yerel kupa kabul edilir


def test_fikstur_matches_tablosundaysa_yaklasan_maclara_bakilmaz(monkeypatch):
    sorgular = []
    monkeypatch.setattr(stf, "query_to_df", lambda sql, params=None: sorgular.append(sql) or pd.DataFrame([{"league_id": 4}]))
    assert stf.mac_turnuvasi(1, 2, TARIH) == 4 and len(sorgular) == 1


def test_hicbir_tabloda_yoksa_none(monkeypatch):
    monkeypatch.setattr(stf, "query_to_df", lambda sql, params=None: pd.DataFrame())
    assert stf.mac_turnuvasi(1, 2, TARIH) is None


@pytest.mark.parametrize("lig", [28, 36, 41, 42, 43, 44])
def test_alt_kume_ve_kupa_ligleri_mac_listeli_veri_yolunu_kullanir(monkeypatch, lig):
    """Yedek yolda maç listesi yok; takımın ligi düzeltilince alt küme maçları kartsız kalırdı."""
    cagri = []
    monkeypatch.setattr(stf, "get_team_league", lambda tid: {"league_id": lig, "league_name": "X"})
    monkeypatch.setattr(stf, "_takim_db_adi", lambda tid: "X")
    monkeypatch.setattr(stf, "_fetch_rich_team_data", lambda tid, ad, comp_id=None: cagri.append((tid, comp_id)) or {"takim_tipi": {}})
    monkeypatch.setattr(stf, "_fetch_fallback_team_data", lambda tid: pytest.fail("yedek yola düşmemeli"))
    stf.build_match_data(EV, DEP, "1. Tur")
    assert cagri == [(1, None), (2, None)]


@pytest.fixture
def akis(monkeypatch):
    log = {"sql": [], "md": None, "model_cagri": 0, "comp_id": "yok", "turnuva": 42, "ligler": {1: 7, 2: 41}}
    adlar = {4: "Super Lig", 7: "Bundesliga", 28: "Turkish 1. Lig", 41: "2. Bundesliga"}
    monkeypatch.setattr(router.stf, "mac_turnuvasi", lambda *a, **k: log["turnuva"])
    monkeypatch.setattr(router.stf, "get_team_league", lambda t: {"league_id": log["ligler"][t], "league_name": adlar[log["ligler"][t]]})
    monkeypatch.setattr(router.stf, "build_match_data", lambda h, a, l, comp_id=None: log.__setitem__("comp_id", comp_id) or {"lig": adlar[log["ligler"][1]]})
    monkeypatch.setattr(router.stf, "fetch_model_prediction", lambda *a, **k: log.__setitem__("model_cagri", log["model_cagri"] + 1))
    monkeypatch.setattr(router.stf, "fetch_piyasa_tahmini", lambda h, a, yerel_kupa=False: pz.piyasa_tahmini([olay()], EV["name"], DEP["name"], yerel_kupa=yerel_kupa))

    def gen(md):
        log["md"] = md
        return [{"senaryo": c, "metin": "m", "onerilen": c == "1"} for c in ["1", "0", "2", "1-0", "0-2", "1-0-2"]]

    monkeypatch.setattr(router.stf, "generate_scenarios", gen)
    monkeypatch.setattr(router, "_paket_dayanaklari", lambda match_id: None)
    monkeypatch.setattr(router, "execute_insert", lambda sql, p=None: log["sql"].append((" ".join(sql.split()), p)))
    monkeypatch.setattr(router, "transaction", contextlib.nullcontext)
    return log


def uret():
    router._generate_for_match(5, EV, DEP, "1. Tur", TARIH)


def lig_yazilari(log):
    return [(s, p) for s, p in log["sql"] if "SET lig" in s]


def test_farkli_kume_kupa_maci_kendi_ligi_verisi_kupa_adi_ve_piyasa(akis):
    uret()
    assert akis["comp_id"] is None                                        # form kupadan değil, takımın kendi liginden
    assert akis["md"]["lig"] == "Almanya Kupası" and akis["model_cagri"] == 0
    uyari = akis["md"]["model_tahmini"]
    assert uyari["kaynak"] == "piyasa"
    assert "farklı kümelerden" in uyari["uyarilar"][0] and "ülke" not in uyari["uyarilar"][0]
    (sql, p), = lig_yazilari(akis)
    assert "lig IS NULL OR lig IN" in sql and p["lig"] == "Almanya Kupası"          # elle yazılmış ad ezilmez


def test_ayni_kume_kupa_maci_modeli_kullanir_ama_lig_adiyla_ezilmez(akis):
    akis["ligler"] = {1: 7, 2: 7}
    uret()
    assert akis["comp_id"] is None and akis["model_cagri"] == 1 and akis["md"]["lig"] == "Almanya Kupası"
    (sql, p), = lig_yazilari(akis)
    assert "lig IS NULL OR lig IN" in sql and p["lig"] == "Almanya Kupası"


def test_fiksturu_bulunamayan_ayni_ulke_farkli_kume_avrupa_kupasi_sayilmaz(akis):
    akis["turnuva"], akis["ligler"] = None, {1: 4, 2: 28}
    uret()
    assert akis["md"]["lig"] == "Türkiye Kupası" and lig_yazilari(akis)[0][1]["lig"] == "Türkiye Kupası"


def test_lig_maci_degismez(akis):
    akis["turnuva"], akis["ligler"] = 7, {1: 7, 2: 7}
    uret()
    assert akis["comp_id"] == 7 and akis["model_cagri"] == 1 and akis["md"]["lig"] == "Bundesliga"
    (sql, p), = lig_yazilari(akis)
    assert "lig IS NULL" not in sql and p["lig"] == "Bundesliga"


def test_avrupa_kupasi_maci_degismez(akis):
    akis["turnuva"], akis["ligler"] = 10, {1: 7, 2: 4}
    uret()
    assert akis["comp_id"] == 10 and akis["md"]["lig"] == "Avrupa Kupası"
    assert "farklı ülke liglerinden" in akis["md"]["model_tahmini"]["uyarilar"][0]

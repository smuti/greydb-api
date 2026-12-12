"""Karosel kontratı §9-§10, §13: oyuncu arama (aksan/büyük-küçük harf duyarsız) ve sezon istatistiği."""
from datetime import datetime

import pytest

from app.services.karosel_ozet import TutarsizVeri, sema_dogrula
from app.services.karosel_oyuncu import ad_anahtari, ara, istatistik_olustur, oyuncu_dogrula

TAKIM = {"id": 8637, "name": "Galatasaray", "shortName": "Galatasaray", "logoUrl": None}
ADAYLAR = [
    {"id": 491340, "name": "Victor Osimhen", "position": "FW", "team": TAKIM, "shirtNumber": 45},
    {"id": 2, "name": "Kerem Aktürkoğlu", "position": "FW", "team": TAKIM, "shirtNumber": 7},
    {"id": 3, "name": "Yusuf En-Nesyri", "position": "FW", "team": TAKIM, "shirtNumber": 19},
    {"id": 4, "name": "İsmail Yüksek", "position": "MF", "team": TAKIM, "shirtNumber": None},
    {"id": 5, "name": "Victor Nelsson", "position": "DF", "team": TAKIM, "shirtNumber": 6},
]


def test_ad_anahtari_turkce_karakter_buyuk_kucuk_harf_tire():
    assert ad_anahtari("OSİMHEN") == ad_anahtari("osimhen") == "osimhen"
    assert ad_anahtari("Aktürkoğlu") == "akturkoglu" and ad_anahtari("ışık") == "isik"
    assert ad_anahtari("en-nesyri") == "en nesyri"


@pytest.mark.parametrize("q,beklenen", [("osimhen", 491340), ("OSİMHEN", 491340), ("kerem akturkoglu", 2), ("en nesyri", 3), ("en-nesyri", 3), ("ismail", 4)])
def test_arama_dogru_oyuncu_ilk_sirada(q, beklenen):
    assert ara(ADAYLAR, q)[0]["id"] == beklenen


def test_arama_bos_sonuc_ve_en_fazla_on_ve_alan_adlari():
    assert ara(ADAYLAR, "zzzzqq") == []
    cok = [{"id": i, "name": f"Ali Veli{i}", "position": "MF", "team": None, "shirtNumber": None} for i in range(25)]
    assert len(ara(cok, "ali")) == 10
    s = ara(ADAYLAR, "victor")                       # iki Victor: tam ad önde değil, ikisi de gelir
    assert {x["id"] for x in s} == {491340, 5}
    assert set(s[0]) == {"id", "name", "shortName", "position", "team", "shirtNumber"} and s[0]["shortName"] in ("V. Osimhen", "V. Nelsson")


def test_arama_yaniti_semaya_uyar():
    y = {"schemaVersion": "1.0", "query": "osimhen", "results": ara(ADAYLAR, "osimhen")}
    sema_dogrula(y, "oyuncu-ara-1.0.json")


def agg(**k):
    d = dict(appearances=13, starts=12, minutes=1064, goals=11, penalty_goals=2, assists=3, xg=9.84, xa=2.11, shots=48, shots_on_target=24,
             big_chances_created=4, key_passes=17, accurate_passes=241, total_passes=352, successful_dribbles=14, dribble_attempts=31,
             duels_won=98, duels_total=201, aerials_won=37, aerials_total=76, tackles=6, interceptions=3, recoveries=29, clearances=9,
             fouls_committed=18, fouls_won=22, yellow=2, red=0, rating=7.4849, saves=None, goals_conceded=None, clean_sheets=None, penalties_saved=None)
    d.update(k)
    return d


KIMLIK = {"id": 491340, "name": "Victor Osimhen", "position": "FW", "team": TAKIM, "shirtNumber": 45}


def test_istatistik_alan_eslemesi_yuvarlama_ve_sema():
    y = istatistik_olustur(KIMLIK, agg(), "2026/2027", {"id": 71, "name": "Trendyol Süper Lig"}, datetime(2026, 12, 11, 11, 5))
    sema_dogrula(y, "oyuncu-istatistik-1.0.json")
    oyuncu_dogrula(y)
    assert y["stats"]["averageRating"] == 7.48 and y["stats"]["expectedGoals"] == 9.84 and y["stats"]["goalkeeper"] is None
    assert y["player"]["shortName"] == "V. Osimhen" and y["player"]["photoUrl"].endswith("491340.png")
    assert y["player"]["birthDate"] is None and y["player"]["nationality"] is None and y["player"]["positionDetail"] is None
    assert y["generatedAt"] == "2026-12-11T14:05:00+03:00" and y["stats"]["shotsOnTarget"] == 24


def test_hic_oynamayan_oyuncu_sifir_ve_null():
    bos = {k: None for k in agg()} | dict(appearances=0, starts=0, minutes=0, goals=0, assists=0, yellow=0, red=0)
    y = istatistik_olustur(KIMLIK, bos, "2026/2027", {"id": 71, "name": "X"}, datetime(2026, 12, 11, 11, 5))
    sema_dogrula(y, "oyuncu-istatistik-1.0.json")
    assert y["stats"]["appearances"] == 0 and y["stats"]["expectedGoals"] is None and y["stats"]["averageRating"] is None and y["stats"]["shots"] is None


def test_kaleci_alani_yalniz_kalecide_ve_kurtaris_yuzdesi():
    kal = {**KIMLIK, "position": "GK"}
    y = istatistik_olustur(kal, agg(saves=40, goals_conceded=10, clean_sheets=4, penalties_saved=1), "2026/2027", {"id": 71, "name": "X"}, datetime(2026, 12, 11, 11, 5))
    assert y["stats"]["goalkeeper"] == {"saves": 40, "savePercentage": 80.0, "goalsConceded": 10, "cleanSheets": 4, "penaltiesSaved": 1}
    sema_dogrula(y, "oyuncu-istatistik-1.0.json")
    sahada = istatistik_olustur(KIMLIK, agg(saves=40), "2026/2027", {"id": 71, "name": "X"}, datetime(2026, 12, 11, 11, 5))
    assert sahada["stats"]["goalkeeper"] is None


@pytest.mark.parametrize("bozuk", [dict(starts=14), dict(penalty_goals=12), dict(shots_on_target=50), dict(accurate_passes=400), dict(successful_dribbles=40),
                                   dict(duels_won=250), dict(aerials_won=99), dict(aerials_total=250), dict(minutes=2000)])
def test_tutarlilik_kurallari_bozulursa_tutarsiz_veri(bozuk):
    y = istatistik_olustur(KIMLIK, agg(**bozuk), "2026/2027", {"id": 71, "name": "X"}, datetime(2026, 12, 11, 11, 5))
    with pytest.raises(TutarsizVeri):
        oyuncu_dogrula(y)

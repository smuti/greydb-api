"""Karosel kontratı: tüm haftalık yanıt, §5 JSON Schema'ya ve §6 kurallarına uyar."""
from datetime import datetime

import pytest

from app.services.karosel_ozet import (TutarsizVeri, durum_esle, ozet_dogrula, ozet_olustur, son_hafta, sema_dogrula)


def takim(i):
    return {"id": 1000 + i, "name": f"Takım {i}", "shortName": f"T{i}", "logoUrl": None}


def mac(i, rnd, ev, dep, gun, eg=None, dg=None, durum="finished", olaylar=None):
    return {"fotmob_match_id": 5000 + i, "round": rnd, "tarih": datetime(2026, 9, gun, 16, 0), "durum": durum,
            "ev": takim(ev), "dep": takim(dep), "ev_ic_id": ev, "dep_ic_id": dep, "ev_gol": eg, "dep_gol": dg, "olaylar": olaylar or []}


def gol(i, dk, tid, ad):
    return {"id": i, "event_type": "GOAL", "minute": dk, "added_time": None, "team_id": tid, "player_name": ad, "is_own_goal": False, "is_penalty": False}


MACLAR = [
    mac(1, 1, 1, 2, 5, 1, 0, olaylar=[gol(1, 10, 1, "Ali Veli")]),
    mac(2, 1, 3, 4, 5, 0, 0),
    mac(3, 2, 2, 3, 12, 2, 1, olaylar=[gol(2, 5, 2, "Can Er"), gol(3, 50, 3, "Ece Su"), gol(4, 70, 2, "Can Er")]),
    mac(4, 2, 4, 1, 12, 0, 0),
]
SONRAKI = [{"id": 6001, "kickoff": datetime(2026, 9, 19, 17, 0), "timeConfirmed": True, "status": "scheduled", "home": takim(1), "away": takim(3)}]
SIMDI = datetime(2026, 9, 14, 20, 0)


def test_durum_esleme_ertelenen_canli_planli():
    """matches tablosunda started/status_id yok: biten > iptal(=ertelendi sayılır) > saati geçmiş ama bitmemiş(=canlı) > planlı."""
    assert durum_esle({"finished": True, "match_date": datetime(2026, 9, 14, 17)}, SIMDI) == "finished"
    assert durum_esle({"cancelled": True, "match_date": datetime(2026, 9, 13, 17)}, SIMDI) == "postponed"
    assert durum_esle({"match_date": datetime(2026, 9, 14, 19, 0)}, SIMDI) == "live"
    assert durum_esle({"match_date": datetime(2026, 9, 14, 20, 5)}, SIMDI) == "scheduled"          # başlama saati henüz gelmedi
    assert durum_esle({"match_date": datetime(2026, 9, 30, 19, 0)}, SIMDI) == "scheduled"


def test_son_hafta_ilk_maci_baslamis_en_son_hafta():
    satirlar = [{"round": 1, "match_date": datetime(2026, 9, 5, 16), "finished": True}, {"round": 2, "match_date": datetime(2026, 9, 12, 16), "finished": True},
                {"round": 3, "match_date": datetime(2026, 9, 19, 16)}]
    assert son_hafta(satirlar, SIMDI) == 2
    assert son_hafta([], SIMDI) is None


def test_ozet_semaya_ve_tutarlilik_kurallarina_uyar():
    y = ozet_olustur(lig={"id": 71, "name": "Trendyol Süper Lig"}, sezon="2026/2027", hafta=2, toplam_hafta=6,
                     tum_maclar=MACLAR, hafta_maclari=[m for m in MACLAR if m["round"] == 2], sonraki=SONRAKI, simdi=SIMDI)
    sema_dogrula(y)
    ozet_dogrula(y)
    assert y["schemaVersion"] == "1.0" and y["generatedAt"] == "2026-09-14T23:00:00+03:00"
    assert y["round"] == {"number": 2, "totalRounds": 6, "status": "completed", "matchesTotal": 2, "matchesFinished": 2,
                          "lastMatchEndAt": "2026-09-12T21:00:00+03:00"}                      # başlama + 2 saat (bitiş saati veride yok: tahmin)
    assert [s["rank"] for s in y["standings"]] == [1, 2, 3, 4] and y["standings"][0]["previousRank"] in (1, 2, 3, 4)
    assert y["nextRound"] == {"number": 3, "matches": [{**SONRAKI[0], "kickoff": "2026-09-19T20:00:00+03:00"}]}


def test_son_haftada_next_round_null_ve_sema_gecer():
    y = ozet_olustur(lig={"id": 71, "name": "Trendyol Süper Lig"}, sezon="2026/2027", hafta=2, toplam_hafta=2,
                     tum_maclar=MACLAR, hafta_maclari=[m for m in MACLAR if m["round"] == 2], sonraki=[], simdi=SIMDI)
    assert y["nextRound"] is None
    sema_dogrula(y)


def test_sema_bozuk_yanit_tutarsiz_veri_olur():
    with pytest.raises(TutarsizVeri):
        sema_dogrula({"schemaVersion": "1.0"})

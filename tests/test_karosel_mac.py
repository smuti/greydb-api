"""Karosel kontratı §3.4 maç kartı ve §6 tutarlılık denetimi."""
from datetime import datetime

import pytest

from app.services.karosel_ozet import TutarsizVeri, mac_karti, ozet_dogrula

EV = {"id": 8695, "name": "Erzurumspor FK", "shortName": "Erzurumspor", "logoUrl": None}
DEP = {"id": 9752, "name": "Kocaelispor", "shortName": "Kocaelispor", "logoUrl": None}


def ev_(i, tur, dk, tid, ad, ek=None, kk=False, pen=False):
    return {"id": i, "event_type": tur, "minute": dk, "added_time": ek, "team_id": tid, "player_name": ad, "is_own_goal": kk, "is_penalty": pen}


def satir(**k):
    d = {"fotmob_match_id": 4823311, "tarih": datetime(2026, 12, 14, 10, 30), "durum": "finished", "ev": EV, "dep": DEP,
         "ev_ic_id": 1, "dep_ic_id": 2, "ev_gol": 2, "dep_gol": 2, "olaylar": [
             ev_(1, "GOAL", 53, 2, "Florent Aye"), ev_(2, "GOAL", 79, 1, "Eren Tozlu", pen=True),
             ev_(3, "GOAL", 83, 2, "Ö Savunmacı", kk=True), ev_(4, "GOAL", 93, 2, "Ö Forvet")]}
    d.update(k)
    return d


def test_mac_karti_saat_tsi_skor_devre_arasi_ve_olaylar():
    k = mac_karti(satir())
    assert k["kickoff"] == "2026-12-14T13:30:00+03:00"               # UTC 10:30 -> TSİ
    assert k["score"] == {"home": 2, "away": 2} and k["halfTimeScore"] == {"home": 0, "away": 0}
    assert [e["type"] for e in k["events"]] == ["goal", "penalty_goal", "own_goal", "goal"]
    assert k["events"][-1]["scoreAfter"] == {"home": 2, "away": 2}
    assert k["id"] == 4823311 and k["status"] == "finished"


def test_oynanmamis_mac_skor_ve_olaylar_bos():
    k = mac_karti(satir(durum="postponed", ev_gol=None, dep_gol=None, olaylar=[]))
    assert k["score"] is None and k["halfTimeScore"] is None and k["events"] == []


def test_ozet_dogrula_tutarli_kart_gecer():
    ozet_dogrula({"matches": [mac_karti(satir())]})


def test_gol_sayisi_skorla_uyusmuyorsa_tutarsiz_veri():
    kart = mac_karti(satir(olaylar=[ev_(1, "GOAL", 53, 2, "Florent Aye")]))          # skor 2-2 ama tek gol
    with pytest.raises(TutarsizVeri, match="gol"):
        ozet_dogrula({"matches": [kart]})


def test_ikinci_sari_oncesinde_sari_yoksa_tutarsiz():
    kart = mac_karti(satir(ev_gol=0, dep_gol=0, olaylar=[ev_(1, "YELLOW_RED_CARD", 88, 2, "Tayfur Bingöl")]))
    with pytest.raises(TutarsizVeri, match="ikinci sarı"):
        ozet_dogrula({"matches": [kart]})


def test_bir_takim_haftada_iki_kez_gecemez_ama_sart_mac_haric():
    a, b = mac_karti(satir()), mac_karti(satir(fotmob_match_id=2))
    with pytest.raises(TutarsizVeri, match="takım"):
        ozet_dogrula({"matches": [a, b]})

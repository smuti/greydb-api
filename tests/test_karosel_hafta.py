"""Karosel kontratı §3.2 ve §3.3: hafta durumu kuralı, puan durumu ve önceki hafta sırası."""
from datetime import datetime

from app.services.karosel_ozet import hafta_durumu, puan_durumu_satirlari


def m(durum, bitis=None):
    return {"durum": durum, "bitis": bitis}


def test_hepsi_bitti_tamam():
    assert hafta_durumu([m("finished")] * 9)["status"] == "completed"


def test_ertelenen_haftayi_beklemez_ama_en_az_bir_biten_sart():
    assert hafta_durumu([m("finished")] * 8 + [m("postponed")])["status"] == "completed"
    assert hafta_durumu([m("postponed"), m("cancelled")])["status"] == "in_progress"      # hiçbiri bitmedi, hiçbiri başlamadı sayılmaz


def test_hicbiri_baslamadiysa_not_started_biri_oynaniyorsa_in_progress():
    assert hafta_durumu([m("scheduled")] * 9)["status"] == "not_started"
    assert hafta_durumu([m("finished")] * 4 + [m("live")] + [m("scheduled")] * 4)["status"] == "in_progress"
    assert hafta_durumu([m("finished")] * 4 + [m("scheduled")] * 5)["status"] == "in_progress"


def test_sayimlar_ve_son_biten_mac_saati():
    t1, t2 = datetime(2026, 12, 14, 18, 55), datetime(2026, 12, 15, 21, 55)
    h = hafta_durumu([m("finished", t1), m("finished", t2), m("postponed")])
    assert (h["matchesTotal"], h["matchesFinished"]) == (3, 2)
    assert h["lastMatchEndAt"] == t2


def mac(r, tarih, ev, dep, eg, dg):
    return {"round": r, "tarih": tarih, "ev_id": ev, "ev_ad": f"T{ev}", "dep_id": dep, "dep_ad": f"T{dep}", "ev_gol": eg, "dep_gol": dg}


def test_puan_durumu_onceki_hafta_sirasi_ve_alanlar():
    d = lambda g: datetime(2026, 9, g)
    maclar = [mac(1, d(1), 1, 2, 1, 0), mac(1, d(1), 3, 4, 0, 0),
              mac(2, d(8), 2, 1, 3, 0), mac(2, d(8), 4, 3, 0, 1)]
    satirlar = puan_durumu_satirlari(maclar, hafta=2)
    s2 = next(s for s in satirlar if s["team"]["id"] == 2)
    # 1. hafta sonu: T1 3p (1.), T3 1p, T4 1p, T2 0p; 2. hafta sonu: T2 3p, T3 4p, T1 3p, T4 1p
    assert [s["rank"] for s in satirlar] == [1, 2, 3, 4]
    assert s2["previousRank"] == 4 and (s2["won"], s2["drawn"], s2["lost"]) == (1, 0, 1)
    assert s2["goalsFor"] == 3 and s2["goalsAgainst"] == 1 and s2["goalDifference"] == 2 and s2["points"] == 3
    assert s2["played"] == s2["won"] + s2["drawn"] + s2["lost"]
    assert all(set(s["form"]) <= {"W", "D", "L"} for s in satirlar)


def test_birinci_haftada_onceki_sira_null_ve_gelecek_maclar_sayilmaz():
    d = lambda g: datetime(2026, 9, g)
    maclar = [mac(1, d(1), 1, 2, 1, 0), mac(2, d(8), 2, 1, 5, 0)]
    satirlar = puan_durumu_satirlari(maclar, hafta=1)
    assert all(s["previousRank"] is None for s in satirlar)
    assert [s["team"]["id"] for s in satirlar] == [1, 2]          # 2. haftanın sonucu 1. hafta özetine girmez

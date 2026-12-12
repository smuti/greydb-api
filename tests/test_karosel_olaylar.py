"""Karosel kontratı §3.5: DB olay satırları -> gol/kart olayları (tür, taraf, dakika, skor sonrası, sıra)."""
from app.services.karosel_ozet import devre_arasi_skoru, kisa_oyuncu_adi, olaylar_donustur

EV, DEP = 10, 20


def s(i, tur, dk, taraf_id, oyuncu, ek=None, kk=False, pen=False):
    return {"id": i, "event_type": tur, "minute": dk, "added_time": ek, "team_id": taraf_id, "player_name": oyuncu,
            "is_own_goal": kk, "is_penalty": pen}


def test_tur_eslemesi_ve_taraf_penalti_kendi_kalesine_ikinci_sari():
    satirlar = [
        s(1, "YELLOW_CARD", 38, DEP, "Tayfur Bingöl"),
        s(2, "GOAL", 53, DEP, "Florent Aye"),
        s(3, "GOAL", 79, EV, "Eren Tozlu", pen=True),
        s(4, "GOAL", 83, EV, "Örnek Savunmacı", kk=True),          # DB etiketi golün SAYILDIĞI takım (FotMob isHome): skor EV'e yazılır, oyuncu rakipten
        s(5, "YELLOW_RED_CARD", 88, DEP, "Tayfur Bingöl"),
        s(6, "RED_CARD", 89, EV, "Ali Veli"),
        s(7, "SUBSTITUTION", 60, EV, "Değişen"),
    ]
    o = olaylar_donustur(satirlar, EV, DEP)
    assert [(e["type"], e["minute"], e["side"]) for e in o] == [
        ("yellow", 38, "away"), ("goal", 53, "away"), ("penalty_goal", 79, "home"), ("own_goal", 83, "home"),
        ("second_yellow", 88, "away"), ("red", 89, "home")]
    assert o[3]["player"]["name"] == "Örnek Savunmacı"


def test_skor_sonrasi_yalniz_gollerde_ve_kosan_toplam():
    o = olaylar_donustur([s(1, "GOAL", 10, EV, "A B"), s(2, "YELLOW_CARD", 20, EV, "C D"), s(3, "GOAL", 30, DEP, "E F"),
                          s(4, "GOAL", 40, DEP, "G H", kk=True)], EV, DEP)
    assert [e["scoreAfter"] for e in o] == [{"home": 1, "away": 0}, None, {"home": 1, "away": 1}, {"home": 1, "away": 2}]


def test_sira_dakika_sonra_uzatma_ve_uzatma_bos_sifir_sayilir():
    o = olaylar_donustur([s(1, "GOAL", 46, EV, "A B"), s(2, "YELLOW_CARD", 45, EV, "C D", ek=2), s(3, "YELLOW_CARD", 45, DEP, "E F")], EV, DEP)
    assert [(e["minute"], e["addedTime"]) for e in o] == [(45, None), (45, 2), (46, None)]


def test_dakika_doksanin_ustu_doksan_arti_uzatmaya_katlanir_ve_ek_sifir_null_olur():
    o = olaylar_donustur([s(1, "GOAL", 93, EV, "A B"), s(2, "GOAL", 90, DEP, "C D", ek=0)], EV, DEP)
    assert [(e["minute"], e["addedTime"]) for e in o] == [(90, None), (90, 3)]


def test_takimi_belli_olmayan_olay_atlanir_oyuncu_kimligi_yok_null():
    o = olaylar_donustur([s(1, "GOAL", 5, 999, "A B")], EV, DEP)
    assert o == []
    p = olaylar_donustur([s(1, "GOAL", 5, EV, "Victor Osimhen")], EV, DEP)[0]["player"]
    assert p == {"id": None, "name": "Victor Osimhen", "shortName": "V. Osimhen"}


def test_kisa_ad():
    assert kisa_oyuncu_adi("Eren Tozlu") == "E. Tozlu"
    assert kisa_oyuncu_adi("Fred") == "Fred"
    assert kisa_oyuncu_adi("Mauro Emanuel Icardi") == "M. Icardi"
    assert kisa_oyuncu_adi("") == ""


def test_devre_arasi_45_ve_45_arti_dahil_46dan_sonrasi_degil():
    o = olaylar_donustur([s(1, "GOAL", 10, EV, "A B"), s(2, "GOAL", 45, DEP, "C D", ek=2), s(3, "GOAL", 46, EV, "E F")], EV, DEP)
    assert devre_arasi_skoru(o) == {"home": 1, "away": 1}
    assert devre_arasi_skoru([]) == {"home": 0, "away": 0}


def test_kendi_kalesine_gol_taraf_etiketi_golun_sayildigi_takimdir_gercek_mac_5904835():
    """Canlıdan: Çorum 0-4 (dep) — 3 normal gol + 1 kendi kalesine gol, hepsi 'away' etiketli; ters çevirmek 1-3 verirdi."""
    sat = [s(1, "GOAL", 18, DEP, "Çağlar Söyüncü", kk=True), s(2, "GOAL", 39, DEP, "Gift Orban"), s(3, "GOAL", 51, DEP, "Gift Orban"), s(4, "GOAL", 63, DEP, "Samuel Ballet")]
    o = olaylar_donustur(sat, EV, DEP)
    assert [e["side"] for e in o] == ["away"] * 4 and o[-1]["scoreAfter"] == {"home": 0, "away": 4}
    assert o[0]["type"] == "own_goal" and o[0]["player"]["name"] == "Çağlar Söyüncü"

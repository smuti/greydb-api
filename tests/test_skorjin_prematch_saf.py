"""Skorjin maç öncesi anlık görüntüsü: saf dönüşümler (veritabanı, ağ yok)."""
from datetime import datetime

import pytest

from app.services.skorjin_prematch import (
    FORM_SQL, h2h_listesi, iddaa_kalabalik, iddaa_oranlari, model_verisi, takim_maclari,
)

CFG = {"1_1": {"n": "Maç Sonucu"}, "1_89": {"n": "Karşılıklı Gol"}, "1_101": {"n": "Alt/Üst {0}"}}
OLAY = {"i": 3219202, "hn": "Trabzonspor", "an": "Beşiktaş", "m": [
    {"i": 100, "t": 1, "st": 1, "o": [{"no": 1, "odd": 2.41, "n": "1"}, {"no": 2, "odd": 3.42, "n": "0"}, {"no": 3, "odd": 2.3, "n": "2"}]},
    {"i": 101, "t": 1, "st": 89, "o": [{"no": 1, "odd": 1.38, "n": "Var"}, {"no": 2, "odd": 2.6, "n": "Yok"}]},
    {"i": 102, "t": 1, "st": 101, "sov": "2.5", "o": [{"no": 1, "odd": 2.7, "n": "Alt"}, {"no": 2, "odd": 1.45, "n": "Üst"}]},
    {"i": 103, "t": 1, "st": 101, "sov": "3.5", "o": [{"no": 1, "odd": 1.5, "n": "Alt"}, {"no": 2, "odd": 2.4, "n": "Üst"}]},
]}
YUZDE = {"100": {"1": 11.0, "2": 5.0, "3": 4.0}, "102": {"1": 2.0, "2": 11.0}}


def satir(tarih, ev, dep, hs, as_, ev_ad="Ev FK", dep_ad="Dep SK"):
    return {"tarih": tarih, "home_team_id": ev, "away_team_id": dep, "home_score": hs, "away_score": as_, "ev_ad": ev_ad, "dep_ad": dep_ad}


# ---------------------------------------------------------------- form
def test_takim_maclari_takimin_penceresinden_yazar_ve_sirayi_korur():
    rows = [satir(datetime(2026, 9, 17, 17, 0), 1, 7, 2, 0, "Yıldız FK", "Rakip A"),
            satir(datetime(2026, 9, 10, 17, 0), 8, 1, 3, 1, "Rakip B", "Yıldız FK")]
    assert takim_maclari(rows, 1) == [
        {"d": "2026-09-17", "v": "H", "gf": 2, "ga": 0, "opp": "Rakip A"},
        {"d": "2026-09-10", "v": "A", "gf": 1, "ga": 3, "opp": "Rakip B"},
    ]


def test_takim_maclari_skorsuz_maci_atlar():
    rows = [satir(datetime(2026, 9, 17), 1, 7, None, None), satir(datetime(2026, 9, 10), 1, 7, 1, 1)]
    assert [m["d"] for m in takim_maclari(rows, 1)] == ["2026-09-10"]


def test_takim_maclari_turnuva_kimligini_yazar():
    r = satir(datetime(2026, 9, 17), 1, 7, 2, 0)
    r["lig_id"] = 36
    assert takim_maclari([r], 1)[0]["lg"] == 36


def test_takim_maclari_turnuva_kimligi_yoksa_lg_yazmaz():
    assert "lg" not in takim_maclari([satir(datetime(2026, 9, 17), 1, 7, 2, 0)], 1)[0]


def test_form_sorgusu_turnuva_kimligini_getirir():
    assert "m.league_id AS lig_id" in FORM_SQL


# ---------------------------------------------------------------- h2h
def test_h2h_listesi_oynandigi_gibi_ev_dep_adlariyla():
    rows = [satir(datetime(2026, 4, 3, 18, 0), 1, 2, 2, 1, "Yıldız FK", "Kuzey SK"),
            satir(datetime(2025, 11, 9, 18, 0), 2, 1, 0, 0, "Kuzey SK", "Yıldız FK"),
            satir(datetime(2025, 5, 9), 2, 1, None, None, "Kuzey SK", "Yıldız FK")]
    assert h2h_listesi(rows) == [
        {"d": "2026-04-03", "home": "Yıldız FK", "away": "Kuzey SK", "hg": 2, "ag": 1},
        {"d": "2025-11-09", "home": "Kuzey SK", "away": "Yıldız FK", "hg": 0, "ag": 0},
    ]


# ---------------------------------------------------------------- oranlar
def test_oranlar_mac_sonucu_ve_2_5_alt_ust():
    assert iddaa_oranlari(OLAY, CFG) == {"home": 2.41, "draw": 3.42, "away": 2.3, "over25": 1.45, "under25": 2.7}


def test_oranlar_alt_ust_yoksa_bos_birakir_mac_sonucu_yoksa_none():
    sade = {"m": [OLAY["m"][0]]}
    assert iddaa_oranlari(sade, CFG) == {"home": 2.41, "draw": 3.42, "away": 2.3, "over25": None, "under25": None}
    assert iddaa_oranlari({"m": [OLAY["m"][1]]}, CFG) is None
    assert iddaa_oranlari({"m": []}, CFG) is None
    assert iddaa_oranlari(None, CFG) is None


def test_oranlar_gecersiz_oran_none():
    bozuk = {"m": [{"i": 100, "t": 1, "st": 1, "o": [{"no": 1, "odd": 0.5, "n": "1"}, {"no": 2, "odd": 3.4, "n": "0"}, {"no": 3, "odd": 2.3, "n": "2"}]}]}
    assert iddaa_oranlari(bozuk, CFG) is None


# ---------------------------------------------------------------- oynanma yüzdesi
def test_kalabalik_mac_sonucu_icinde_normalize_edilir():
    k = iddaa_kalabalik(OLAY, YUZDE, CFG)
    assert k == {"home": 0.55, "draw": 0.25, "away": 0.2}
    assert sum(k.values()) == pytest.approx(1.0)


def test_kalabalik_veri_yoksa_none():
    assert iddaa_kalabalik(OLAY, {}, CFG) is None
    assert iddaa_kalabalik(OLAY, {"100": {"1": 0.0, "2": 0.0, "3": 0.0}}, CFG) is None
    assert iddaa_kalabalik(None, YUZDE, CFG) is None


# ---------------------------------------------------------------- model
def test_model_verisi_matris_harman_ve_surum():
    sonuc = {"p1": 0.5, "p0": 0.3, "p2": 0.2, "score_matrix": [[0.5, 0.2], [0.2, 0.1]], "dc": [0.4, 0.4, 0.2]}
    assert model_verisi(sonuc, "v1") == {"matrix": [[0.5, 0.2], [0.2, 0.1]], "blend": {"home": 0.5, "draw": 0.3, "away": 0.2},
                                          "model_version": "v1"}


def test_model_verisi_matris_yoksa_none():
    assert model_verisi({"p1": 0.5, "p0": 0.3, "p2": 0.2}, "v1") is None
    assert model_verisi(None, "v1") is None


# ---------------------------------------------------------------- maç istatistikleri (st)
def istatistikli(tarih, ev, dep, hs, as_, sut=(14, 6), isabetli=(5, 2), korner=(7, 3), sari=(2, 1)):
    r = satir(tarih, ev, dep, hs, as_, "Yıldız FK", "Rakip A")
    r.update(ev_sut=sut[0], dep_sut=sut[1], ev_isabetli=isabetli[0], dep_isabetli=isabetli[1],
             ev_korner=korner[0], dep_korner=korner[1], ev_sari=sari[0], dep_sari=sari[1])
    return r


def test_takim_maclari_istatistigi_takimin_penceresinden_yazar():
    ev_maci = takim_maclari([istatistikli(datetime(2026, 9, 17), 1, 7, 2, 0)], 1)[0]
    dep_maci = takim_maclari([istatistikli(datetime(2026, 9, 17), 7, 1, 0, 2)], 1)[0]
    assert ev_maci["st"] == {"shots": [14, 6], "sot": [5, 2], "corners": [7, 3], "yellow": [2, 1]}
    assert dep_maci["st"] == {"shots": [6, 14], "sot": [2, 5], "corners": [3, 7], "yellow": [1, 2]}


def test_istatistik_satiri_yoksa_st_eklenmez():
    r = satir(datetime(2026, 9, 17), 1, 7, 2, 0)
    r.update(ev_sut=None, dep_sut=None, ev_korner=None, dep_korner=None)
    assert "st" not in takim_maclari([r], 1)[0]


def test_eksik_veri_sifirlari_istatistik_sayilmaz():
    # FotMob kaynağı istatistik yoksa her şeyi 0 yazıyor: sıfır ortalama uydurmamak için atlanır
    r = istatistikli(datetime(2026, 9, 17), 1, 7, 2, 0, sut=(0, 0), isabetli=(0, 0), korner=(0, 0), sari=(0, 0))
    assert "st" not in takim_maclari([r], 1)[0]


def test_sari_kart_sifir_olabilir_gecerli_veri():
    r = istatistikli(datetime(2026, 9, 17), 1, 7, 2, 0, sari=(0, 0))
    assert takim_maclari([r], 1)[0]["st"]["yellow"] == [0, 0]


# ---------------------------------------------------------------- milli takım maçı: yalnız 1-0-2 (skor matrisi yok)
def test_milli_model_verisi_yalniz_sonuc_matris_yok():
    from app.services.skorjin_prematch import MILLI_MODEL_SURUMU
    sonuc = {"p1": 0.5, "p0": 0.3, "p2": 0.2, "facts": {"uyarilar": []}}
    v = model_verisi(sonuc, "harman", milli=True)
    assert v == {"matrix": None, "blend": {"home": 0.5, "draw": 0.3, "away": 0.2}, "model_version": MILLI_MODEL_SURUMU} and MILLI_MODEL_SURUMU.startswith("milli")


def test_milli_model_yeterli_gecmis_yoksa_kullanilmaz():
    sonuc = {"p1": 0.43, "p0": 0.27, "p2": 0.29, "facts": {"uyarilar": ["Takımlardan birinin yeterli geçmiş veri yok: sonuç tahmini düşük güvenli."]}}
    assert model_verisi(sonuc, "harman", milli=True) is None


def test_kulup_maci_matrissiz_yine_none():
    assert model_verisi({"p1": 0.5, "p0": 0.3, "p2": 0.2}, "v1", milli=False) is None


def test_model_liglerine_yeni_ligler_eklendi():
    from app.services.skorjin_prematch import MILLI_LIGLERI, MODEL_LIGLERI
    assert {28, 34, 36} <= MODEL_LIGLERI           # 36 Championship: xG yedekli geri testte -0,020 ± 0,009 (matchforge #44)
    assert {42, 43} <= MODEL_LIGLERI      # DFB Pokal, Coppa Italia (Spor Toto)
    assert {41, 44} <= MODEL_LIGLERI      # 2. Bundesliga, Serie B: matchforge#69 ile havuzda (1-X-2 geri test -0,031 ± 0,011 / -0,028 ± 0,012)
    assert {24, 25, 26, 27, 29, 30, 31, 32, 33} <= MILLI_LIGLERI and not (MILLI_LIGLERI & MODEL_LIGLERI)


def test_milli_model_verisi_matris_varsa_yazilir_yoksa_none():
    """matchforge milli matrisi (include_matrix) gelirse snapshot'a yazılır: senaryolar/gol/KG milli maçta da cevaplanır. Gelmezse (eski matchforge) yalnız 1-0-2."""
    sonuc = {"p1": 0.5, "p0": 0.3, "p2": 0.2, "facts": {"uyarilar": []}, "score_matrix": [[0.5, 0.2], [0.2, 0.1]], "gol_dagilimi": "milli-ortalamasi"}
    v = model_verisi(sonuc, "harman", milli=True)
    assert v["matrix"] == [[0.5, 0.2], [0.2, 0.1]] and v["blend"] == {"home": 0.5, "draw": 0.3, "away": 0.2} and v["gol_dagilimi"] == "milli-ortalamasi"
    assert model_verisi({k: sonuc[k] for k in ("p1", "p0", "p2", "facts")}, "harman", milli=True)["matrix"] is None

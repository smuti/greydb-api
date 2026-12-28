"""Lig tabloları: beklenen sonuç (Poisson), takım toplamları, üst/alt çizgileri, KG, kapsam sayaçları."""
import pytest

from app.services.lig_tablolari import beklenen_sonuc, hesapla


def mac(ev, dep, eg, dg, **ek):
    return {"ev_id": ev, "ev_ad": f"T{ev}", "dep_id": dep, "dep_ad": f"T{dep}", "ev_gol": eg, "dep_gol": dg, **ek}


def test_beklenen_sonuc_toplam_1_ve_yon():
    pw, pb, pl = beklenen_sonuc(2.1, 0.8)
    assert abs(pw + pb + pl - 1) < 1e-9 and pw > pl and pw > pb
    a, b, c = beklenen_sonuc(1.0, 1.0)
    assert abs(a - c) < 1e-9
    assert beklenen_sonuc(0.0, 0.0) == pytest.approx((0.0, 1.0, 0.0), abs=1e-9)


def test_skor_sayilari_ust_alt_kg_temiz_sayfa():
    t = {x["takim_id"]: x for x in hesapla([mac(1, 2, 3, 0), mac(2, 1, 1, 1), mac(1, 3, 2, 2)])}
    assert (t[1]["oynanan"], t[1]["puan"], t[1]["atilan"], t[1]["yenilen"]) == (3, 5, 6, 3)
    assert t[1]["temiz_sayfa"] == 1 and t[1]["kg_var"] == 2
    assert (t[1]["ust15"], t[1]["ust25"], t[1]["ust35"], t[1]["ust45"]) == (3, 2, 1, 0)         # toplam goller 3, 2, 4
    assert t[2]["kg_var"] == 1 and t[3]["kg_var"] == 1


def test_istatistik_yoksa_stat_mac_sifir_ve_olculer_bos():
    t = hesapla([mac(1, 2, 1, 0)])[0]
    assert t["stat_mac"] == 0 and t["xg_mac"] == 0 and t["xp"] == 0 and t["sut"] == 0


def test_istatistik_ve_xg_toplanir_beklenen_puan_gercege_yakin_yon():
    m = mac(1, 2, 2, 0, ev_xg=2.4, dep_xg=0.5, ev_sut=15, dep_sut=6, ev_korner=7, dep_korner=2, ev_sari=1, dep_sari=3, ev_kirmizi=0, dep_kirmizi=1)
    ev, dep = [x for x in hesapla([m])]
    assert ev["takim_id"] == 1 and ev["xg_mac"] == 1 and ev["xg_atilan"] == 2.4 and ev["xg_yenilen"] == 0.5
    assert ev["sut"] == 15 and ev["sut_yenilen"] == 6 and ev["korner"] == 7 and dep["sari"] == 3 and dep["kirmizi"] == 1
    assert ev["xp"] > 2.0 and dep["xp"] < 0.5 and abs(ev["xp"] + dep["xp"] - (3 * (1 - beklenen_sonuc(2.4, 0.5)[1]) + 2 * beklenen_sonuc(2.4, 0.5)[1])) < 0.02


def test_skorsuz_mac_sayilmaz_ve_siralama_puana_gore():
    r = hesapla([mac(1, 2, None, None), mac(3, 4, 1, 0), mac(5, 6, 0, 0)])
    assert [x["takim_id"] for x in r][:1] == [3] and all(x["oynanan"] == 1 for x in r) and len(r) == 4


def test_korner_puani_rakipten_cok_3_esit_1_az_0():
    maclar = [mac(1, 2, 1, 0, ev_korner=7, dep_korner=3), mac(2, 1, 0, 0, ev_korner=4, dep_korner=4), mac(1, 3, 0, 1, ev_korner=2, dep_korner=9), mac(1, 4, 1, 1)]
    t = {x["takim_id"]: x for x in hesapla(maclar)}
    assert (t[1]["korner_g"], t[1]["korner_b"], t[1]["korner_m"], t[1]["korner_puan"], t[1]["korner_mac"]) == (1, 1, 1, 4, 3)     # korner yazılmamış maç sayılmaz
    assert (t[2]["korner_puan"], t[2]["korner_mac"]) == (1, 2) and t[3]["korner_puan"] == 3 and t[4]["korner_mac"] == 0
    assert t[1]["korner"] == 7 + 4 + 2 and t[1]["korner_yenilen"] == 3 + 4 + 9


def test_kg_kirilimlari_golsuz_ic_dis_ve_son5():
    # T1: iç 3-0 (KG yok), dış 1-1 (KG), iç 2-2 (KG), iç 0-1 (gol yok), dış 1-2 (KG), iç 2-0 (KG yok)
    maclar = [mac(1, 2, 3, 0), mac(2, 1, 1, 1), mac(1, 3, 2, 2), mac(1, 4, 0, 1), mac(5, 1, 2, 1), mac(1, 6, 2, 0)]
    t = {x["takim_id"]: x for x in hesapla(maclar)}[1]
    assert t["golsuz"] == 1 and t["kg_var"] == 3
    assert (t["ic_oynanan"], t["ic_kg_var"], t["dis_oynanan"], t["dis_kg_var"]) == (4, 1, 2, 2)
    assert (t["son5_mac"], t["son5_kg_var"]) == (5, 3)                         # ilk maç (KG yok) son 5'in dışında
    assert t["ic_oynanan"] + t["dis_oynanan"] == t["oynanan"]


def test_son5_az_maclik_takim():
    t = {x["takim_id"]: x for x in hesapla([mac(1, 2, 1, 1), mac(2, 1, 0, 2)])}[2]
    assert (t["son5_mac"], t["son5_kg_var"], t["golsuz"], t["dis_oynanan"]) == (2, 1, 1, 1)


def test_ic_dis_son5_gol_ve_ust():
    maclar = [mac(1, 2, 3, 0), mac(2, 1, 1, 1), mac(1, 3, 2, 2), mac(1, 4, 0, 1), mac(5, 1, 2, 1), mac(1, 6, 2, 0)]
    t = {x["takim_id"]: x for x in hesapla(maclar)}[1]
    assert (t["ic_atilan"], t["ic_yenilen"], t["dis_atilan"], t["dis_yenilen"]) == (7, 3, 2, 3)
    assert (t["son5_atilan"], t["son5_yenilen"]) == (6, 6)                       # ilk maç (3-0) dışarıda
    assert (t["ic_ust25"], t["dis_ust25"], t["son5_ust25"]) == (2, 1, 2)          # toplamlar: iç 3,4,1,2 · dış 2,3 · son 5: 2,4,1,3,2


def test_korner_ve_kart_esikleri_ve_son5():
    maclar = [mac(1, 2, 1, 0, ev_korner=6, dep_korner=4, ev_sari=2, dep_sari=3, ev_kirmizi=0, dep_kirmizi=0),     # korner 10, kart 5
              mac(2, 1, 0, 0, ev_korner=3, dep_korner=5, ev_sari=1, dep_sari=1, ev_kirmizi=0, dep_kirmizi=1),     # korner 8, kart 3
              mac(1, 3, 2, 1)]                                                                                    # veri yok
    t = {x["takim_id"]: x for x in hesapla(maclar)}[1]
    assert (t["korner_mac"], t["korner_ust95"], t["kart_mac"], t["kart_ust45"]) == (2, 1, 2, 1)
    assert (t["kart_ust25"], t["kart_ust35"]) == (2, 1)                          # kartlar 5 ve 3
    assert (t["son5_korner_mac"], t["son5_korner_toplam"], t["son5_kart_mac"], t["son5_kart_toplam"]) == (2, 18, 2, 8)


def test_ic_dis_ve_son5_icin_ust05_en_az_bir_gol_olan_mac():
    maclar = [mac(1, 2, 0, 0), mac(1, 3, 2, 1), mac(4, 1, 0, 0), mac(5, 1, 1, 0)]
    t = {x["takim_id"]: x for x in hesapla(maclar)}[1]
    assert (t["ust05"], t["ic_ust05"], t["dis_ust05"]) == (2, 1, 1)         # 4 maç: 2 golsüz; ev 2 maç (1 gollü), dep 2 maç (1 gollü)
    assert t["son5_ust05"] == 2


def test_gol_dagilimi_takimin_attigi_ve_yedigi_gol_sayilari_tum_ic_dis():
    """Her takım için: attığı ve yediği gol 0 / 1 / 2 / 3 / 3'ten fazla olan maç sayıları (tüm maçlar, evinde, deplasmanda)."""
    # takım 1: evinde 0-0, evinde 2-1, deplasmanda (4. takımın evinde) 0-4 yenilmiş değil: ev 4 attı 0, takım 1 dep 4 attı; deplasmanda 3-3
    maclar = [mac(1, 2, 0, 0), mac(1, 3, 2, 1), mac(4, 1, 0, 4), mac(5, 1, 3, 3)]
    t = {x["takim_id"]: x for x in hesapla(maclar)}[1]
    g = t["gol_dagilimi"]
    assert g["atilan"]["tum"] == [1, 0, 1, 1, 1]          # attığı: 0, 2, 4, 3
    assert g["atilan"]["ic"] == [1, 0, 1, 0, 0]
    assert g["atilan"]["dis"] == [0, 0, 0, 1, 1]
    assert g["yenilen"]["tum"] == [2, 1, 0, 1, 0]         # yediği: 0, 1, 0, 3
    assert g["yenilen"]["ic"] == [1, 1, 0, 0, 0]
    assert g["yenilen"]["dis"] == [1, 0, 0, 1, 0]
    assert sum(g["atilan"]["tum"]) == t["oynanan"] == sum(g["yenilen"]["tum"])


def korner_maclari():
    """Takım 1: evinde 8-4 (toplam 12), deplasmanda 3-9 (12), evinde 5-5 (10), deplasmanda 2-3 (5, sayı yok sayılmaz: bu da veri)."""
    return [
        mac(1, 2, 1, 0, ev_korner=8, dep_korner=4), mac(3, 1, 0, 1, ev_korner=3, dep_korner=9),
        mac(1, 4, 2, 2, ev_korner=5, dep_korner=5), mac(5, 1, 1, 1, ev_korner=2, dep_korner=3),
        mac(1, 6, 0, 0),                                             # korner verisi yok: korner sayaçlarına girmez
    ]


def test_korner_ozeti_kapsam_basina_mac_aldigi_ve_verdigi_toplam():
    t = {x["takim_id"]: x for x in hesapla(korner_maclari())}[1]
    o = t["korner_ozet"]
    assert o["tum"] == {"mac": 4, "alinan": 8 + 9 + 5 + 3, "verilen": 4 + 3 + 5 + 2}
    assert o["ic"] == {"mac": 2, "alinan": 13, "verilen": 9}
    assert o["dis"] == {"mac": 2, "alinan": 12, "verilen": 5}


def test_korner_dagilimi_alinan_verilen_ve_toplam_aralik_sayilari():
    t = {x["takim_id"]: x for x in hesapla(korner_maclari())}[1]
    d = t["korner_dagilimi"]
    # takımın aldığı: 8, 9, 5, 3 -> [3 ve altı, 4-5, 6-7, 8-9, 10+]
    assert d["alinan"]["tum"] == [1, 1, 0, 2, 0]
    assert d["alinan"]["ic"] == [0, 1, 0, 1, 0] and d["alinan"]["dis"] == [1, 0, 0, 1, 0]
    # verilen (rakibin): 4, 3, 5, 2 -> aynı aralıklar
    assert d["verilen"]["tum"] == [2, 2, 0, 0, 0]
    # toplam: 12, 12, 10, 5 -> [7 ve altı, 8-9, 10-11, 12-13, 14+]
    assert d["toplam"]["tum"] == [1, 0, 1, 2, 0]
    assert sum(d["toplam"]["tum"]) == t["korner_ozet"]["tum"]["mac"]


def test_korner_ust95_kapsam_basina_ust_ve_mac():
    t = {x["takim_id"]: x for x in hesapla(korner_maclari())}[1]
    assert t["korner_ust95_kapsam"] == {"tum": {"ust": 3, "mac": 4}, "ic": {"ust": 2, "mac": 2}, "dis": {"ust": 1, "mac": 2}}       # 12, 12, 10 üstü; 5 değil


def test_korner_verisi_hic_yoksa_sayaclar_bos_sifir():
    t = {x["takim_id"]: x for x in hesapla([mac(1, 2, 1, 0)])}[1]
    assert t["korner_ozet"]["tum"]["mac"] == 0 and t["korner_dagilimi"]["toplam"]["tum"] == [0, 0, 0, 0, 0]


# ---- İlk yarı (match_events'ten): ilk yarı skoru, ilk/ikinci yarı puan durumu, IY/MS ----
def iy(ev, dep, eg, dg, iyev, iydep, olay=None, **ek):
    """Maç + ilk yarı skoru. `olay`: kayıtlı gol olayı sayısı (varsayılan: tüm goller kayıtlı)."""
    return mac(ev, dep, eg, dg, iy_ev_gol=iyev, iy_dep_gol=iydep, gol_olay=eg + dg if olay is None else olay, **ek)


def test_ilk_yari_skor_puan_ve_gol_sayilari():
    # T1 - T2: ilk yarı 1-0, maç sonu 1-1  /  T1 - T3: ilk yarı 0-0, maç sonu 2-0
    t = {x["takim_id"]: x for x in hesapla([iy(1, 2, 1, 1, 1, 0), iy(1, 3, 2, 0, 0, 0)])}
    assert (t[1]["iy_mac"], t[1]["iy_atilan"], t[1]["iy_yenilen"]) == (2, 1, 0)
    assert (t[1]["iy_g"], t[1]["iy_b"], t[1]["iy_m"], t[1]["iy_puan"]) == (1, 1, 0, 4)          # IY: galibiyet, beraberlik
    assert (t[2]["iy_g"], t[2]["iy_b"], t[2]["iy_m"], t[2]["iy_puan"]) == (0, 0, 1, 0)          # IY: mağlubiyet
    assert t[3]["iy_b"] == 1 and t[3]["iy_puan"] == 1


def test_ikinci_yari_maç_sonundan_ilk_yariyi_cikararak():
    # T1 - T2: IY 1-0, MS 1-1  => ikinci yarı 0-1 (T1 için mağlubiyet, T2 için galibiyet)
    t = {x["takim_id"]: x for x in hesapla([iy(1, 2, 1, 1, 1, 0)])}
    assert (t[1]["iy2_atilan"], t[1]["iy2_yenilen"], t[1]["iy2_g"], t[1]["iy2_b"], t[1]["iy2_m"], t[1]["iy2_puan"]) == (0, 1, 0, 0, 1, 0)
    assert (t[2]["iy2_atilan"], t[2]["iy2_yenilen"], t[2]["iy2_g"], t[2]["iy2_puan"]) == (1, 0, 1, 3)


def test_ilk_yari_ust_alt_ve_kg():
    t = {x["takim_id"]: x for x in hesapla([iy(1, 2, 3, 2, 2, 1), iy(1, 3, 1, 0, 0, 0)])}
    assert t[1]["iy_ust05"] == 1 and t[1]["iy_ust15"] == 1          # ilk maçta ilk yarı toplam 3 (>1,5), ikincide 0
    assert t[1]["iy_kg_var"] == 1


def test_iy_ms_dokuz_kombinasyon_takim_gozunden_ve_ic_saha():
    # sıra: IY G/B/M x MS G/B/M. T1 evinde: IY 1-0 -> MS 1-0 (IY galibiyet, MS galibiyet) => kombinasyon 0
    t = {x["takim_id"]: x for x in hesapla([iy(1, 2, 1, 0, 1, 0)])}
    assert t[1]["iy_ms"] == [1, 0, 0, 0, 0, 0, 0, 0, 0] and t[1]["ic_iy_ms"] == [1, 0, 0, 0, 0, 0, 0, 0, 0]
    assert t[2]["iy_ms"] == [0, 0, 0, 0, 0, 0, 0, 0, 1] and t[2]["ic_iy_ms"] == [0] * 9        # T2 deplasmanda: IY mağlubiyet/MS mağlubiyet, iç saha kombinasyonu yok
    # IY beraberlik, MS ev galibiyeti: T1 için [3] (IYB/MSG), T2 için IYB/MSM = [5]
    t = {x["takim_id"]: x for x in hesapla([iy(1, 2, 2, 1, 1, 1)])}
    assert t[1]["iy_ms"][3] == 1 and t[2]["iy_ms"][5] == 1


def test_olaylar_tum_golleri_aciklamiyorsa_ilk_yari_uydurulmaz():
    # skor 2-1 (3 gol) ama yalnız 2 gol olayı kayıtlı: ilk yarı verisi dışarıda, kapsam (iy_mac) sayılmaz; normal sayılar etkilenmez
    t = {x["takim_id"]: x for x in hesapla([iy(1, 2, 2, 1, 1, 0, olay=2), iy(1, 3, 1, 0, 0, 0)])}
    assert t[1]["oynanan"] == 2 and t[1]["iy_mac"] == 1 and t[1]["iy_atilan"] == 0
    assert t[2]["iy_mac"] == 0 and t[2]["iy_puan"] == 0


def test_ilk_yari_alanlari_yoksa_sifir_ve_onceki_alanlar_ayni():
    t = hesapla([mac(1, 2, 2, 1)])[0]
    assert t["iy_mac"] == 0 and t["iy_ms"] == [0] * 9 and t["ic_iy_ms"] == [0] * 9
    assert (t["oynanan"], t["puan"], t["atilan"]) == (1, 3, 2)


def test_gol_olayi_sayisi_bos_ise_ilk_yari_yok_sayilir():
    t = hesapla([mac(1, 2, 0, 0, iy_ev_gol=0, iy_dep_gol=0, gol_olay=None)])[0]
    assert t["iy_mac"] == 0                    # olay verisi hiç yok: 0-0'lık bir maçı ilk yarı kapsamına sokmayız (gol_olay None)


def test_sifir_sifir_mac_olay_sayisi_sifirsa_ilk_yari_0_0_sayilir():
    t = hesapla([mac(1, 2, 0, 0, iy_ev_gol=0, iy_dep_gol=0, gol_olay=0)])[0]
    assert t["iy_mac"] == 1 and t["iy_b"] == 1 and t["iy_puan"] == 1


# ---- Yedek mekanizma: ilk yarılı sorgu hata verirse eski sorguya düş (tüm lig tabloları bozulmasın) ----
@pytest.fixture
def standings(monkeypatch):
    """standings router'ını veritabanı (pandas/SQLAlchemy) olmadan yükler: app.services.db sahte `execute_query` ile değiştirilir."""
    import importlib
    import sys
    import types

    import app.routers

    sahte_db = types.ModuleType("app.services.db")
    sahte_db.execute_query = lambda sql, params=None: []
    monkeypatch.setitem(sys.modules, "app.services.db", sahte_db)
    monkeypatch.delitem(sys.modules, "app.routers.standings", raising=False)
    monkeypatch.setattr(app.routers, "standings", None, raising=False)     # paket niteliği de test sonunda eski haline döner (yoksa silinir)
    modul = importlib.import_module("app.routers.standings")
    yield modul
    sys.modules.pop("app.routers.standings", None)


def test_ilk_yarili_sorgu_hata_verirse_eski_sorguya_duser(standings, monkeypatch):
    cagrilar = []

    def sahte(sql, params=None):
        cagrilar.append(sql)
        if "match_events" in sql:
            raise RuntimeError("sütun yok")
        return [{"ev_gol": 1}]

    monkeypatch.setattr(standings, "execute_query", sahte)
    assert standings.tablo_maclari(71, "2026-08-01", "2027-07-01") == [{"ev_gol": 1}]
    assert len(cagrilar) == 2 and "match_events" in cagrilar[0] and "match_events" not in cagrilar[1]


def test_ilk_yarili_sorgu_calisirsa_eski_sorguya_dusmez(standings, monkeypatch):
    cagrilar = []
    monkeypatch.setattr(standings, "execute_query", lambda sql, params=None: (cagrilar.append(sql), [{"ev_gol": 2}])[1])
    assert standings.tablo_maclari(71, "a", "b") == [{"ev_gol": 2}]
    assert len(cagrilar) == 1 and "match_events" in cagrilar[0]


def test_eski_sorgu_ilk_yari_sutunlarini_icermez():
    import re
    from pathlib import Path

    kaynak = Path("app/routers/standings.py").read_text(encoding="utf-8")
    eski = re.search(r'_TABLO_SQL_ESKI = """(.*?)"""', kaynak, re.S).group(1)
    yeni = re.search(r'_TABLO_SQL = """(.*?)"""', kaynak, re.S).group(1)
    assert "iy_ev_gol" not in eski and "LATERAL" not in eski and "match_events" not in eski
    assert "iy_ev_gol" in yeni and "iy_dep_gol" in yeni and "gol_olay" in yeni and "match_events" in yeni

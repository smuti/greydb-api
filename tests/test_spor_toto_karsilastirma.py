"""Maç karşılaştırma kartları (10 boyut): saf kurucu. Altın örnekler 24. Oyun'un (377. dönem) üç gerçek maçıdır (1: açık maç, 9: çift şanslı, 10: deplasman önde);
beklenen çıktılar, ekranda gözle doğrulanmış makette üretilen kartlardır. Piyasa/iddaa, oranlar ve kupon dolduranların seçimi hiçbir kartta olmaz."""
import json
from pathlib import Path

import pytest

from app.services.spor_toto_karsilastirma import kartlari_kur, konum, mac_satiri, puan_tablosu

F = Path(__file__).parent / "fixtures" / "spor_toto_karsilastirma"


def yukle(ad, no):
    return json.loads((F / f"{ad}_{no}.json").read_text())


BASLIKLAR = ["Sakatlık, ceza, kadro", "Son maçlardaki form", "Aralarındaki maçlar", "İç saha / dış saha", "Puan durumu ve maçın önemi",
             "Gol, şut, xG, topla oynama", "Fikstür yoğunluğu ve yorgunluk", "Taktik ve oyun stili", "Teknik direktör ve takımın havası", "Hakem"]


@pytest.mark.parametrize("no", [1, 9, 10])
def test_altin_ornek_kartlar_birebir(no):
    assert kartlari_kur(yukle("mac", no), yukle("veri", no)) == yukle("beklenen", no)


@pytest.mark.parametrize("no", [1, 9, 10])
def test_on_kart_sirali_ve_ozet_tutarli(no):
    c = kartlari_kur(yukle("mac", no), yukle("veri", no))
    assert [k["baslik"] for k in c["kartlar"]] == BASLIKLAR and len(c["kartlar"]) == 10
    assert c["ozet"] == {s: sum(1 for k in c["kartlar"] if k["onde"] == s) for s in ("ev", "dep", "denk")}
    assert sum(c["p"]) == 100 and len(c["p"]) == 3


@pytest.mark.parametrize("no", [1, 9, 10])
def test_piyasa_oran_ve_kalabalik_hicbir_kartta_yok(no):
    metin = json.dumps(kartlari_kur(yukle("mac", no), yukle("veri", no)), ensure_ascii=False).lower()
    for yasak in ("iddaa", "piyasa", "oran %", "kupon dolduran", "oynanma", "kalabalık"):
        assert yasak not in metin


def test_olasiliklar_yuzde_toplami_100_ve_model_sirasi_1_0_2():
    m = yukle("mac", 10)
    m["model"] = {"1": 0.333, "0": 0.333, "2": 0.334}
    p = kartlari_kur(m, yukle("veri", 10))["p"]
    assert sum(p) == 100 and p == [33, 33, 34]
    m["model"] = {"1": 0.6, "0": 0.3, "2": 0.1}
    assert kartlari_kur(m, yukle("veri", 10))["p"] == [60, 30, 10]


# ---------------------------------------------------------------- hakem
def test_hakem_acik_degilse_henuz_aciklanmadi():
    k = kartlari_kur(yukle("mac", 10), yukle("veri", 10))["kartlar"][9]
    assert k["ek"] == "Hakem henüz açıklanmadı" and k["onde"] == "yok"


def test_hakem_acikken_takimlarin_hakemle_sonuclari():
    v = yukle("veri", 10)
    v["hakem"] = {"ad": "Jarred Gillett", "ev": [3, 2, 1], "dep": [2, 1, 2]}
    k = kartlari_kur(yukle("mac", 10), v)["kartlar"][9]
    assert k["ek"] == "Hakem: Jarred Gillett" and k["onde"] == "yok"
    assert k["ev"] == ["Crystal Palace bu hakemle 6 maça çıktı: 3 galibiyet, 2 beraberlik, 1 mağlubiyet."]
    assert k["dep"] == ["Arsenal bu hakemle 5 maça çıktı: 2 galibiyet, 1 beraberlik, 2 mağlubiyet."]


def test_hakemle_hic_maci_yoksa():
    v = yukle("veri", 10)
    v["hakem"] = {"ad": "Yeni Hakem", "ev": [0, 0, 0], "dep": [1, 0, 0]}
    k = kartlari_kur(yukle("mac", 10), v)["kartlar"][9]
    assert k["ev"] == ["Crystal Palace bu hakemle daha önce maça çıkmadı."] and "1 maça çıktı" in k["dep"][0]


# ---------------------------------------------------------------- veri eksikliği: uydurma yok, bilgi yok kartı
def test_form_ve_saha_verisi_yoksa_bilgi_yok():
    v = yukle("veri", 10)
    v.update({"ev_form": [], "dep_form": [], "ev_ic": [], "dep_dis": []})
    c = kartlari_kur(yukle("mac", 10), v)["kartlar"]
    assert c[1]["onde"] == "yok" and c[3]["onde"] == "yok" and c[1]["ev"] == ["Bu maç için bilgi yok."]
    assert c[8]["onde"] == "yok"                                   # moral göstergesi de maç satırlarından


def test_karsilasma_yoksa_kayitli_karsilasma_yok():
    v = yukle("veri", 10)
    v["h2h"] = []
    k = kartlari_kur(yukle("mac", 10), v)["kartlar"][2]
    assert k["onde"] == "yok" and k["ev"] == ["Kayıtlı karşılaşma yok."]


def test_puan_tablosu_yoksa_bilgi_yok():
    v = yukle("veri", 10)
    v["puan"] = None
    assert kartlari_kur(yukle("mac", 10), v)["kartlar"][4]["onde"] == "yok"


def test_dayanaksiz_boyutlar_bilgi_yok():
    m = yukle("mac", 10)
    m["dayanaklar"] = []
    c = kartlari_kur(m, yukle("veri", 10))["kartlar"]
    assert [c[i]["onde"] for i in (0, 5, 6, 7)] == ["yok"] * 4


# ---------------------------------------------------------------- konum etiketi
@pytest.mark.parametrize("sira,n,beklenen", [(1, 20, "Şampiyonluk potasında"), (3, 20, "Şampiyonluk potasında"), (4, 20, "Avrupa potasında"), (6, 20, "Avrupa potasında"),
                                             (7, 20, "Orta sırada"), (15, 20, "Orta sırada"), (16, 20, "Kümeye yakın"), (17, 20, "Kümeye yakın"), (18, 20, "Küme düşme hattında"),
                                             (20, 20, "Küme düşme hattında"), (12, 18, "Orta sırada"), (14, 18, "Kümeye yakın"), (16, 18, "Küme düşme hattında")])
def test_konum_etiketi(sira, n, beklenen):
    assert konum(sira, n) == beklenen


# ---------------------------------------------------------------- puan tablosu
SATIRLAR = [(1, 2, 2, 0), (2, 3, 1, 1), (3, 1, 0, 0), (2, 1, 3, 3), (1, 3, 1, 0)]      # (ev, dep, ev golü, dep golü)


def test_puan_tablosu_genel_ev_dep_ve_siralama():
    t = puan_tablosu(SATIRLAR)
    assert t[1]["genel"] == {"O": 4, "G": 2, "B": 2, "M": 0, "A": 6, "Y": 3, "Av": 3, "P": 8, "sira": 1}
    assert t[1]["ic"]["O"] == 2 and t[1]["dis"]["O"] == 2 and t[1]["ic"]["P"] + t[1]["dis"]["P"] == t[1]["genel"]["P"]
    assert sorted(x["genel"]["sira"] for x in t.values()) == [1, 2, 3]


def test_puan_tablosu_esitlikte_averaj_sonra_atilan():
    t = puan_tablosu([(1, 2, 3, 0), (3, 4, 2, 0)])                # 1 ve 3: ikisi 3 puan, averaj 3 / 2
    assert t[1]["genel"]["sira"] == 1 and t[3]["genel"]["sira"] == 2
    t = puan_tablosu([(1, 2, 2, 1), (3, 4, 3, 2)])                # averaj eşit (1), atılan 3 > 2
    assert t[3]["genel"]["sira"] == 1 and t[1]["genel"]["sira"] == 2


def test_puan_tablosu_bos_girdi_bos_sozluk():
    assert puan_tablosu([]) == {}


# ---------------------------------------------------------------- maç satırı
def test_mac_satiri_takim_acisindan():
    from datetime import datetime
    adlar = {7: ("Rakip FK", 1234)}
    r = mac_satiri((datetime(2026, 12, 13), 5, 7, 6, 0), 5, adlar)
    assert r == {"t": "13.12", "y": "2026", "yer": "E", "rk": "Rakip FK", "rkId": 1234, "sk": "6-0", "s": "G"}
    r = mac_satiri((datetime(2026, 11, 28), 7, 5, 2, 2), 5, adlar)
    assert (r["yer"], r["sk"], r["s"]) == ("D", "2-2", "B")
    assert mac_satiri((datetime(2026, 11, 21), 7, 5, 3, 0), 5, adlar)["s"] == "M"


# ---------------------------------------------------------------- aralarındaki maç satırı
def test_h2h_satiri_ev_sahibi_gozunden():
    from datetime import datetime
    from app.services.spor_toto_karsilastirma import h2h_satiri
    adlar = {5: ("Aston Villa", 10252), 7: ("Leeds United", 8463)}
    r = h2h_satiri((datetime(2026, 2, 21), 5, 7, 1, 1), 5, adlar)
    assert r == {"t": "21.02.2026", "h": "Aston Villa", "hId": 10252, "a": "Leeds United", "aId": 8463, "gh": 1, "ga": 1, "evIcin": "B"}
    assert h2h_satiri((datetime(2025, 9, 1), 7, 5, 2, 0), 5, adlar)["evIcin"] == "M"      # bu maçın ev sahibi eski maçta deplasmandaydı
    assert h2h_satiri((datetime(2025, 9, 1), 7, 5, 0, 2), 5, adlar)["evIcin"] == "G"

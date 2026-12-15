"""Maç Odası kutuları: tek uç (/api/maclar/{id}/oda), her kutu bir üretici fonksiyon. Gol kutusu: ligde gol atma/yeme sırası ve toplam gol dağılımı."""
import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.routers import maclar as mr
from app.services import mac_kutulari as mk

client = TestClient(app)


def takim(kimlik, ad, oynanan, atilan, yenilen, g0, g1, g2, g3, g4p, ic=(0, 0, 0), dis=(0, 0, 0), kg=(0, 0, 0), ic_dag=None, dis_dag=None, gd=None):
    """g0..g4p: takımın maçlarında toplam 0/1/2/3/4+ gol olan maç sayısı."""
    assert g0 + g1 + g2 + g3 + g4p == oynanan
    ic_dag, dis_dag = ic_dag or {}, dis_dag or {}
    return {
        "takim_id": kimlik, "takim": ad, "oynanan": oynanan, "atilan": atilan, "yenilen": yenilen,
        "ust05": oynanan - g0, "ust15": g2 + g3 + g4p, "ust25": g3 + g4p, "ust35": g4p,
        "ic_oynanan": ic[0], "ic_atilan": ic[1], "ic_yenilen": ic[2], "dis_oynanan": dis[0], "dis_atilan": dis[1], "dis_yenilen": dis[2],
        "kg_var": kg[0], "ic_kg_var": kg[1], "dis_kg_var": kg[2],
        **{f"{on}{k}": v for on, d in (("ic_", ic_dag), ("dis_", dis_dag)) for k, v in d.items()},
        **({"gol_dagilimi": gd} if gd else {}),
    }


TABLO = [
    takim(1, "A", 10, 25, 8, 1, 2, 3, 2, 2, ic=(5, 14, 3), dis=(5, 11, 5), kg=(5, 3, 2),
         ic_dag={"ust05": 4, "ust15": 3, "ust25": 2, "ust35": 1}, dis_dag={"ust05": 5, "ust15": 3, "ust25": 2, "ust35": 1},
         gd={"atilan": {"tum": [2, 3, 3, 1, 1], "ic": [0, 2, 2, 1, 0], "dis": [2, 1, 1, 0, 1]}, "yenilen": {"tum": [4, 3, 2, 1, 0], "ic": [2, 2, 1, 0, 0], "dis": [2, 1, 1, 1, 0]}}),     # atma 2.5/maç, yeme 0.8/maç
    takim(2, "B", 10, 30, 12, 0, 1, 3, 3, 3, ic=(5, 16, 5), dis=(5, 14, 7)),    # atma 3.0, yeme 1.2
    takim(3, "C", 10, 15, 20, 2, 3, 2, 2, 1, ic=(5, 9, 10), dis=(5, 6, 10), kg=(4, 1, 3),
         ic_dag={"ust05": 5, "ust15": 3, "ust25": 1, "ust35": 0}, dis_dag={"ust05": 3, "ust15": 2, "ust25": 1, "ust35": 1}),    # atma 1.5, yeme 2.0
    takim(4, "D", 10, 20, 8, 1, 3, 3, 2, 1, ic=(5, 12, 4), dis=(5, 8, 4)),      # atma 2.0, yeme 0.8 (A ile eşit)
]


def kutular(beklenen="2,73", ev=1, dep=3, tablo=TABLO):
    return mk.gol_kutulari(tablo, ev, dep, beklenen, "Süper Lig")


def by_ad(liste, ad):
    return next(k for k in liste if k.get("ad") == ad)


def test_uc_ayri_kutu_beklenen_gol_sonra_ev_sonra_deplasman_takim_kutusu():
    k = kutular()
    assert [(x["tur"], x.get("ad")) for x in k] == [("beklenen_gol", None), ("takim_gol", "A"), ("takim_gol", "C")]
    assert (k[0]["baslik"], k[0]["beklenen"], k[0]["lig_ad"]) == ("Beklenen gol", "2,73", "Süper Lig")


def test_beklenen_gol_yoksa_beklenen_kutusu_yok_takim_kutulari_var():
    assert [x["tur"] for x in kutular(beklenen=None)] == ["takim_gol", "takim_gol"]


def test_takim_kutusunda_id_ad_ve_maç_sayisi():
    a = by_ad(kutular(), "A")
    assert (a["id"], a["ad"], a["mac"], a["lig_ad"]) == (1, "A", 10, "Süper Lig")


def test_gol_atma_metni_ligde_ve_evinde_sira_ve_mac_basi_ortalama():
    a = by_ad(kutular(), "A")["gol_atma"]                                   # ligde 2.; iç sahada 2.
    assert (a["baslik"], a["metin"], a["ort"]) == ("Gol atmada", "Bu sezon ligde 2., evinde 2.", "Maç başı ortalama gol 2,5")
    c = by_ad(kutular(), "C")["gol_atma"]                                   # deplasman: dış saha sırası
    assert (c["metin"], c["ort"]) == ("Bu sezon ligde 4., deplasmanda 4.", "Maç başı ortalama gol 1,5")


def test_gol_yeme_en_az_yiyen_1_ve_esitlikte_ayni_sira_metin_aciklar():
    a = by_ad(kutular(), "A")["gol_yeme"]
    assert a["baslik"] == "Gol yemede" and a["metin"].startswith("Bu sezon ligde 1.") and a["ort"] == "Maç başı ortalama yenen gol 0,8"
    assert by_ad(kutular(ev=4), "D")["gol_yeme"]["metin"].startswith("Bu sezon ligde 1.")     # A ile eşit: yarışma sırası
    assert "en az gol yiyen" in a["aciklama"]                                                 # 1 = en az yiyen notu


def test_gol_atma_aciklamasi_1_en_cok_atan():
    assert "en çok gol atan" in by_ad(kutular(), "A")["gol_atma"]["aciklama"]


def test_saha_sirasi_yoksa_metin_yalniz_ligde():
    t = [{**x, "ic_oynanan": 0} for x in TABLO]
    assert by_ad(kutular(tablo=t), "A")["gol_atma"]["metin"] == "Bu sezon ligde 2."


def test_dagilim_basligi_toplam_mac_ve_0_1_2_3_ve_3ten_fazla_varsayilan_tumu():
    a = by_ad(kutular(), "A")
    assert a["dagilim_baslik"] == "Bu sezon toplam 10 maçta"
    assert a["dagilim"] == [
        {"etiket": "0 gol", "adet": 1, "yuzde": 10}, {"etiket": "1 gol", "adet": 2, "yuzde": 20}, {"etiket": "2 gol", "adet": 3, "yuzde": 30},
        {"etiket": "3 gol", "adet": 2, "yuzde": 20}, {"etiket": "3'ten fazla", "adet": 2, "yuzde": 20},
    ]


def test_dagilim_kapsamlari_tumu_evinde_deplasmanda_her_takim_icin_hazir():
    a = by_ad(kutular(), "A")
    k = a["dagilimlar"]
    assert [(x["kapsam"], x["etiket"], x["okunus"]) for x in k] == [("tum", "Tüm", "Tümü"), ("ic", "Ev", "Evinde"), ("dis", "Dep", "Deplasmanda")]
    assert k[0]["baslik"] == "Bu sezon toplam 10 maçta" and k[0]["dagilim"] == a["dagilim"]
    ic = k[1]                                                    # ic: 5 maç; ust05=4, ust15=3, ust25=2, ust35=1
    assert ic["baslik"] == "Bu sezon evinde toplam 5 maçta" and ic["mac"] == 5
    assert [d["adet"] for d in ic["dagilim"]] == [1, 1, 1, 1, 1]
    dis = k[2]                                                   # dis: ust05=5 -> 0 gol 0 maç; 2, 1, 1, 1
    assert dis["baslik"] == "Bu sezon deplasmanda toplam 5 maçta"
    assert [d["adet"] for d in dis["dagilim"]] == [0, 2, 1, 1, 1]


def test_uc_dagilim_tablosu_atilan_yenilen_ve_toplam_gol_her_biri_tum_ev_dep_kapsamli():
    a = by_ad(kutular(), "A")
    t = a["dagilim_tablolari"]
    assert [(x["tur"], x["baslik"]) for x in t] == [("atilan", "Attığı gol"), ("yenilen", "Yediği gol"), ("toplam", "A maçlarında toplam gol")]
    atilan = t[0]["kapsamlar"]
    assert [(k["kapsam"], k["etiket"], k["okunus"]) for k in atilan] == [("tum", "Tüm", "Tümü"), ("ic", "Ev", "Evinde"), ("dis", "Dep", "Deplasmanda")]
    assert atilan[0]["baslik"] == "Bu sezon toplam 10 maçta" and [d["adet"] for d in atilan[0]["dagilim"]] == [2, 3, 3, 1, 1]
    assert atilan[1]["baslik"] == "Bu sezon evinde toplam 5 maçta" and [d["adet"] for d in atilan[1]["dagilim"]] == [0, 2, 2, 1, 0]
    assert [d["adet"] for d in t[1]["kapsamlar"][2]["dagilim"]] == [2, 1, 1, 1, 0]           # yediği, deplasmanda
    assert t[2]["kapsamlar"] == a["dagilimlar"]                                              # toplam gol: eski alanla aynı


def test_atilan_yenilen_etiketleri_0_1_2_3_ve_3ten_fazla():
    t = by_ad(kutular(), "A")["dagilim_tablolari"][0]["kapsamlar"][0]["dagilim"]
    assert [d["etiket"] for d in t] == ["0 gol", "1 gol", "2 gol", "3 gol", "3'ten fazla"]


def test_gol_dagilimi_yoksa_eski_yanit_yalniz_toplam_tablosu():
    t = [{k: v for k, v in x.items() if k != "gol_dagilimi"} for x in TABLO]
    assert [x["tur"] for x in by_ad(kutular(tablo=t), "A")["dagilim_tablolari"]] == ["toplam"]


def test_kapsam_maci_yoksa_o_kapsam_atilan_tablosunda_da_yok():
    t = [{**x, "ic_oynanan": 0} for x in TABLO]
    assert [k["kapsam"] for k in by_ad(kutular(tablo=t), "A")["dagilim_tablolari"][0]["kapsamlar"]] == ["tum", "dis"]


def test_dagilim_kapsam_maci_yoksa_o_kapsam_listede_yok():
    t = [{**x, "ic_oynanan": 0} for x in TABLO]
    assert [x["kapsam"] for x in by_ad(kutular(tablo=t), "A")["dagilimlar"]] == ["tum", "dis"]


def test_eski_yanit_ic_dis_ust05_yoksa_yalniz_tumu():
    t = [{k: v for k, v in x.items() if k not in ("ic_ust05", "dis_ust05")} for x in TABLO]
    assert [x["kapsam"] for x in by_ad(kutular(tablo=t), "A")["dagilimlar"]] == ["tum"]


def test_veri_yetersizse_bos_liste_takim_tabloda_yok_ust05_yok_oynamayan():
    assert mk.gol_kutulari(TABLO, 1, 99, "2,73", "L") == []
    eski = [{k: v for k, v in t.items() if k != "ust05"} for t in TABLO]
    assert mk.gol_kutulari(eski, 1, 3, "2,73", "L") == []
    assert mk.gol_kutulari([], 1, 3, "2,73", "L") == []
    assert mk.gol_kutulari([{**t, "oynanan": 0} for t in TABLO], 1, 3, "2,73", "L") == []


def test_gorus_kutusu_sade_yalniz_baslik_sonuc_dagilimi_en_olasi_skorlar_ve_dipnot():
    okuma = {"baslik": "B", "isaretler": ["i"], "dikkat": ["d"], "sonuc_dagilimi": [{"etiket": "A", "yuzde": 40}], "veri_saati": "09:00", "dipnot": "D",
             "kisaca": [{"baslik": "Gol", "metin": "m"}], "en_olasi_skorlar": [{"skor": "1-0", "yuzde": 19}, {"skor": "1-1", "yuzde": 14}],
             "sayilar": [{"etiket": "Beklenen gol", "deger": "2,73"}, {"etiket": "Karşılıklı gol", "deger": "%56"}, {"etiket": "2,5 üst", "deger": "%51"}]}
    k, tasinan = mk.gorus_kutusu(okuma)
    assert set(k) == {"tur", "baslik", "sonuc_dagilimi", "en_olasi_skorlar", "veri_saati", "dipnot"}      # öne çıkanlar, dikkat, kısaca, sayılar yok
    assert k["tur"] == "gorus" and k["en_olasi_skorlar"] == [{"skor": "1-0", "yuzde": 19}, {"skor": "1-1", "yuzde": 14}]
    assert tasinan == {"Beklenen gol": "2,73", "Karşılıklı gol": "%56"}            # sayılar kendi kutularına yine taşınır
    assert mk.gorus_kutusu(None) == (None, {})


def test_gorus_kutusu_eski_okumada_en_olasi_skorlar_yoksa_bos_liste():
    okuma = {"baslik": "B", "isaretler": [], "dikkat": [], "sonuc_dagilimi": [], "sayilar": [], "kisaca": [], "veri_saati": None, "dipnot": "D"}
    assert mk.gorus_kutusu(okuma)[0]["en_olasi_skorlar"] == []


def kg(beklenen="%56", ev=1, dep=3, tablo=TABLO):
    return mk.kg_kutusu(tablo, ev, dep, beklenen, "Süper Lig")


def test_kg_kutusu_baslik_beklenen_yuzde_ve_lig():
    k = kg()
    assert (k["tur"], k["baslik"], k["beklenen"], k["lig_ad"]) == ("kg", "Karşılıklı gol", "%56", "Süper Lig")


def test_kg_takim_satirlari_bu_sezon_adet_ve_mac_ev_icin_evinde_deplasman_icin_deplasmanda():
    ev, dep = kg()["takimlar"]
    assert (ev["id"], ev["ad"]) == (1, "A")
    assert ev["sezon"] == {"baslik": "Bu sezon KG var", "adet": 5, "mac": 10, "metin": "5/10", "yuzde": 50}
    assert ev["saha"] == {"baslik": "Evinde", "adet": 3, "mac": 5, "metin": "3/5", "yuzde": 60}
    assert (dep["ad"], dep["sezon"]["metin"], dep["saha"]["baslik"], dep["saha"]["metin"]) == ("C", "4/10", "Deplasmanda", "3/5")


def test_kg_beklenen_yoksa_beklenen_bos_kutu_yine_gelir():
    assert kg(beklenen=None)["beklenen"] is None


def test_kg_saha_maci_yoksa_saha_satiri_none():
    t = [{**x, "ic_oynanan": 0} for x in TABLO]
    assert kg(tablo=t)["takimlar"][0]["saha"] is None


def test_kg_veri_yetersizse_none():
    assert mk.kg_kutusu(TABLO, 1, 99, "%56", "L") is None
    assert mk.kg_kutusu([], 1, 3, "%56", "L") is None
    eski = [{k: v for k, v in t.items() if k != "kg_var"} for t in TABLO]
    assert mk.kg_kutusu(eski, 1, 3, "%56", "L") is None


# ---- uç ----
@pytest.fixture(autouse=True)
def onbellegi_temizle():
    mr._onbellek.clear()
    yield
    mr._onbellek.clear()


OKUMA = {"baslik": "B", "isaretler": ["i"], "dikkat": [], "sonuc_dagilimi": [{"etiket": "A", "yuzde": 40}], "sayilar": [{"etiket": "Beklenen gol", "deger": "2,73"}, {"etiket": "Karşılıklı gol", "deger": "%56"}], "kisaca": [], "veri_saati": None, "dipnot": "D"}
MAC = {"home_team_id": 1, "away_team_id": 3, "league_id": 71, "league": "Süper Lig", "parent_league_id": 71}


def kur(monkeypatch, okuma=OKUMA, mac=MAC, tablo=TABLO, okuma_hata=False, mac_hata=False, tablo_hata=False):
    cagri = {"okuma": 0, "mac": 0, "tablo": []}

    def sahte_okuma(mac_id):
        cagri["okuma"] += 1
        if okuma_hata:
            raise RuntimeError("x")
        return okuma

    def sahte_mac(mac_id):
        cagri["mac"] += 1
        if mac_hata:
            raise RuntimeError("x")
        return mac

    def sahte_tablo(lig_id):
        cagri["tablo"].append(lig_id)
        if tablo_hata:
            raise RuntimeError("x")
        return tablo

    monkeypatch.setattr(mr, "okuma_modeli_al", sahte_okuma)
    monkeypatch.setattr(mr, "mac_bilgisi_al", sahte_mac)
    monkeypatch.setattr(mr, "lig_takimlari_al", sahte_tablo)
    monkeypatch.setattr(mr, "lig_puan_durumu_al", lambda lig_id: [])        # varsayılan: puan durumu boş (veritabanına gidilmez)
    monkeypatch.setattr(mr, "skorjin_form", lambda mac_id: {"match_id": mac_id, "data_as_of": None, "bloklar": {}})      # varsayılan: form verisi yok (ağa gidilmez)
    return cagri


def analiz(j, anahtar):
    return next(a for a in j["analizler"] if a["anahtar"] == anahtar)


def test_gorus_ayri_alan_analizler_form_gol_korner_sirasiyla(monkeypatch):
    c = kur(monkeypatch)
    j = client.get("/api/maclar/42/oda").json()
    assert j["mac_id"] == 42 and j["gorus"]["tur"] == "gorus"
    assert "kutular" not in j                                                         # düz kutu listesi yok: görüş ve analizler ayrı
    assert [(a["anahtar"], a["baslik"], a["durum"]) for a in j["analizler"]] == [
        ("form", "Form analizi", "yakinda"), ("gol", "Gol analizi", "hazir"), ("korner", "Korner analizi", "yakinda"),
    ]
    assert [a["kisa"] for a in j["analizler"]] == ["Form", "Gol", "Korner"]                    # sekme çubuğunda kısa ad
    assert c["tablo"] == [71]


def test_gol_analizi_kutulari_beklenen_gol_iki_takim_ve_kg_sirasiyla(monkeypatch):
    kur(monkeypatch)
    g = analiz(client.get("/api/maclar/42/oda").json(), "gol")
    assert [k["tur"] for k in g["kutular"]] == ["beklenen_gol", "takim_gol", "takim_gol", "kg"]
    assert g["kutular"][0]["beklenen"] == "2,73" and [k["ad"] for k in g["kutular"][1:3]] == ["A", "C"]
    assert g["kutular"][3]["beklenen"] == "%56" and [t["sezon"]["metin"] for t in g["kutular"][3]["takimlar"]] == ["5/10", "4/10"]


def test_yakinda_analizlerin_kutulari_bos(monkeypatch):
    kur(monkeypatch)
    j = client.get("/api/maclar/42/oda").json()
    assert analiz(j, "form")["kutular"] == [] and analiz(j, "korner")["kutular"] == []


def test_gorus_yoksa_gorus_none_gol_analizi_beklenen_bos(monkeypatch):
    kur(monkeypatch, okuma_hata=True)
    j = client.get("/api/maclar/42/oda").json()
    assert j["gorus"] is None
    g = analiz(j, "gol")
    assert [k["tur"] for k in g["kutular"]] == ["takim_gol", "takim_gol", "kg"] and g["kutular"][2]["beklenen"] is None


def test_lig_tablosu_alinamazsa_analiz_listesi_bos_gorus_var(monkeypatch):
    kur(monkeypatch, tablo_hata=True)
    j = client.get("/api/maclar/42/oda").json()
    assert j["gorus"]["tur"] == "gorus" and j["analizler"] == []


def test_lig_listesi_yok_her_ligde_macin_kendi_lig_kimligiyle_tablo_istenir(monkeypatch):
    c = kur(monkeypatch, mac={**MAC, "league_id": 9999, "parent_league_id": 9999})
    j = client.get("/api/maclar/42/oda").json()
    assert c["tablo"] == [9999] and analiz(j, "gol")["durum"] == "hazir"


def test_takimlar_tabloda_yoksa_gol_analizi_yok_gorus_var(monkeypatch):
    kur(monkeypatch, tablo=[takim(7, "X", 4, 1, 1, 1, 1, 1, 1, 0)])
    j = client.get("/api/maclar/42/oda").json()
    assert j["analizler"] == [] and j["gorus"]["tur"] == "gorus"


def test_ana_lig_kimliginde_takim_yoksa_ust_lig_kimligi_denenir(monkeypatch):
    kur(monkeypatch)
    cagri = []

    def tablo_al(lig_id):
        cagri.append(lig_id)
        return TABLO if lig_id == 71 else []

    monkeypatch.setattr(mr, "lig_takimlari_al", tablo_al)
    monkeypatch.setattr(mr, "mac_bilgisi_al", lambda mac_id: {**MAC, "league_id": 111, "parent_league_id": 71})
    j = client.get("/api/maclar/42/oda").json()
    assert cagri == [111, 71] and analiz(j, "gol")["durum"] == "hazir"


def test_ligde_ve_turnuvada_cumlesi_lig_kimligine_gore(monkeypatch):
    kur(monkeypatch)

    def gol(j):
        return analiz(j, "gol")["kutular"][1]["gol_atma"]["metin"]

    assert gol(client.get("/api/maclar/42/oda").json()).startswith("Bu sezon ligde ")                                  # 71 Süper Lig
    mr._onbellek.clear()
    monkeypatch.setattr(mr, "mac_bilgisi_al", lambda mac_id: {**MAC, "league_id": 42, "parent_league_id": 42})           # Şampiyonlar Ligi
    assert gol(client.get("/api/maclar/42/oda").json()).startswith("Bu sezon turnuvada ")


def test_mac_bilgisi_yoksa_yalniz_gorus(monkeypatch):
    kur(monkeypatch, mac_hata=True)
    j = client.get("/api/maclar/42/oda").json()
    assert j["gorus"]["tur"] == "gorus" and j["analizler"] == []


def test_hicbir_sey_yoksa_bos_hata_degil(monkeypatch):
    kur(monkeypatch, okuma_hata=True, mac_hata=True)
    assert client.get("/api/maclar/42/oda").json() == {"mac_id": 42, "baslik": None, "gorus": None, "analizler": [], "kickoff": None, "uyari": None}


def test_analiz_listesi_saf_hicbiri_yoksa_bos_varsa_uc_giris():
    assert mk.analiz_listesi([], []) == []
    a = mk.analiz_listesi([{"tur": "kg"}], [{"tur": "takim_form"}])
    assert [(x["anahtar"], x["durum"]) for x in a] == [("form", "hazir"), ("gol", "hazir"), ("korner", "yakinda")]
    assert a[0]["kutular"] == [{"tur": "takim_form"}] and a[1]["kutular"] == [{"tur": "kg"}]
    b = mk.analiz_listesi([{"tur": "kg"}], [])
    assert [(x["anahtar"], x["durum"]) for x in b] == [("form", "yakinda"), ("gol", "hazir"), ("korner", "yakinda")]
    c = mk.analiz_listesi([], [{"tur": "takim_form"}])
    assert [(x["anahtar"], x["durum"]) for x in c] == [("form", "hazir"), ("korner", "yakinda")]           # gol verisi yok: gol sekmesi çıkmaz


def test_kaynaklar_onbellekli_ayni_mac_icin_ikinci_istekte_yeniden_sorulmaz(monkeypatch):
    sayac = {"okuma": 0}
    ham = {"match_id": 42, "data_as_of": None, "okuma": {"baslik": "B", "havasi": [], "kisaca": [], "oyuncu": None}}

    def sahte(mac_id):
        sayac["okuma"] += 1
        return ham

    monkeypatch.setattr(mr, "skorjin_okuma", sahte)
    assert mr.okuma_modeli_al(42) is not None and mr.okuma_modeli_al(42) is not None
    assert sayac["okuma"] == 1


def test_gecersiz_mac_kimligi_422(monkeypatch):
    kur(monkeypatch)
    assert client.get("/api/maclar/0/oda").status_code == 422


def test_lig_tablosu_dogrudan_cagrida_sezon_parametresi_none_gecilir_fastapi_query_nesnesi_sizmaz(monkeypatch):
    """lig_tablolari bir uç fonksiyonudur; doğrudan çağrılınca `season` varsayılanı Query nesnesi olur. Açıkça None geçilmeli (gerçek hata: gol kutusu hiç çıkmadı)."""
    gelen = {}

    def sahte(lig_id, season="VARSAYILAN"):
        gelen["season"] = season
        return {"takimlar": TABLO}

    import app.routers.standings as st
    monkeypatch.setattr(st, "lig_tablolari", sahte)
    assert mr.lig_takimlari_al(71) == TABLO
    assert gelen["season"] is None


# ---- maç başlığı: sıra ve puan ----
PUAN = [
    {"takim_id": 1, "takim": "A", "oynanan": 14, "puan": 35, "sira": 1},
    {"takim_id": 3, "takim": "C", "oynanan": 14, "puan": 20, "sira": 9},
]


def test_mac_basligi_ev_ve_deplasman_sira_ve_puan_hazir_cumleyle():
    b = mk.mac_basligi(PUAN, 1, 3)
    assert b["ev"] == {"id": 1, "sira": 1, "puan": 35, "metin": "1. sıra · 35 puan", "sira_metin": "1. sıra", "puan_metin": "35 puan"}
    assert b["dep"] == {"id": 3, "sira": 9, "puan": 20, "metin": "9. sıra · 20 puan", "sira_metin": "9. sıra", "puan_metin": "20 puan"}


def test_mac_basligi_takim_tabloda_yoksa_none():
    assert mk.mac_basligi(PUAN, 1, 99) is None
    assert mk.mac_basligi([], 1, 3) is None
    assert mk.mac_basligi([{"takim_id": 1, "puan": 3}, {"takim_id": 3, "puan": 1}], 1, 3) is None       # sira alanı yoksa


def test_uc_baslik_alani_doner_sira_puan(monkeypatch):
    kur(monkeypatch)
    monkeypatch.setattr(mr, "lig_puan_durumu_al", lambda lig_id: PUAN)
    j = client.get("/api/maclar/42/oda").json()
    assert j["baslik"]["ev"]["metin"] == "1. sıra · 35 puan" and j["baslik"]["dep"]["metin"] == "9. sıra · 20 puan"
    assert j["gorus"]["tur"] == "gorus" and [k["tur"] for k in analiz(j, "gol")["kutular"]][0] == "beklenen_gol"


def test_puan_durumu_hata_verirse_baslik_none_kutular_yine_gelir(monkeypatch):
    kur(monkeypatch)

    def patla(lig_id):
        raise RuntimeError("x")

    monkeypatch.setattr(mr, "lig_puan_durumu_al", patla)
    j = client.get("/api/maclar/42/oda").json()
    assert j["baslik"] is None and j["gorus"]["tur"] == "gorus" and analiz(j, "gol")["kutular"]


def test_lig_tabloli_degilse_baslik_none(monkeypatch):
    kur(monkeypatch, mac={**MAC, "league_id": 9999, "parent_league_id": 9999})
    assert client.get("/api/maclar/42/oda").json()["baslik"] is None


# ---- form analizi ----
def mac_(skor, rakip, saha, tarih):
    return {"score": skor, "opponent": rakip, "venue": saha, "date": tarih}


FORM_BLOKLAR = {
    "form_strip": {"type": "form_strip", "alt": "x", "teams": [
        {"name": "Ev Takım", "results": ["G", "B", "M", "G", "G"], "venue": "all", "matches": [
            mac_("2-1", "A", "H", "2026-11-01"), mac_("0-0", "B", "A", "2026-11-08"), mac_("1-2", "C", "H", "2026-11-15"), mac_("3-0", "D", "A", "2026-11-22"), mac_("2-0", "E", "H", "2026-11-29")]},
        {"name": "Dep Takım", "results": ["M", "M", "B", "G", "B"], "venue": "all", "matches": [
            mac_("0-1", "F", "A", "2026-11-01"), mac_("1-3", "G", "H", "2026-11-08"), mac_("1-1", "H", "A", "2026-11-15"), mac_("2-0", "I", "H", "2026-11-22"), mac_("0-0", "J", "A", "2026-11-29")]},
        {"name": "Ev Takım", "results": ["G", "M", "G"], "venue": "home", "matches": [mac_("2-1", "A", "H", "2026-11-01"), mac_("1-2", "C", "H", "2026-11-15"), mac_("2-0", "E", "H", "2026-11-29")]},
        {"name": "Dep Takım", "results": ["M", "B", "B"], "venue": "away", "matches": [mac_("0-1", "F", "A", "2026-11-01"), mac_("1-1", "H", "A", "2026-11-15"), mac_("0-0", "J", "A", "2026-11-29")]},
    ]},
    "scale": {"type": "scale", "alt": "x", "min": 0, "max": 3, "band_edges": [1, 2], "sections": [
        {"scope": "all", "title": "Genel", "league_avg": 1.43, "rows": [
            {"name": "Ev Takım", "venue": "all", "value": 1.64, "played": 14, "points": 23}, {"name": "Dep Takım", "venue": "all", "value": 1.29, "played": 14, "points": 18}]},
        {"scope": "venue", "title": "Saha", "league_avg": 1.43, "rows": [
            {"name": "Ev Takım", "venue": "home", "value": 2.17, "played": 6, "points": 13}, {"name": "Dep Takım", "venue": "away", "value": 0.86, "played": 7, "points": 6}]},
    ]},
    "trend": {"type": "trend", "window": 5, "rows": [
        {"label": "Maç başı puan", "name": "Ev Takım", "recent": 2.2, "previous": 1.4, "change_pct": 57.1, "band": "belirgin_iyilesme"},
        {"label": "Maç başı puan", "name": "Dep Takım", "recent": 0.8, "previous": 1.6, "change_pct": -50.0, "band": "belirgin_kotulesme"},
    ]},
}


def form(bloklar=FORM_BLOKLAR, ev=1, dep=3):
    return mk.form_kutulari(bloklar, ev, dep)


def test_form_iki_takim_kutusu_ev_sonra_deplasman_id_ve_ad():
    k = form()
    assert [(x["tur"], x["id"], x["ad"]) for x in k] == [("takim_form", 1, "Ev Takım"), ("takim_form", 3, "Dep Takım")]


def test_skorjin_yedegi_son_maclar_tum_ve_takimin_kendi_sahasi_ev_sahibi_icin_ev_deplasman_icin_dep():
    """Veritabanı satırı yoksa Skorjin form şeridi kullanılır (takım kimlikleri olmadan): Tüm ve takımın kendi sahası."""
    ev, dep = form()
    assert [(x["kapsam"], x["etiket"], x["okunus"]) for x in ev["maclar"]["kapsamlar"]] == [("tum", "Tüm", "Tümü"), ("ic", "Ev", "Evinde")]
    assert [(x["kapsam"], x["etiket"], x["okunus"]) for x in dep["maclar"]["kapsamlar"]] == [("tum", "Tüm", "Tümü"), ("dis", "Dep", "Deplasmanda")]
    tum = ev["maclar"]["kapsamlar"][0]
    assert tum["baslik"] == "Son 5 maç"
    assert tum["maclar"][0] == {"sonuc": "G", "taraf": "ev", "ev": {"id": None, "ad": "Ev Takım", "gol": 2}, "dep": {"id": None, "ad": "E", "gol": 0}, "tarih": "29 Kas"}      # en yeni üstte (Skorjin eskiden yeniye verir)
    assert tum["maclar"][1] == {"sonuc": "G", "taraf": "dep", "ev": {"id": None, "ad": "D", "gol": 0}, "dep": {"id": None, "ad": "Ev Takım", "gol": 3}, "tarih": "22 Kas"}     # deplasman maçı: rakip solda, skor ev-dep sırasıyla
    assert ev["maclar"]["kapsamlar"][1]["baslik"] == "Son 3 evinde maç"
    assert dep["maclar"]["kapsamlar"][1]["baslik"] == "Son 3 deplasman maçı"


def satir(tarih, ev_id, dep_id, ev_ad, dep_ad, ev_gol, dep_gol):
    return {"tarih": tarih, "ev_id": ev_id, "dep_id": dep_id, "ev_ad": ev_ad, "dep_ad": dep_ad, "ev_gol": ev_gol, "dep_gol": dep_gol}


# Takım 1'in bitmiş maçları, EN YENİDEN eskiye: deplasman G, ev B, deplasman M, ev G, deplasman G, deplasman M, ev M.
SATIRLAR_1 = [
    satir("2026-12-01", 7, 1, "Y7", "Ev Takım", 0, 1), satir("2026-11-24", 1, 8, "Ev Takım", "Y8", 2, 2), satir("2026-11-17", 9, 1, "Y9", "Ev Takım", 3, 0),
    satir("2026-11-10", 1, 10, "Ev Takım", "Y10", 1, 0), satir("2026-11-03", 11, 1, "Y11", "Ev Takım", 1, 2), satir("2026-10-27", 12, 1, "Y12", "Ev Takım", 1, 0),
    satir("2026-10-20", 1, 13, "Ev Takım", "Y13", 0, 3),
]
SATIRLAR_3 = [satir("2026-12-02", 3, 21, "Dep Takım", "Z21", 1, 1), satir("2026-11-25", 22, 3, "Z22", "Dep Takım", 2, 0), satir("2026-11-18", 3, 23, "Dep Takım", "Z23", 0, 0)]


def form_db(bloklar=FORM_BLOKLAR):
    return mk.form_kutulari(bloklar, 1, 3, {1: SATIRLAR_1, 3: SATIRLAR_3})


def test_db_satirlarindan_her_iki_takim_icin_tum_ev_dep_uc_kapsam():
    ev, dep = form_db()
    for k in (ev, dep):
        assert [(x["kapsam"], x["etiket"], x["okunus"]) for x in k["maclar"]["kapsamlar"]][:1] == [("tum", "Tüm", "Tümü")]
    assert [x["kapsam"] for x in ev["maclar"]["kapsamlar"]] == ["tum", "ic", "dis"]                       # ev sahibi takımın da deplasman maçları var
    assert [x["kapsam"] for x in dep["maclar"]["kapsamlar"]] == ["tum", "ic", "dis"]
    assert [x["baslik"] for x in ev["maclar"]["kapsamlar"]] == ["Son 5 maç", "Son 3 evinde maç", "Son 4 deplasman maçı"]            # lig adı verilmediyse genel başlık


def test_db_satirlari_ev_dep_sirali_iki_takim_kimlikli_ve_en_yeni_ustte():
    tum = form_db()[0]["maclar"]["kapsamlar"][0]
    assert [m["sonuc"] for m in tum["maclar"]] == ["G", "B", "M", "G", "G"]
    ilk, ikinci = tum["maclar"][0], tum["maclar"][1]
    assert ilk == {"sonuc": "G", "taraf": "dep", "ev": {"id": 7, "ad": "Y7", "gol": 0}, "dep": {"id": 1, "ad": "Ev Takım", "gol": 1}, "tarih": "1 Ara"}          # deplasman maçı: ev sahibi solda
    assert ikinci == {"sonuc": "B", "taraf": "ev", "ev": {"id": 1, "ad": "Ev Takım", "gol": 2}, "dep": {"id": 8, "ad": "Y8", "gol": 2}, "tarih": "24 Kas"}


def test_db_ortalama_puan_ozet_ve_kapsam_sayilari():
    ev = form_db()[0]["maclar"]["kapsamlar"]
    assert (ev[0]["ortalama_puan"], ev[0]["ozet"], len(ev[0]["maclar"])) == ("2,0", "3 G · 1 B · 1 M", 5)                      # G,B,M,G,G = 10 / 5
    assert (ev[1]["ortalama_puan"], ev[1]["ozet"], len(ev[1]["maclar"])) == ("1,3", "1 G · 1 B · 1 M", 3)                      # ev maçları B,G,M = 4 / 3
    assert (ev[2]["ortalama_puan"], len(ev[2]["maclar"])) == ("1,5", 4)                                                         # deplasman G,M,G,M = 6 / 4


def test_db_satiri_az_olan_takimda_olan_kapsamlar_gelir_maci_olmayan_kapsam_yok():
    dep = form_db()[1]["maclar"]["kapsamlar"]
    assert [x["kapsam"] for x in dep] == ["tum", "ic", "dis"] and len(dep[0]["maclar"]) == 3
    yalniz_ev = [satir("2026-12-02", 3, 21, "Dep Takım", "Z21", 1, 1)]
    k = mk.form_kutulari(FORM_BLOKLAR, 1, 3, {1: SATIRLAR_1, 3: yalniz_ev})[1]["maclar"]["kapsamlar"]
    assert [x["kapsam"] for x in k] == ["tum", "ic"]


def test_db_satiri_bossa_ya_da_takimda_yoksa_skorjin_yedegine_duser():
    ev = mk.form_kutulari(FORM_BLOKLAR, 1, 3, {1: [], 3: SATIRLAR_3})[0]
    assert [x["kapsam"] for x in ev["maclar"]["kapsamlar"]] == ["tum", "ic"] and ev["maclar"]["kapsamlar"][0]["maclar"][0]["ev"]["id"] is None
    assert mk.form_kutulari(FORM_BLOKLAR, 1, 3, None)[0]["maclar"]["kapsamlar"][0]["maclar"][0]["ev"]["id"] is None


def test_db_satirlari_varsa_skorjin_formu_olmasa_da_kutu_gelir_sezon_gidisat_bos():
    k = mk.form_kutulari({}, 1, 3, {1: SATIRLAR_1, 3: SATIRLAR_3}, ["Ev Takım", "Dep Takım"])
    assert [x["ad"] for x in k] == ["Ev Takım", "Dep Takım"] and k[0]["sezon"] is None and k[0]["gidisat"] is None


def test_sezon_maç_basi_puan_iki_kutucuk_genel_ve_kendi_sahasi_lig_ortalamasi_yok():
    ev, dep = form()
    assert ev["sezon"] == {"satirlar": [
        {"etiket": "Sezon", "deger": "1,64", "alt": "maç başı puan"},
        {"etiket": "Evinde", "deger": "2,17", "alt": "maç başı puan · 6 maç"},
    ]}
    assert dep["sezon"]["satirlar"][1] == {"etiket": "Deplasmanda", "deger": "0,86", "alt": "maç başı puan · 7 maç"}
    assert "lig" not in str(ev["sezon"]).lower()


def test_sezon_yalniz_genel_ya_da_yalniz_saha_olursa_olan_kutucuk_gelir():
    yalniz_genel = {**FORM_BLOKLAR, "scale": {**FORM_BLOKLAR["scale"], "sections": [FORM_BLOKLAR["scale"]["sections"][0]]}}
    assert [x["etiket"] for x in form(yalniz_genel)[0]["sezon"]["satirlar"]] == ["Sezon"]
    yalniz_saha = {**FORM_BLOKLAR, "scale": {**FORM_BLOKLAR["scale"], "sections": [FORM_BLOKLAR["scale"]["sections"][1]]}}
    assert [x["etiket"] for x in form(yalniz_saha)[0]["sezon"]["satirlar"]] == ["Evinde"]


def test_gidisat_ok_ton_ve_hazir_cumle():
    ev, dep = form()
    assert ev["gidisat"] == {"baslik": "Gidişat", "etiket": "Belirgin iyileşme", "ok": "▲▲", "ton": "iyi", "metin": "Son 5 maçta maç başı 2,2 puan, önceki 5 maçta 1,4", "degisim": "%57"}
    assert (dep["gidisat"]["etiket"], dep["gidisat"]["ok"], dep["gidisat"]["ton"], dep["gidisat"]["degisim"]) == ("Belirgin kötüleşme", "▼▼", "kotu", "%50")


def test_gidisat_bandlari_ok_ve_ton_esleme():
    for band, ok, ton, ad in [("iyilesme", "▲", "iyi", "İyileşme"), ("degismedi", "＝", "notr", "Değişmedi"), ("kotulesme", "▼", "kotu", "Kötüleşme")]:
        b = {**FORM_BLOKLAR, "trend": {**FORM_BLOKLAR["trend"], "rows": [{**FORM_BLOKLAR["trend"]["rows"][0], "band": band}, FORM_BLOKLAR["trend"]["rows"][1]]}}
        g = form(b)[0]["gidisat"]
        assert (g["ok"], g["ton"], g["etiket"]) == (ok, ton, ad)


def test_gidisat_yoksa_ya_da_hesaplanamadiysa_gidisat_none_kutu_yine_gelir():
    b = {k: v for k, v in FORM_BLOKLAR.items() if k != "trend"}
    assert form(b)[0]["gidisat"] is None
    h = {**FORM_BLOKLAR, "trend": {**FORM_BLOKLAR["trend"], "rows": [{**FORM_BLOKLAR["trend"]["rows"][0], "band": "hesaplanamadi"}]}}
    assert form(h)[0]["gidisat"] is None


def test_sezon_yoksa_sezon_none_ev_dep_maci_yoksa_o_kapsam_yok():
    b = {k: v for k, v in FORM_BLOKLAR.items() if k != "scale"}
    assert form(b)[0]["sezon"] is None
    teams = [t for t in FORM_BLOKLAR["form_strip"]["teams"] if t["venue"] != "home"]
    k = form({**FORM_BLOKLAR, "form_strip": {**FORM_BLOKLAR["form_strip"], "teams": teams}})[0]["maclar"]["kapsamlar"]
    assert [x["kapsam"] for x in k] == ["tum"]                                         # ev maçı verisi yoksa yalnız Tüm


def test_form_seridi_yoksa_bos_liste():
    assert mk.form_kutulari({}, 1, 3) == []
    assert mk.form_kutulari({"scale": FORM_BLOKLAR["scale"]}, 1, 3) == []


def test_uc_form_analizi_hazir_form_kutulari_ve_skorjin_formu_bir_kez_sorulur(monkeypatch):
    c = kur(monkeypatch)
    sayac = {"n": 0}

    def sahte_form(mac_id):
        sayac["n"] += 1
        return {"match_id": mac_id, "data_as_of": None, "bloklar": FORM_BLOKLAR}

    monkeypatch.setattr(mr, "skorjin_form", sahte_form)
    j = client.get("/api/maclar/42/oda").json()
    f = analiz(j, "form")
    assert (f["durum"], f["kisa"]) == ("hazir", "Form") and [(k["tur"], k["ad"]) for k in f["kutular"]] == [("takim_form", "Ev Takım"), ("takim_form", "Dep Takım")]
    assert f["kutular"][0]["id"] == 1 and f["kutular"][1]["id"] == 3                  # takım kimlikleri maç bilgisinden
    client.get("/api/maclar/42/oda")
    assert sayac["n"] == 1                                                            # önbellekli


def test_skorjin_formu_alinamazsa_form_yakinda_gol_analizi_yine_gelir(monkeypatch):
    kur(monkeypatch)

    def patla(mac_id):
        raise RuntimeError("x")

    monkeypatch.setattr(mr, "skorjin_form", patla)
    j = client.get("/api/maclar/42/oda").json()
    assert analiz(j, "form")["durum"] == "yakinda" and analiz(j, "form")["kutular"] == []
    assert analiz(j, "gol")["durum"] == "hazir"


def test_form_analizi_takimlar_lig_tablosunda_olmasa_da_gelir(monkeypatch):
    kur(monkeypatch, mac={**MAC, "league_id": 9999, "parent_league_id": 9999}, tablo=[])          # tabloda takım yok: gol analizi yok, form var
    monkeypatch.setattr(mr, "skorjin_form", lambda mac_id: {"match_id": mac_id, "data_as_of": None, "bloklar": FORM_BLOKLAR})
    j = client.get("/api/maclar/42/oda").json()
    assert [(a["anahtar"], a["durum"]) for a in j["analizler"]] == [("form", "hazir"), ("korner", "yakinda")]      # gol analizi yok, form var


def test_uc_form_son_maclari_veritabanindan_alir_kimlikli_ve_onbellekli(monkeypatch):
    kur(monkeypatch, mac={**MAC, "kickoff": "2026-12-07T17:00:00.000Z"})
    cagri = []

    def sahte_sorgu(sql, params):
        cagri.append((params["t"], params["tarih"]))
        return SATIRLAR_1 if params["t"] == 1 else SATIRLAR_3

    monkeypatch.setattr(mr, "execute_query", sahte_sorgu)
    monkeypatch.setattr(mr, "skorjin_form", lambda mac_id: {"match_id": mac_id, "data_as_of": None, "bloklar": FORM_BLOKLAR})
    j = client.get("/api/maclar/42/oda").json()
    ev = analiz(j, "form")["kutular"][0]
    assert [k["kapsam"] for k in ev["maclar"]["kapsamlar"]] == ["tum", "ic", "dis"] and ev["maclar"]["kapsamlar"][0]["maclar"][0]["ev"]["id"] == 7
    assert sorted(c[0] for c in cagri) == [1, 3] and all(c[1].startswith("2026-12-07") for c in cagri)           # maç saatinden ÖNCEKİ maçlar
    client.get("/api/maclar/42/oda")
    assert len(cagri) == 2                                                                                         # önbellekli


def test_veritabani_hatasinda_form_skorjin_yedegiyle_gelir(monkeypatch):
    kur(monkeypatch, mac={**MAC, "kickoff": "2026-12-07T17:00:00.000Z"})

    def patla(takim_id, tarih, ligler):
        raise RuntimeError("db")

    monkeypatch.setattr(mr, "son_maclar_al", patla)
    monkeypatch.setattr(mr, "skorjin_form", lambda mac_id: {"match_id": mac_id, "data_as_of": None, "bloklar": FORM_BLOKLAR})
    f = analiz(client.get("/api/maclar/42/oda").json(), "form")
    assert f["durum"] == "hazir" and f["kutular"][0]["maclar"]["kapsamlar"][0]["maclar"][0]["ev"]["id"] is None


def test_veritabani_satirlari_form_bloklari_olmasa_da_form_kutusu_uretir(monkeypatch):
    kur(monkeypatch, mac={**MAC, "kickoff": "2026-12-07T17:00:00.000Z", "home_team": "Ev Takım", "away_team": "Dep Takım"})
    monkeypatch.setattr(mr, "son_maclar_al", lambda takim_id, tarih, ligler: SATIRLAR_1 if takim_id == 1 else SATIRLAR_3)

    def skorjin_yok(mac_id):
        raise RuntimeError("skorjin kapalı")

    monkeypatch.setattr(mr, "skorjin_form", skorjin_yok)
    f = analiz(client.get("/api/maclar/42/oda").json(), "form")
    assert f["durum"] == "hazir" and [k["ad"] for k in f["kutular"]] == ["Ev Takım", "Dep Takım"] and f["kutular"][0]["gidisat"] is None


def test_basliklarda_macin_lig_ya_da_turnuva_adi_gecer():
    k = mk.form_kutulari(FORM_BLOKLAR, 1, 3, {1: SATIRLAR_1, 3: SATIRLAR_3}, None, "Süper Lig")
    assert [x["baslik"] for x in k[0]["maclar"]["kapsamlar"]] == ["Son 5 Süper Lig maçı", "Son 3 Süper Lig ev maçı", "Son 4 Süper Lig deplasman maçı"]
    sk = mk.form_kutulari(FORM_BLOKLAR, 1, 3, None, None, "Şampiyonlar Ligi")
    assert [x["baslik"] for x in sk[0]["maclar"]["kapsamlar"]] == ["Son 5 Şampiyonlar Ligi maçı", "Son 3 Şampiyonlar Ligi ev maçı"]       # Skorjin yedeğinde de aynı


def test_uc_form_son_maclari_yalniz_macin_ligi_icin_sorgular(monkeypatch):
    kur(monkeypatch, mac={**MAC, "kickoff": "2026-12-07T17:00:00.000Z", "league": "Süper Lig", "league_id": 71, "parent_league_id": 71})
    sorgu = []

    def sahte_sorgu(sql, params):
        sorgu.append((sql, params))
        return SATIRLAR_1 if params["t"] == 1 else SATIRLAR_3

    monkeypatch.setattr(mr, "execute_query", sahte_sorgu)
    monkeypatch.setattr(mr, "skorjin_form", lambda mac_id: {"match_id": mac_id, "data_as_of": None, "bloklar": FORM_BLOKLAR})
    f = analiz(client.get("/api/maclar/42/oda").json(), "form")
    assert all("fotmob_league_id" in q[0] and q[1]["l1"] == 71 for q in sorgu)                               # yalnız bu ligin maçları
    assert f["kutular"][0]["maclar"]["kapsamlar"][0]["baslik"] == "Son 5 Süper Lig maçı"


def test_ana_ve_ust_lig_kimlikleri_ikisi_de_sorguya_girer(monkeypatch):
    kur(monkeypatch, mac={**MAC, "kickoff": "2026-12-07T17:00:00.000Z", "league_id": 111, "parent_league_id": 42})
    sorgu = []

    def sahte_sorgu(sql, params):
        sorgu.append(params)
        return SATIRLAR_1

    monkeypatch.setattr(mr, "execute_query", sahte_sorgu)
    monkeypatch.setattr(mr, "skorjin_form", lambda mac_id: {"match_id": mac_id, "data_as_of": None, "bloklar": FORM_BLOKLAR})
    client.get("/api/maclar/42/oda")
    assert all({q["l1"], q["l2"]} == {111, 42} for q in sorgu)


def test_lig_kimligi_yoksa_veritabani_sorgulanmaz_skorjin_yedegi_kullanilir(monkeypatch):
    kur(monkeypatch, mac={**MAC, "kickoff": "2026-12-07T17:00:00.000Z", "league_id": None, "parent_league_id": None})

    def sorgulanmamali(sql, params):
        raise AssertionError("lig kimliği yokken tüm yarışmaların maçı çekilmemeli")

    monkeypatch.setattr(mr, "execute_query", sorgulanmamali)
    monkeypatch.setattr(mr, "skorjin_form", lambda mac_id: {"match_id": mac_id, "data_as_of": None, "bloklar": FORM_BLOKLAR})
    f = analiz(client.get("/api/maclar/42/oda").json(), "form")
    assert f["durum"] == "hazir" and f["kutular"][0]["maclar"]["kapsamlar"][0]["maclar"][0]["ev"]["id"] is None


def test_form_ozeti_yapilandirilmis_uc_kutucuk_g_b_m_sifir_dahil():
    k = form_db()[0]["maclar"]["kapsamlar"]
    assert k[0]["sonuclar"] == [{"sonuc": "G", "ad": "galibiyet", "adet": 3}, {"sonuc": "B", "ad": "beraberlik", "adet": 1}, {"sonuc": "M", "ad": "mağlubiyet", "adet": 1}]
    sifir = mk.form_kutulari(FORM_BLOKLAR, 1, 3, {1: [satir("2026-12-01", 1, 7, "Ev Takım", "Y7", 2, 0), satir("2026-11-24", 8, 1, "Y8", "Ev Takım", 0, 1)], 3: SATIRLAR_3})[0]
    assert [(x["sonuc"], x["adet"]) for x in sifir["maclar"]["kapsamlar"][0]["sonuclar"]] == [("G", 2), ("B", 0), ("M", 0)]          # 0 olanlar da gelir
    assert k[0]["ozet"] == "3 G · 1 B · 1 M"                                                                                     # düz metin de durur (erişilebilirlik)


def test_form_skorjin_yedeginde_de_sonuclar_yapilandirilmis():
    k = form()[0]["maclar"]["kapsamlar"][0]
    assert [(x["sonuc"], x["adet"]) for x in k["sonuclar"]] == [("G", 3), ("B", 1), ("M", 1)]


def test_gol_dagilimi_satirlarinda_yuzde_hazir_gelir_istemci_hesaplamaz():
    d = by_ad(kutular(), "A")["dagilim_tablolari"][0]["kapsamlar"][0]
    assert d["mac"] == 10 and [(x["adet"], x["yuzde"]) for x in d["dagilim"]] == [(2, 20), (3, 30), (3, 30), (1, 10), (1, 10)]
    ic = by_ad(kutular(), "A")["dagilimlar"][1]
    assert all("yuzde" in x for x in ic["dagilim"]) and all("yuzde" in x for x in by_ad(kutular(), "A")["dagilimlar"][0]["dagilim"])


def test_form_maci_tarihi_turkce_kisa_metin_istanbul_saatiyle():
    tum = form_db()[0]["maclar"]["kapsamlar"][0]["maclar"]
    assert [m["tarih"] for m in tum] == ["1 Ara", "24 Kas", "17 Kas", "10 Kas", "3 Kas"]


def test_form_maci_tarihi_gece_yarisi_sinirinda_istanbul_gunune_gore():
    k = mk.form_kutulari(FORM_BLOKLAR, 1, 3, {1: [satir("2026-12-01 21:30:00", 1, 7, "Ev Takım", "Y7", 2, 0)], 3: SATIRLAR_3})[0]
    assert k["maclar"]["kapsamlar"][0]["maclar"][0]["tarih"] == "2 Ara"                       # UTC 21:30 = İstanbul 00:30, ertesi gün


def test_form_maci_tarihi_skorjin_yedeginde_de_var_ve_bilinmiyorsa_bos():
    tum = form()[0]["maclar"]["kapsamlar"][0]["maclar"]
    assert [m["tarih"] for m in tum] == ["29 Kas", "22 Kas", "15 Kas", "8 Kas", "1 Kas"]       # en yeni üstte
    bozuk = {**FORM_BLOKLAR, "form_strip": {**FORM_BLOKLAR["form_strip"], "teams": [{**t, "matches": [{**m, "date": None} for m in (t.get("matches") or [])]} for t in FORM_BLOKLAR["form_strip"]["teams"]]}}
    assert form(bozuk)[0]["maclar"]["kapsamlar"][0]["maclar"][0]["tarih"] is None


# ---- korner analizi ----
def kt(kimlik, ad, tum, ic, dis, alinan_ara, verilen_ara, toplam_ara, ust=(0, 0, 0)):
    """tum/ic/dis: (mac, alinan toplam, verilen toplam); *_ara: {tum, ic, dis: 5 aralık}; ust: (tum, ic, dis) üst 9,5 maç sayısı."""
    f = lambda k: {"mac": k[0], "alinan": k[1], "verilen": k[2]}
    return {
        "takim_id": kimlik, "takim": ad, "oynanan": tum[0],
        "korner_ozet": {"tum": f(tum), "ic": f(ic), "dis": f(dis)},
        "korner_dagilimi": {"alinan": alinan_ara, "verilen": verilen_ara, "toplam": toplam_ara},
        "korner_ust95_kapsam": {"tum": {"ust": ust[0], "mac": tum[0]}, "ic": {"ust": ust[1], "mac": ic[0]}, "dis": {"ust": ust[2], "mac": dis[0]}},
    }


ARA = lambda a, b, c: {"tum": a, "ic": b, "dis": c}
TABLO_K = [
    kt(1, "A", (10, 70, 40), (5, 40, 18), (5, 30, 22), ARA([0, 2, 3, 3, 2], [3, 4, 3, 0, 0], [1, 3, 3, 2, 1]), ARA([0, 1, 2, 2, 0], [1, 2, 2, 0, 0], [0, 2, 2, 1, 0]), ARA([1, 3, 4, 2, 0], [0, 2, 2, 1, 0], [1, 1, 2, 1, 0]), (6, 4, 2)),
    kt(2, "B", (10, 60, 50), (5, 35, 20), (5, 25, 30), ARA([1, 3, 3, 2, 1], [0, 2, 2, 1, 0], [1, 1, 1, 1, 1]), ARA([0, 2, 3, 3, 2], [0, 1, 2, 1, 1], [0, 1, 1, 2, 1]), ARA([2, 3, 3, 1, 1], [1, 1, 2, 0, 1], [1, 2, 1, 1, 0]), (4, 2, 2)),
    kt(3, "C", (10, 55, 65), (5, 30, 28), (5, 25, 37), ARA([2, 3, 2, 3, 0], [1, 2, 1, 1, 0], [1, 1, 1, 2, 0]), ARA([0, 1, 3, 3, 3], [0, 1, 2, 1, 1], [0, 0, 1, 2, 2]), ARA([0, 2, 3, 3, 2], [0, 1, 2, 1, 1], [0, 1, 1, 2, 1]), (8, 4, 4)),
    kt(4, "D", (10, 50, 45), (5, 30, 20), (5, 20, 25), ARA([2, 3, 3, 2, 0], [1, 2, 1, 1, 0], [1, 1, 2, 1, 0]), ARA([1, 3, 3, 3, 0], [1, 2, 1, 1, 0], [0, 1, 2, 2, 0]), ARA([1, 2, 4, 2, 1], [0, 1, 3, 1, 0], [1, 1, 1, 1, 1]), (5, 3, 2)),
]


def korner(beklenen="9,3", ev=1, dep=3, tablo=TABLO_K, **kw):
    return mk.korner_kutulari(tablo, ev, dep, beklenen, "Süper Lig", **kw)


def test_korner_kutulari_sirasi_beklenen_iki_takim_ve_ust():
    k = korner()
    assert [(x["tur"], x.get("ad")) for x in k] == [("beklenen_korner", None), ("takim_korner", "A"), ("takim_korner", "C"), ("korner_ust", None)]
    assert (k[0]["baslik"], k[0]["beklenen"]) == ("Beklenen korner", "9,3")


def test_korner_beklenen_yoksa_o_kutu_yok_ust_kutusu_yine_var():
    assert [x["tur"] for x in korner(beklenen=None)] == ["takim_korner", "takim_korner", "korner_ust"]


def test_korner_alma_ve_verme_siralari_ve_cumleleri():
    a = by_ad(korner(), "A")
    assert a["atma"]["baslik"] == "Korner almada" and a["yeme"]["baslik"] == "Korner vermede"
    assert a["atma"]["metin"] == "Bu sezon ligde 1., evinde 1." and a["atma"]["ort"] == "Maç başı ortalama korner 7,0"       # alınan: A 70/10=7.0 en çok; ev: 40/5 = 8.0 en çok
    assert a["yeme"]["ort"] == "Maç başı verilen korner 4,0" and a["yeme"]["metin"].startswith("Bu sezon ligde 1.")           # verilen: A 40/10 = 4.0 en az
    assert "en çok korner alan" in a["atma"]["aciklama"] and "en az korner veren" in a["yeme"]["aciklama"]
    c = by_ad(korner(), "C")
    assert c["atma"]["metin"] == "Bu sezon ligde 3., deplasmanda 2." and c["yeme"]["metin"].startswith("Bu sezon ligde 4.")   # dış sahada C ve B 5,0 eşit: ikisi de 2.; C verilen 6,5 en çok yiyen: 4.


def test_korner_turnuvada_cumlesi():
    a = by_ad(korner(turnuva=True), "A")
    assert a["atma"]["metin"].startswith("Bu sezon turnuvada 1.") and "turnuvada en çok korner alan" in a["atma"]["aciklama"]


def test_korner_uc_dagilim_tablosu_aldigi_verdigi_toplam_tum_ev_dep_yuzdeli():
    t = by_ad(korner(), "A")["dagilim_tablolari"]
    assert [(x["tur"], x["baslik"]) for x in t] == [("alinan", "Aldığı korner"), ("verilen", "Verdiği korner"), ("toplam", "A maçlarında toplam korner")]
    tum = t[0]["kapsamlar"][0]
    assert (tum["kapsam"], tum["baslik"], tum["mac"]) == ("tum", "Bu sezon toplam 10 maçta", 10)
    assert [(d["etiket"], d["adet"], d["yuzde"]) for d in tum["dagilim"]] == [("3 ve altı", 0, 0), ("4-5", 2, 20), ("6-7", 3, 30), ("8-9", 3, 30), ("10 ve üstü", 2, 20)]
    assert [k["kapsam"] for k in t[0]["kapsamlar"]] == ["tum", "ic", "dis"] and t[0]["kapsamlar"][1]["baslik"] == "Bu sezon evinde toplam 5 maçta"
    assert [d["etiket"] for d in t[2]["kapsamlar"][0]["dagilim"]] == ["7 ve altı", "8-9", "10-11", "12-13", "14 ve üstü"]


def test_korner_ust_kutusu_x_y_sezon_ve_kendi_sahasi():
    k = korner()[-1]
    assert (k["tur"], k["baslik"]) == ("korner_ust", "9,5 üst korner")
    ev, dep = k["takimlar"]
    assert ev["sezon"] == {"baslik": "Bu sezon 9,5 üst", "adet": 6, "mac": 10, "metin": "6/10", "yuzde": 60}
    assert ev["saha"] == {"baslik": "Evinde", "adet": 4, "mac": 5, "metin": "4/5", "yuzde": 80}
    assert dep["saha"]["baslik"] == "Deplasmanda" and dep["saha"]["metin"] == "4/5"


def test_korner_verisi_yetersizse_bos_liste():
    assert mk.korner_kutulari([], 1, 3, "9,3", "L") == []
    assert mk.korner_kutulari(TABLO_K, 1, 99, "9,3", "L") == []
    az = [{**t, "korner_ozet": {**t["korner_ozet"], "tum": {**t["korner_ozet"]["tum"], "mac": 2}}} if t["takim_id"] == 1 else t for t in TABLO_K]
    assert mk.korner_kutulari(az, 1, 3, "9,3", "L") == []                                          # bir takımın en az 3 korner verili maçı olmalı
    eski = [{k: v for k, v in t.items() if k != "korner_ozet"} for t in TABLO_K]
    assert mk.korner_kutulari(eski, 1, 3, "9,3", "L") == []


def test_analiz_listesi_korner_hazir_ve_kisa_ad():
    a = mk.analiz_listesi([{"tur": "kg"}], [{"tur": "takim_form"}], [{"tur": "korner_ust"}])
    kor = next(x for x in a if x["anahtar"] == "korner")
    assert (kor["durum"], kor["kisa"], kor["kutular"]) == ("hazir", "Korner", [{"tur": "korner_ust"}])
    yok = next(x for x in mk.analiz_listesi([{"tur": "kg"}], [{"tur": "takim_form"}], []) if x["anahtar"] == "korner")
    assert yok["durum"] == "yakinda"


def test_uc_korner_analizi_hazir_beklenen_korner_skorjinden_ve_gol_tablosu_korner_yoksa_yakinda(monkeypatch):
    c = kur(monkeypatch, tablo=TABLO_K, okuma={**OKUMA, "sayilar": [{"etiket": "Beklenen gol", "deger": "2,73"}, {"etiket": "Beklenen korner", "deger": "9,3"}]})
    j = client.get("/api/maclar/42/oda").json()
    k = analiz(j, "korner")
    assert (k["durum"], k["kisa"]) == ("hazir", "Korner") and [x["tur"] for x in k["kutular"]] == ["beklenen_korner", "takim_korner", "takim_korner", "korner_ust"]
    assert k["kutular"][0]["beklenen"] == "9,3" and [x["ad"] for x in k["kutular"][1:3]] == ["A", "C"]
    assert c["tablo"] == [71]                                                          # gol ve korner aynı tabloyu kullanır: ek istek yok
    mr._onbellek.clear()
    kur(monkeypatch)                                                                   # korner sayaçları olmayan tablo
    assert analiz(client.get("/api/maclar/42/oda").json(), "korner")["durum"] == "yakinda"


def test_korner_beklenen_sayisi_gorus_kutusundan_cikarilir_gol_ve_kg_gibi():
    okuma = {"baslik": "B", "isaretler": [], "dikkat": [], "sonuc_dagilimi": [], "kisaca": [], "veri_saati": None, "dipnot": "D", "en_olasi_skorlar": [],
             "sayilar": [{"etiket": "Beklenen korner", "deger": "9,3"}, {"etiket": "2,5 üst", "deger": "%51"}]}
    k, tasinan = mk.gorus_kutusu(okuma)
    assert tasinan == {"Beklenen korner": "9,3"} and "sayilar" not in k


def test_gorus_kutusunda_gosterilecek_icerik_yoksa_kutu_yok_ama_tasinan_sayilar_gelir():
    """Sade kutu yalnız başlık, sonuç dağılımı ve en olası skorları gösterir; üçü de yoksa (ör. Skorjin yalnız etiket/kısaca verdi) boş kart çıkmaz."""
    bos = {"baslik": None, "isaretler": ["Duran top etkili"], "dikkat": [], "sonuc_dagilimi": [], "en_olasi_skorlar": [], "kisaca": [{"baslik": "x", "metin": "y"}], "veri_saati": None,
           "dipnot": "D", "sayilar": [{"etiket": "Beklenen gol", "deger": "2,73"}]}
    kutu, tasinan = mk.gorus_kutusu(bos)
    assert kutu is None and tasinan == {"Beklenen gol": "2,73"}
    for alan, deger in (("baslik", "Önde."), ("sonuc_dagilimi", [{"etiket": "A", "yuzde": 40}]), ("en_olasi_skorlar", [{"skor": "1-0", "yuzde": 19}])):
        assert mk.gorus_kutusu({**bos, alan: deger})[0]["tur"] == "gorus"                        # üçünden biri varsa kutu gelir


def test_uc_bos_gorus_kutusu_yerine_gorus_none_analizler_yine_gelir(monkeypatch):
    kur(monkeypatch, okuma={**OKUMA, "baslik": None, "sonuc_dagilimi": [], "en_olasi_skorlar": [], "isaretler": ["i"]})
    j = client.get("/api/maclar/42/oda").json()
    assert j["gorus"] is None and analiz(j, "gol")["durum"] == "hazir"


def test_kg_model_yuzdesi_2_bundesligada_gizlenir_diger_liglerde_kalir():
    """Geri test: 2. Bundesliga (FotMob 146) KG'de model sabit orandan kötü (+0,017 ± 0,006); Serie B (86) fark yok."""
    assert mk.kg_beklenen(146, "%56") is None
    assert mk.kg_beklenen(86, "%56") == "%56"
    assert mk.kg_beklenen(71, "%56") == "%56"
    assert mk.kg_beklenen(146, None) is None


def test_kg_kutusu_beklenensiz_takim_sayilari_yine_gelir():
    k = kg(beklenen=None)
    assert k["beklenen"] is None and len(k["takimlar"]) == 2


# ---- maç başladı uyarısı: etiket istek anında hesaplanır, önbelleğe gömülmez ----
from datetime import datetime, timedelta, timezone  # noqa: E402


def test_baslamis_mac_uyarisi_kickoff_gecince_yazar_oncesinde_yok():
    simdi = datetime(2026, 12, 8, 18, 0, tzinfo=timezone.utc)
    assert mk.baslamis_uyarisi("2026-12-08T17:59:59Z", simdi) == "Maç başladı. Görüş ve analizler maç öncesi okumadır."
    assert mk.baslamis_uyarisi("2026-12-08T18:00:00Z", simdi) == "Maç başladı. Görüş ve analizler maç öncesi okumadır."
    assert mk.baslamis_uyarisi("2026-12-08T18:00:01Z", simdi) is None
    assert mk.baslamis_uyarisi(None, simdi) is None and mk.baslamis_uyarisi("bozuk", simdi) is None


def test_oda_yaniti_baslamis_macta_uyari_tasir_ve_onbellekten_gelse_de_guncel(monkeypatch):
    kur(monkeypatch, mac={**MAC, "kickoff": "2026-12-08T18:00:00Z"})
    ilk = datetime(2026, 12, 8, 17, 0, tzinfo=timezone.utc)
    sonra = ilk + timedelta(hours=2)
    zaman = {"t": ilk}
    monkeypatch.setattr(mr, "simdi", lambda: zaman["t"])
    j1 = client.get("/api/maclar/42/oda").json()
    zaman["t"] = sonra                                                                                       # aynı yanıt önbellekte; maç başlamış
    j2 = client.get("/api/maclar/42/oda").json()
    assert j1["uyari"] is None and j2["uyari"] == "Maç başladı. Görüş ve analizler maç öncesi okumadır."
    assert j2["gorus"] == j1["gorus"] and j2["kickoff"] == "2026-12-08T18:00:00Z"


def test_lig_adi_tr_kaynak_ingilizce_adlari_turkceye_cevirir_bilinmeyeni_korur():
    assert [mk.lig_adi_tr(x) for x in ("Conference League", "UEFA Europa Conference League", "UEFA Champions League", "Europa League", "UEFA Nations League",
                                       "Premier League", "Süper Lig", "Serie A", "Eredivisie", None, "")] == \
        ["Konferans Ligi", "Konferans Ligi", "Şampiyonlar Ligi", "Avrupa Ligi", "UEFA Uluslar Ligi", "Premier Lig", "Süper Lig", "Serie A", "Eredivisie", None, None]


def test_oda_cevabinda_lig_adi_turkce_form_basligi_ve_gol_kutusu(monkeypatch):
    kur(monkeypatch, mac={**MAC, "kickoff": "2026-12-07T17:00:00.000Z", "league": "Conference League", "home_team": "Ev Takım", "away_team": "Dep Takım"})
    monkeypatch.setattr(mr, "son_maclar_al", lambda takim_id, tarih, ligler: SATIRLAR_1 if takim_id == 1 else SATIRLAR_3)
    monkeypatch.setattr(mr, "skorjin_form", lambda mac_id: {"match_id": mac_id, "data_as_of": None, "bloklar": FORM_BLOKLAR})
    j = client.get("/api/maclar/42/oda").json()
    form = analiz(j, "form")
    assert form["kutular"][0]["maclar"]["kapsamlar"][0]["baslik"] == "Son 5 Konferans Ligi maçı"
    assert "Conference" not in str(j)                                                                  # cevabın hiçbir yerinde İngilizce lig adı kalmaz

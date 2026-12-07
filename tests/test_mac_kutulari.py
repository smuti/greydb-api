"""Maç Odası kutuları: tek uç (/api/maclar/{id}/oda), her kutu bir üretici fonksiyon. Gol kutusu: ligde gol atma/yeme sırası ve toplam gol dağılımı."""
import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.routers import maclar as mr
from app.services import mac_kutulari as mk

client = TestClient(app)


def takim(kimlik, ad, oynanan, atilan, yenilen, g0, g1, g2, g3, g4p, ic=(0, 0, 0), dis=(0, 0, 0)):
    """g0..g4p: takımın maçlarında toplam 0/1/2/3/4+ gol olan maç sayısı."""
    assert g0 + g1 + g2 + g3 + g4p == oynanan
    return {
        "takim_id": kimlik, "takim": ad, "oynanan": oynanan, "atilan": atilan, "yenilen": yenilen,
        "ust05": oynanan - g0, "ust15": g2 + g3 + g4p, "ust25": g3 + g4p, "ust35": g4p,
        "ic_oynanan": ic[0], "ic_atilan": ic[1], "ic_yenilen": ic[2], "dis_oynanan": dis[0], "dis_atilan": dis[1], "dis_yenilen": dis[2],
    }


TABLO = [
    takim(1, "A", 10, 25, 8, 1, 2, 3, 2, 2, ic=(5, 14, 3), dis=(5, 11, 5)),     # atma 2.5/maç, yeme 0.8/maç
    takim(2, "B", 10, 30, 12, 0, 1, 3, 3, 3, ic=(5, 16, 5), dis=(5, 14, 7)),    # atma 3.0, yeme 1.2
    takim(3, "C", 10, 15, 20, 2, 3, 2, 2, 1, ic=(5, 9, 10), dis=(5, 6, 10)),    # atma 1.5, yeme 2.0
    takim(4, "D", 10, 20, 8, 1, 3, 3, 2, 1, ic=(5, 12, 4), dis=(5, 8, 4)),      # atma 2.0, yeme 0.8 (A ile eşit)
]


def test_siralama_atmada_en_cok_atan_1_yemede_en_az_yiyen_1_esitlikte_ayni_sira():
    k = mk.gol_kutusu(TABLO, 1, 3, "2,73", "Süper Lig")
    ev, dep = k["takimlar"]
    assert (ev["ad"], ev["gol_atma"]["sira"], ev["gol_yeme"]["sira"]) == ("A", 2, 1)       # atma: B 3.0, A 2.5; yeme: A ve D 0.8 eşit 1.
    assert (dep["ad"], dep["gol_atma"]["sira"], dep["gol_yeme"]["sira"]) == ("C", 4, 4)
    d = mk.gol_kutusu(TABLO, 4, 3, "2,73", "Süper Lig")["takimlar"][0]
    assert d["gol_yeme"]["sira"] == 1                    # eşit orantı: yarışma sırası (1, 1, 3, 4)


def test_ev_sahibi_ic_saha_deplasman_dis_saha_sirasi_ayrica_verilir():
    ev, dep = mk.gol_kutusu(TABLO, 1, 3, "2,73", "Süper Lig")["takimlar"]
    assert ev["gol_atma"]["saha"] == {"ad": "iç saha", "sira": 2, "ort": 2.8}      # iç: B 3.2, A 2.8, D 2.4, C 1.8
    assert dep["gol_atma"]["saha"]["ad"] == "dış saha" and dep["gol_atma"]["saha"]["sira"] == 4
    assert ev["gol_yeme"]["saha"]["ad"] == "iç saha"


def test_ortalama_maç_basi_ve_toplam_ligdeki_takim_sayisi():
    ev = mk.gol_kutusu(TABLO, 1, 3, "2,73", "Süper Lig")["takimlar"][0]
    assert ev["gol_atma"]["ort"] == 2.5 and ev["gol_yeme"]["ort"] == 0.8 and ev["gol_atma"]["toplam_takim"] == 4


def test_toplam_gol_dagilimi_0_1_2_3_ve_3ten_fazla():
    ev = mk.gol_kutusu(TABLO, 1, 3, "2,73", "Süper Lig")["takimlar"][0]
    assert ev["mac"] == 10
    assert ev["dagilim"] == [
        {"etiket": "0 gol", "adet": 1}, {"etiket": "1 gol", "adet": 2}, {"etiket": "2 gol", "adet": 3},
        {"etiket": "3 gol", "adet": 2}, {"etiket": "3'ten fazla", "adet": 2},
    ]


def test_kutu_basligi_beklenen_gol_ve_lig_adi():
    k = mk.gol_kutusu(TABLO, 1, 3, "2,73", "Süper Lig")
    assert (k["tur"], k["baslik"], k["beklenen"], k["lig_ad"]) == ("gol", "Beklenen gol", "2,73", "Süper Lig")


def test_beklenen_gol_yoksa_kutu_yine_gelir_beklenen_bos():
    assert mk.gol_kutusu(TABLO, 1, 3, None, "Süper Lig")["beklenen"] is None


def test_veri_yetersizse_kutu_none_takim_tabloda_yok_ust05_yok_oynamayan():
    assert mk.gol_kutusu(TABLO, 1, 99, "2,73", "L") is None                          # deplasman takımı tabloda yok
    eski = [{k: v for k, v in t.items() if k != "ust05"} for t in TABLO]
    assert mk.gol_kutusu(eski, 1, 3, "2,73", "L") is None                            # eski sunucu yanıtı: ust05 yok
    assert mk.gol_kutusu([], 1, 3, "2,73", "L") is None
    bos = [{**t, "oynanan": 0} for t in TABLO]
    assert mk.gol_kutusu(bos, 1, 3, "2,73", "L") is None


def test_gorus_kutusu_beklenen_gol_sayisi_gol_kutusuna_tasinir_diger_sayilar_kalir():
    okuma = {"baslik": "B", "isaretler": [], "dikkat": [], "sonuc_dagilimi": [], "sayilar": [{"etiket": "Beklenen gol", "deger": "2,73"}, {"etiket": "Karşılıklı gol", "deger": "%56"}], "kisaca": [], "veri_saati": None, "dipnot": "D"}
    k, beklenen = mk.gorus_kutusu(okuma)
    assert k["tur"] == "gorus" and k["sayilar"] == [{"etiket": "Karşılıklı gol", "deger": "%56"}] and beklenen == "2,73"
    assert mk.gorus_kutusu(None) == (None, None)


# ---- uç ----
@pytest.fixture(autouse=True)
def onbellegi_temizle():
    mr._onbellek.clear()
    yield
    mr._onbellek.clear()


OKUMA = {"baslik": "B", "isaretler": ["i"], "dikkat": [], "sonuc_dagilimi": [{"etiket": "A", "yuzde": 40}], "sayilar": [{"etiket": "Beklenen gol", "deger": "2,73"}], "kisaca": [], "veri_saati": None, "dipnot": "D"}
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
    return cagri


def test_uc_kutulari_sirayla_doner_gorus_sonra_gol(monkeypatch):
    c = kur(monkeypatch)
    j = client.get("/api/maclar/42/oda").json()
    assert j["mac_id"] == 42 and [k["tur"] for k in j["kutular"]] == ["gorus", "gol"]
    assert j["kutular"][1]["beklenen"] == "2,73" and j["kutular"][1]["takimlar"][0]["ad"] == "A"
    assert c["tablo"] == [71]


def test_gorus_yoksa_yalniz_gol_kutusu_beklenen_bos(monkeypatch):
    kur(monkeypatch, okuma_hata=True)
    j = client.get("/api/maclar/42/oda").json()
    assert [k["tur"] for k in j["kutular"]] == ["gol"] and j["kutular"][0]["beklenen"] is None


def test_lig_tablosu_yoksa_ya_da_lig_tabloli_degilse_gol_kutusu_yok_gorus_var(monkeypatch):
    kur(monkeypatch, tablo_hata=True)
    assert [k["tur"] for k in client.get("/api/maclar/42/oda").json()["kutular"]] == ["gorus"]
    mr._onbellek.clear()
    c = kur(monkeypatch, mac={**MAC, "league_id": 9999, "parent_league_id": 9999})
    assert [k["tur"] for k in client.get("/api/maclar/42/oda").json()["kutular"]] == ["gorus"]
    assert c["tablo"] == []


def test_mac_bilgisi_yoksa_yalniz_gorus_kutusu(monkeypatch):
    kur(monkeypatch, mac_hata=True)
    assert [k["tur"] for k in client.get("/api/maclar/42/oda").json()["kutular"]] == ["gorus"]


def test_hicbir_kutu_yoksa_bos_liste_hata_degil(monkeypatch):
    kur(monkeypatch, okuma_hata=True, mac_hata=True)
    assert client.get("/api/maclar/42/oda").json() == {"mac_id": 42, "kutular": []}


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

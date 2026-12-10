"""Canlı maç ekranının yanıtı: matchforge /live verisinden nötr, doğrulanmış yapı (durum, olaylar, saha, yalnız gerçek istatistikler, veri kalitesi)
ve /api/maclar/{id}/canli ucu (kısa önbellek, bayat sunma, devre kesici, hata = no-store)."""
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.routers import maclar as mr
from app.services import canli_mac as cm

client = TestClient(app)
SIMDI = datetime(2026, 12, 10, 13, 0, tzinfo=timezone.utc)


def cift(e, d):
    return {"home": e, "away": d}


def ham(**o):
    d = {
        "match": {"home_team": "Galatasaray", "away_team": "Fenerbahçe", "home_team_id": 8637, "away_team_id": 8695, "league": "Süper Lig", "league_id": 71,
                  "kickoff": "2026-12-10T12:00:00.000Z", "minute": 67, "period": "2H", "score": {"home": 2, "away": 1}, "status": "live"},
        "stats": {"xg": cift(1.84, 0.92), "shots": cift(11, 6), "shots_on_target": cift(5, 3), "possession": cift(58, 42), "passes": cift(300, 250),
                  "corners": cift(6, 2), "big_chances": cift(3, 1), "fouls": cift(9, 12), "yellow_cards": cift(1, 2), "red_cards": cift(0, 0)},
        "zaman_cizgisi": [{"dk": 10, "ek": None, "takim": "ev", "tur": "gol", "oyuncu": "A", "asist": None, "skor": [1, 0]}],
        "saha": {"ev": {"formasyon": "4-2-3-1", "oyuncular": [{"ad": "K", "x": 50, "y": 5}]}, "dep": {"formasyon": "4-3-3", "oyuncular": []}},
    }
    for k, v in o.items():
        d[k] = {**d[k], **v} if isinstance(v, dict) and k in ("match",) else v
    return d


def test_normal_canli_mac_tam_veri():
    y = cm.hazirla(ham(), SIMDI)
    assert y["durum"] == "canli" and y["etiket"] == "67'" and y["veri_kalitesi"] == "tam"
    assert y["ev"] == {"id": 8637, "ad": "Galatasaray", "skor": 2} and y["dep"]["skor"] == 1
    assert [s["anahtar"] for s in y["istatistikler"]] == ["xg", "sut", "isabetli_sut", "net_firsat", "topla_oynama", "korner", "faul", "sari_kart"]
    assert next(s for s in y["istatistikler"] if s["anahtar"] == "xg") == {"anahtar": "xg", "etiket": "Beklenen gol (xG)", "ev": 1.84, "dep": 0.92}
    assert y["olaylar"][0]["tur"] == "gol" and y["saha"]["ev"]["formasyon"] == "4-2-3-1"


def test_kaynak_adi_hicbir_yerde_gecmez():
    import json
    assert "fotmob" not in json.dumps(cm.hazirla(ham(), SIMDI), ensure_ascii=False).lower()


def test_kaynakta_olmayan_sayilar_gizlenir_ama_veri_varken_gercek_sifir_kalir():
    st = {"xg": cift(0, 0), "shots": cift(4, 0), "shots_on_target": cift(0, 0), "possession": cift(50, 50), "passes": cift(0, 0),
          "corners": cift(0, 0), "big_chances": cift(0, 0), "fouls": cift(0, 0), "yellow_cards": cift(0, 0), "red_cards": cift(0, 0)}
    y = cm.hazirla(ham(stats=st), SIMDI)
    # veri var (şut 4-0): sayaçlarda 0-0 gerçektir ve kalır; xG, net fırsat (çoğu ligde kaynakta yok) ve varsayılan 50-50 topla oynama gizlenir
    assert [s["anahtar"] for s in y["istatistikler"]] == ["sut", "isabetli_sut", "korner", "faul", "sari_kart"]
    assert y["veri_kalitesi"] == "tam"


def test_hic_istatistik_yoksa_sinirli_veri_ve_bolum_bos():
    st = {k: cift(0, 0) for k in ("xg", "shots", "shots_on_target", "passes", "corners", "big_chances", "fouls", "yellow_cards", "red_cards")}
    st["possession"] = cift(50, 50)             # kaynak yokken verdiği varsayılan
    y = cm.hazirla(ham(stats=st), SIMDI)
    assert y["istatistikler"] == [] and y["veri_kalitesi"] == "sinirli"


def test_devre_arasi_ve_biten():
    d = cm.hazirla(ham(match={"status": "halftime", "minute": 45, "period": "HT"}), SIMDI)
    assert (d["durum"], d["etiket"]) == ("devre_arasi", "D.A.")
    b = cm.hazirla(ham(match={"status": "finished", "minute": 90, "period": "FT"}), SIMDI)
    assert (b["durum"], b["etiket"]) == ("biten", "MS")


def test_dakika_yoksa_etiket_canli():
    assert cm.hazirla(ham(match={"minute": 0}), SIMDI)["etiket"] == "CANLI"


def test_baslama_saati_gelmemis_bayat_canli_isareti_yaklasan_ve_veri_yok():
    y = cm.hazirla(ham(match={"kickoff": "2026-12-10T13:30:00.000Z", "minute": 0}), SIMDI)
    assert y["durum"] == "yaklasan" and y["veri_kalitesi"] == "yok" and y["olaylar"] == [] and y["istatistikler"] == []
    assert y["ev"]["skor"] is None and y["etiket"] == "16:30"


def test_dort_saatten_eski_hala_canli_gorunen_mac_biten():
    y = cm.hazirla(ham(match={"kickoff": "2026-12-10T08:00:00.000Z"}), SIMDI)
    assert y["durum"] == "biten" and y["etiket"] == "MS"


def test_bozuk_veri_istisna_firlatir():
    with pytest.raises(ValueError):
        cm.hazirla({"error": "Maç bulunamadı"}, SIMDI)
    with pytest.raises(ValueError):
        cm.hazirla({}, SIMDI)


# --- uç ---
@pytest.fixture(autouse=True)
def temizle():
    mr._onbellek.clear()
    yield
    mr._onbellek.clear()


def kur(monkeypatch, cevap=None, hata=False):
    cagrilar = []

    def sahte(mac_id):
        cagrilar.append(mac_id)
        if hata:
            raise RuntimeError("matchforge yok")
        return cevap if cevap is not None else ham()

    monkeypatch.setattr(mr, "canli_ham_al", sahte)
    monkeypatch.setattr(mr, "simdi", lambda: SIMDI)
    return cagrilar


def test_uc_yaniti_ve_onbellek_basligi(monkeypatch):
    c = kur(monkeypatch)
    r = client.get("/api/maclar/55/canli")
    assert r.status_code == 200 and r.json()["durum"] == "canli"
    assert r.headers["cache-control"] == mr.CANLI_BASLIK
    client.get("/api/maclar/55/canli")
    assert c == [55], "30 sn içinde ikinci istek kaynağa gitmez"


def test_uc_kaynak_hatasinda_503_no_store(monkeypatch):
    kur(monkeypatch, hata=True)
    r = client.get("/api/maclar/55/canli")
    assert r.status_code == 503 and r.headers["cache-control"] == "no-store"


def test_uc_gecersiz_mac_422():
    assert client.get("/api/maclar/0/canli").status_code == 422


# --- ilk yarı skoru (biten maçta başlıkta) ---
def test_biten_macta_ilk_yari_skoru_olaylardan():
    ol = [{"dk": 10, "ek": None, "takim": "ev", "tur": "gol", "skor": [1, 0]}, {"dk": 45, "ek": 2, "takim": "dep", "tur": "gol", "skor": [1, 1]},
          {"dk": 50, "ek": None, "takim": "ev", "tur": "gol", "skor": [2, 1]}]
    y = cm.hazirla(ham(match={"status": "finished", "period": "FT", "minute": 90}, zaman_cizgisi=ol), SIMDI)
    assert y["ilk_yari"] == [1, 1]


def test_ilk_yari_golsuzse_0_0_skor_bilinmiyorsa_yok_canlida_yok():
    assert cm.hazirla(ham(match={"status": "finished", "score": {"home": 0, "away": 0}}, zaman_cizgisi=[]), SIMDI)["ilk_yari"] == [0, 0]
    ol = [{"dk": 10, "ek": None, "takim": "ev", "tur": "gol", "skor": None}]
    assert cm.hazirla(ham(match={"status": "finished"}, zaman_cizgisi=ol), SIMDI)["ilk_yari"] is None
    assert cm.hazirla(ham(), SIMDI)["ilk_yari"] is None            # canlı maçta gösterilmez
    ikinci = [{"dk": 60, "ek": None, "takim": "ev", "tur": "gol", "skor": [1, 0]}]
    assert cm.hazirla(ham(match={"status": "finished", "score": {"home": 1, "away": 0}}, zaman_cizgisi=ikinci), SIMDI)["ilk_yari"] == [0, 0]


def test_ilk_yari_olay_verisi_eksikse_uydurulmaz():
    # 2-1 bitmiş ama kaynak hiç gol olayı vermemiş (küçük lig): "0-0" demek yanlış olur
    assert cm.hazirla(ham(match={"status": "finished"}, zaman_cizgisi=[]), SIMDI)["ilk_yari"] is None

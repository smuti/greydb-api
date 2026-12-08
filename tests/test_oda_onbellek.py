"""Maç Odası önbelleği: tam yanıt maça yakınlığa göre kısa süre sunucuda tutulur, eşzamanlı istekler tek hesaba bağlanır, eksik yanıt önbelleğe girmez
ve istemciler (Vercel kenarı, mobil, web) Cache-Control ile yönlendirilir. Okuma zaman aşımında arka planda ısıtılır."""
import threading
import time
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.routers import maclar as mr

client = TestClient(app)
SIMDI = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
HAM_OKUMA = {"match_id": 42, "data_as_of": None, "okuma": {"baslik": "A önde.", "havasi": [], "kisaca": [], "oyuncu": None, "bolumler": []}}
MAC = {"home_team_id": 1, "away_team_id": 3, "league_id": 71, "league": "Süper Lig", "parent_league_id": 71, "kickoff": "2026-12-12T15:00:00Z"}


@pytest.fixture(autouse=True)
def temizle():
    mr._onbellek.clear()
    mr._isinan.clear()
    yield
    mr._onbellek.clear()
    mr._isinan.clear()


def kur(monkeypatch, okuma_hata=False, bekle=0.0, mac=MAC):
    c = {"okuma": 0}

    def sahte_okuma(mac_id):
        c["okuma"] += 1
        time.sleep(bekle)
        if okuma_hata:
            raise RuntimeError("x")
        return None

    monkeypatch.setattr(mr, "okuma_modeli_al", sahte_okuma)
    monkeypatch.setattr(mr, "mac_bilgisi_al", lambda mac_id: mac)
    monkeypatch.setattr(mr, "lig_takimlari_al", lambda lig_id: [])
    monkeypatch.setattr(mr, "lig_puan_durumu_al", lambda lig_id: [])
    monkeypatch.setattr(mr, "skorjin_form", lambda mac_id: {"match_id": mac_id, "data_as_of": None, "bloklar": {}})
    monkeypatch.setattr(mr, "son_maclar_al", lambda *a: [])
    return c


def test_oda_omru_uzak_maclar_uzun_yakin_ve_oynanan_kisa():
    assert mr.oda_omru(SIMDI + timedelta(hours=30), SIMDI) == mr.ODA_UZAK_OMRU_SN
    assert mr.oda_omru(SIMDI + timedelta(hours=2), SIMDI) == mr.ODA_YAKIN_OMRU_SN
    assert mr.oda_omru(SIMDI - timedelta(hours=1), SIMDI) == mr.ODA_YAKIN_OMRU_SN       # oynanıyor
    assert mr.oda_omru(None, SIMDI) == mr.ODA_YAKIN_OMRU_SN                             # bilinmiyorsa kısa


def test_tam_yanit_ikinci_istekte_yeniden_hesaplanmaz_ve_kenar_onbellegine_izin_verir(monkeypatch):
    c = kur(monkeypatch)
    r1 = client.get("/api/maclar/42/oda")
    r2 = client.get("/api/maclar/42/oda")
    assert c["okuma"] == 1 and r1.json() == r2.json()
    cc = r1.headers["cache-control"]
    assert cc.startswith("public") and "s-maxage=" in cc and "stale-while-revalidate=" in cc


def test_eksik_yanit_onbellege_girmez_ve_no_store_gelir(monkeypatch):
    c = kur(monkeypatch, okuma_hata=True)
    r1 = client.get("/api/maclar/42/oda")
    r2 = client.get("/api/maclar/42/oda")
    assert r1.status_code == 200 and r1.headers["cache-control"] == "no-store"
    assert c["okuma"] == 2                                                              # ikinci istek yeniden dener


def test_esanli_istekler_tek_hesaba_baglanir(monkeypatch):
    c = kur(monkeypatch, bekle=0.2)
    sonuc = []
    ts = [threading.Thread(target=lambda: sonuc.append(mr.oda_al(42))) for _ in range(5)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert c["okuma"] == 1 and len(sonuc) == 5 and all(s[0] == sonuc[0][0] for s in sonuc)


def test_okuma_zaman_asiminda_arka_planda_isitilir_ve_hata_yine_firlar(monkeypatch):
    baslatilan = []
    monkeypatch.setattr(mr, "_arka_planda", lambda mac_id: baslatilan.append(mac_id))
    def zaman_asimi(mac_id):
        raise httpx.ReadTimeout("yavaş")
    monkeypatch.setattr(mr, "skorjin_okuma", zaman_asimi)
    with pytest.raises(httpx.ReadTimeout):
        mr.okuma_modeli_al(42)
    assert baslatilan == [42]


def test_baska_hatada_isitma_baslatilmaz(monkeypatch):
    baslatilan = []
    monkeypatch.setattr(mr, "_arka_planda", lambda mac_id: baslatilan.append(mac_id))
    def bozuk(mac_id):
        raise ValueError("bozuk")
    monkeypatch.setattr(mr, "skorjin_okuma", bozuk)
    with pytest.raises(ValueError):
        mr.okuma_modeli_al(42)
    assert baslatilan == []


def test_arka_plan_isitma_ayni_maci_ayni_anda_bir_kez_baslatir(monkeypatch):
    calisan = []
    monkeypatch.setattr(mr, "_isit_calistir", lambda mac_id: calisan.append(mac_id))
    ilk = mr._arka_planda(42)
    mr._isinan.add(42)                                                                  # ilk isıtma sürüyor
    ikinci = mr._arka_planda(42)
    assert ikinci is None and ilk is not None
    ilk.join(2)
    assert calisan == [42]


def test_isitma_uzun_sureyle_hesaplar_ve_onbellege_yazar(monkeypatch):
    kullanilan = []
    def sahte_okuma(mac_id):
        kullanilan.append(mr._okuma_suresi.get())
        return HAM_OKUMA
    monkeypatch.setattr(mr, "skorjin_okuma", sahte_okuma)
    monkeypatch.setattr(mr, "mac_bilgisi_al", lambda mac_id: MAC)
    monkeypatch.setattr(mr, "lig_takimlari_al", lambda lig_id: [])
    monkeypatch.setattr(mr, "lig_puan_durumu_al", lambda lig_id: [])
    monkeypatch.setattr(mr, "skorjin_form", lambda mac_id: {"match_id": mac_id, "data_as_of": None, "bloklar": {}})
    monkeypatch.setattr(mr, "son_maclar_al", lambda *a: [])
    mr._isit_calistir(42)
    assert kullanilan == [mr.ODA_ISITMA_SURE_SN]
    assert ("oda", 42) in mr._onbellek                                                   # tam yanıt hazır
    assert 42 not in mr._isinan


# ---- bayat sun, arka planda yenile ----
def eski_yaz(mac_id, yas_sn, govde=None):
    mr._onbellek[("oda", mac_id)] = (time.monotonic() - yas_sn, (govde or {"mac_id": mac_id, "eski": True}, 120))


def test_suresi_dolmus_yanit_hemen_verilir_ve_arka_planda_yenilenir(monkeypatch):
    c = kur(monkeypatch)
    yenilenen = []
    monkeypatch.setattr(mr, "_arka_planda", lambda mac_id: yenilenen.append(mac_id))
    eski_yaz(42, yas_sn=121)
    govde, tam = mr.oda_al(42)
    assert govde == {"mac_id": 42, "eski": True} and tam is True
    assert yenilenen == [42] and c["okuma"] == 0                                        # kullanıcı hesabı beklemedi


def test_taze_yanit_icin_yenileme_baslatilmaz(monkeypatch):
    kur(monkeypatch)
    monkeypatch.setattr(mr, "_arka_planda", lambda mac_id: pytest.fail("çalışmamalı"))
    eski_yaz(42, yas_sn=30)
    assert mr.oda_al(42)[0]["eski"] is True


def test_cok_bayat_yanit_verilmez_bekleyerek_yeniden_hesaplanir(monkeypatch):
    c = kur(monkeypatch)
    monkeypatch.setattr(mr, "_arka_planda", lambda mac_id: pytest.fail("senkron hesaplanmalı"))
    eski_yaz(42, yas_sn=mr.ODA_BAYAT_SN + 1)
    govde, tam = mr.oda_al(42)
    assert "eski" not in govde and c["okuma"] == 1 and tam is True


def test_zorla_bayat_yaniti_atlar_ve_yeniden_hesaplar(monkeypatch):
    c = kur(monkeypatch)
    eski_yaz(42, yas_sn=121)
    govde, _ = mr.oda_al(42, zorla=True)
    assert "eski" not in govde and c["okuma"] == 1


def test_buda_yalniz_bayat_suresini_asanlari_atar(monkeypatch):
    monkeypatch.setattr(mr, "ODA_EN_COK", 1)
    eski_yaz(1, yas_sn=121)                                                              # süresi dolmuş ama hâlâ sunulabilir
    eski_yaz(2, yas_sn=mr.ODA_BAYAT_SN + 1)
    eski_yaz(3, yas_sn=0)
    mr._oda_buda()
    assert ("oda", 1) in mr._onbellek and ("oda", 2) not in mr._onbellek and ("oda", 3) in mr._onbellek

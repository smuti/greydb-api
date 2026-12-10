"""/api/maclar/gun önbellek katmanı: bayat sun + arka planda yenile (kullanıcı matchforge'ı beklemez), önbellek başlıkları, açılışta ısıtma."""
import threading
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.routers import maclar as mr

client = TestClient(app)
SIMDI = datetime(2026, 12, 7, 9, 0, tzinfo=timezone.utc)      # 12:00 Türkiye, 7 Aralık


class Saat:
    """Sahte monotonic saat: testler süreyi ilerletir."""
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


@pytest.fixture(autouse=True)
def temiz(monkeypatch):
    mr._onbellek.clear()
    mr._yenileniyor.clear()
    saat = Saat()
    monkeypatch.setattr(mr.time, "monotonic", saat)
    monkeypatch.setattr(mr, "_arka_plan", lambda fn: fn())     # arka plan işi testte aynı anda çalışır (deterministik)
    yield saat
    mr._onbellek.clear()
    mr._yenileniyor.clear()


def sayac(deger="v"):
    c = {"n": 0}

    def getir():
        c["n"] += 1
        return f"{deger}{c['n']}"
    return c, getir


# ---------------- _onbellekli_bayat ----------------

def test_taze_girdi_getiriciyi_cagirmaz(temiz):
    c, getir = sayac()
    assert mr._onbellekli_bayat(("a",), 30, 90, getir) == "v1"
    temiz.t += 10
    assert mr._onbellekli_bayat(("a",), 30, 90, getir) == "v1"
    assert c["n"] == 1


def test_suresi_dolan_ama_bayat_pencerede_hemen_eskisi_verilir_ve_arkada_yenilenir(temiz):
    c, getir = sayac()
    mr._onbellekli_bayat(("a",), 30, 90, getir)
    temiz.t += 45                                   # taze süre (30) doldu, bayat pencere (90) içinde
    assert mr._onbellekli_bayat(("a",), 30, 90, getir) == "v1", "kullanıcıya bekletmeden eski veri"
    assert c["n"] == 2, "arka planda yenilendi"
    assert mr._onbellekli_bayat(("a",), 30, 90, getir) == "v2", "sonraki istek yeni veriyi alır"
    assert c["n"] == 2


def test_bayat_pencereyi_asan_girdi_beklenerek_yenilenir(temiz):
    c, getir = sayac()
    mr._onbellekli_bayat(("a",), 30, 90, getir)
    temiz.t += 200
    assert mr._onbellekli_bayat(("a",), 30, 90, getir) == "v2", "çok eski veri sunulmaz: yenisi beklenir"


def test_soguk_istekte_hata_cagirana_gider_ve_onbellege_yazilmaz(temiz):
    def patlar():
        raise RuntimeError("matchforge yok")
    with pytest.raises(RuntimeError):
        mr._onbellekli_bayat(("a",), 30, 90, patlar)
    assert ("a",) not in mr._onbellek


def test_arka_plan_yenilemesi_hata_verirse_eski_veri_korunur_ve_cokmez(temiz):
    c, getir = sayac()
    mr._onbellekli_bayat(("a",), 30, 90, getir)
    temiz.t += 45

    def patlar():
        raise RuntimeError("matchforge yok")
    assert mr._onbellekli_bayat(("a",), 30, 90, patlar) == "v1"
    assert mr._onbellek[("a",)][1] == "v1", "hatalı yenileme eski veriyi bozmaz"
    assert ("a",) not in mr._yenileniyor, "kilit temizlenir, sonraki istek yeniden dener"


def test_ayni_anda_cok_istek_tek_yenileme_yapar(temiz, monkeypatch):
    """Bayat girdi için 5 eşzamanlı istek: arka plan yenilemesi yalnızca bir kez başlar."""
    c, getir = sayac()
    mr._onbellekli_bayat(("a",), 30, 90, getir)
    temiz.t += 45
    baslayan = []
    threadler = []
    kapi = threading.Event()

    def gec_calisan(fn):
        baslayan.append(1)
        kapi.wait(timeout=2)                       # ilk yenileme bitmeden diğer istekler gelir
        fn()

    def baslat(fn):
        t = threading.Thread(target=gec_calisan, args=(fn,), daemon=True)
        threadler.append(t)
        t.start()
    monkeypatch.setattr(mr, "_arka_plan", baslat)
    for _ in range(5):
        assert mr._onbellekli_bayat(("a",), 30, 90, getir) == "v1"
    assert len(baslayan) == 1
    kapi.set()
    for t in threadler:
        t.join(timeout=2)                          # arka plan işi bitmeden test bitmesin (sonraki teste sızmasın)


def test_soguk_girdiye_eszamanli_istekler_tek_hesap_yapar(temiz):
    c, getir = sayac()
    sonuclar = []

    def calis():
        sonuclar.append(mr._onbellekli_bayat(("a",), 30, 90, getir))
    ts = [threading.Thread(target=calis) for _ in range(6)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert c["n"] == 1 and set(sonuclar) == {"v1"}


# ---------------- uç: başlıklar ve bayat sunma ----------------

def kur(monkeypatch):
    cagrilar = {"mac": [], "analiz": [], "kural": 0}

    def sahte_mac(tarih):
        cagrilar["mac"].append(tarih)
        return [{
            "id": 10, "league_id": 71, "league": "Super Lig", "country": "TUR", "kickoff": "2026-12-07T17:00:00Z", "started": False, "finished": False, "cancelled": False,
            "home": {"id": 1, "name": "Kasimpasa", "score": 0}, "away": {"id": 2, "name": "Goztepe", "score": 0},
        }]

    def sahte_kural():
        cagrilar["kural"] += 1
        return []
    monkeypatch.setattr(mr, "mac_listesi", sahte_mac)
    monkeypatch.setattr(mr, "kurallar_oku", sahte_kural)
    monkeypatch.setattr(mr, "analizli_idler", lambda tarih: (cagrilar["analiz"].append(tarih), set())[1])
    monkeypatch.setattr(mr, "simdi", lambda: SIMDI)
    return cagrilar


def test_bugunun_yaniti_kisa_kenar_onbellegi_basligi_tasir(monkeypatch):
    kur(monkeypatch)
    r = client.get("/api/maclar/gun?tarih=2026-12-07")
    assert r.status_code == 200
    assert r.headers["cache-control"] == "public, max-age=10, s-maxage=15, stale-while-revalidate=60"


def test_baska_gunun_yaniti_uzun_kenar_onbellegi_basligi_tasir(monkeypatch):
    kur(monkeypatch)
    r = client.get("/api/maclar/gun?tarih=2026-12-09")
    assert r.status_code == 200
    assert r.headers["cache-control"] == "public, max-age=60, s-maxage=600, stale-while-revalidate=3600"


def test_hatali_yanit_kenarda_onbellege_alinmaz(monkeypatch):
    kur(monkeypatch)
    monkeypatch.setattr(mr, "mac_listesi", lambda t: (_ for _ in ()).throw(RuntimeError("yok")))
    r = client.get("/api/maclar/gun?tarih=2026-12-07")
    assert r.status_code == 502
    assert "public" not in r.headers.get("cache-control", "")
    r2 = client.get("/api/maclar/gun?tarih=gecersiz")
    assert r2.status_code == 422 and "public" not in r2.headers.get("cache-control", "")


def test_bugunun_listesi_30_sn_sonra_bile_beklemeden_gelir_ve_arkada_yenilenir(monkeypatch, temiz):
    c = kur(monkeypatch)
    client.get("/api/maclar/gun?tarih=2026-12-07")
    assert c["mac"] == ["20261207"]
    temiz.t += 45                                       # 30 sn taze süre doldu, bayat pencerede
    r = client.get("/api/maclar/gun?tarih=2026-12-07")
    assert r.status_code == 200
    assert len(c["mac"]) == 2, "liste arka planda yenilendi"


def test_kural_ve_analiz_girdileri_de_bayat_sunulur(monkeypatch, temiz):
    c = kur(monkeypatch)
    client.get("/api/maclar/gun?tarih=2026-12-07")
    temiz.t += 400                                      # kural (300) ve analiz (120) taze süreleri doldu
    client.get("/api/maclar/gun?tarih=2026-12-07")
    assert c["kural"] == 2 and len(c["analiz"]) == 2


# ---------------- ısıtma ----------------

def test_isitma_bugunun_girdilerini_onbellege_koyar_ve_hatayi_yutar(monkeypatch):
    c = kur(monkeypatch)
    mr.maclar_isit()
    assert c["mac"] == ["20261207"] and c["kural"] == 1 and c["analiz"] == ["2026-12-07"]
    assert ("mac", "2026-12-07") in mr._onbellek
    mr._onbellek.clear()
    monkeypatch.setattr(mr, "mac_listesi", lambda t: (_ for _ in ()).throw(RuntimeError("yok")))
    mr.maclar_isit()                                    # istisna fırlatmaz: uygulama açılışı bozulmaz


def test_sunucu_acilisinda_maclar_isitmasi_arka_planda_baslatilir(monkeypatch):
    """startup olayı maclar_isit'i ayrı iş parçacığında çalıştırır (açılışı geciktirmez)."""
    from app import main as m
    cagrilar = []
    monkeypatch.setattr(mr, "maclar_isit", lambda: cagrilar.append(1))

    class AnindaIs:
        def __init__(self, target=None, daemon=None, **k):
            self.hedef, self.daemon = target, daemon

        def start(self):
            self.hedef()
    monkeypatch.setattr(m.threading, "Thread", AnindaIs)
    m.maclar_listesini_isit()
    assert cagrilar == [1]

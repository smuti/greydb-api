"""Devre kesici: art arda hatadan sonra yukarı akış çağrısını kısa süre keser (hemen hata), sonra tek deneme (yarı açık) ile kapanır."""
import httpx
import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.routers import maclar as mr
from app.services.devre import Devre, DevreAcik

client = TestClient(app)
GERCEK_SAAT = mr.time.monotonic          # testler saati değiştirir; temizlikte gerçeği geri koymak için


class Saat:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def kur(esik=3, acik_sn=20):
    s = Saat()
    return Devre(esik=esik, acik_sn=acik_sn, saat=s), s


def test_kapaliyken_izin_verir_ve_hatalar_esige_ulasmadan_acmaz():
    d, _ = kur()
    for _ in range(2):
        assert d.izin() is True
        d.hata()
    assert d.izin() is True


def test_art_arda_esik_kadar_hatada_acilir_ve_cagri_kesilir():
    d, _ = kur()
    for _ in range(3):
        d.izin()
        d.hata()
    assert d.izin() is False, "açık devre: yukarı akışa gidilmez"


def test_basari_hata_sayacini_sifirlar():
    d, _ = kur()
    for _ in range(2):
        d.izin(); d.hata()
    d.izin(); d.basari()
    for _ in range(2):
        d.izin(); d.hata()
    assert d.izin() is True, "başarıdan sonra sayaç sıfırdan başlar"


def test_acik_sure_dolunca_tek_deneme_izin_verilir_digerleri_kesilir():
    d, s = kur()
    for _ in range(3):
        d.izin(); d.hata()
    s.t += 21
    assert d.izin() is True, "yarı açık: bir deneme"
    assert d.izin() is False, "deneme sürerken ikinci çağrı geçmez"


def test_deneme_basarili_olursa_devre_kapanir():
    d, s = kur()
    for _ in range(3):
        d.izin(); d.hata()
    s.t += 21
    d.izin(); d.basari()
    assert d.izin() is True and d.izin() is True


def test_deneme_basarisiz_olursa_yeniden_acilir_ve_sure_yeniden_baslar():
    d, s = kur()
    for _ in range(3):
        d.izin(); d.hata()
    s.t += 21
    d.izin(); d.hata()
    assert d.izin() is False
    s.t += 10
    assert d.izin() is False, "süre son hatadan itibaren yeniden sayılır"
    s.t += 11
    assert d.izin() is True


def test_cagir_acikken_hemen_devreacik_firlatir_ve_sonucu_kaydeder():
    d, _ = kur(esik=2)
    cagrilar = []

    def yok():
        cagrilar.append(1)
        raise ConnectionError("yok")
    for _ in range(2):
        with pytest.raises(ConnectionError):
            d.cagir(yok)
    with pytest.raises(DevreAcik):
        d.cagir(yok)
    assert len(cagrilar) == 2, "açık devrede çağrı yapılmaz"


# ---------------- matchforge entegrasyonu ----------------

@pytest.fixture
def temiz(monkeypatch):
    mr._onbellek.clear(); mr._yenileniyor.clear()
    s = Saat()
    monkeypatch.setattr(mr.time, "monotonic", s)
    monkeypatch.setattr(mr, "_arka_plan", lambda fn: fn())
    mr.MATCHFORGE_DEVRE.__init__(esik=3, acik_sn=20, saat=s)
    monkeypatch.setattr(mr, "kurallar_oku", lambda: [])
    monkeypatch.setattr(mr, "analizli_idler", lambda t: set())
    yield s
    mr._onbellek.clear(); mr._yenileniyor.clear()
    mr.MATCHFORGE_DEVRE.__init__(esik=3, acik_sn=20, saat=GERCEK_SAAT)


def test_matchforge_art_arda_cokerse_devre_acilir_ve_istek_hemen_502_doner(monkeypatch, temiz):
    cagri = {"n": 0}

    def patlar(*a, **k):
        cagri["n"] += 1
        raise httpx.ConnectTimeout("zaman aşımı")
    monkeypatch.setattr(mr.httpx, "get", patlar)
    for gun in ("2026-12-10", "2026-12-11", "2026-12-12"):
        assert client.get(f"/api/maclar/gun?tarih={gun}").status_code == 502
    assert cagri["n"] == 3
    r = client.get("/api/maclar/gun?tarih=2026-12-13")
    assert r.status_code == 502 and r.json()["detail"] == "Maç listesi alınamadı"
    assert cagri["n"] == 3, "devre açık: matchforge'a hiç gidilmedi (8 sn beklenmedi)"


def test_devre_acikken_onbellekteki_liste_yine_sunulur(monkeypatch, temiz):
    ok = {"matches": [{"id": 10, "league_id": 71, "league": "Super Lig", "country": "TUR", "kickoff": "2026-12-10T17:00:00Z", "started": False, "finished": False, "cancelled": False,
                       "home": {"id": 1, "name": "A", "score": 0}, "away": {"id": 2, "name": "B", "score": 0}}]}

    class Yanit:
        def raise_for_status(self): pass
        def json(self): return ok
    monkeypatch.setattr(mr.httpx, "get", lambda *a, **k: Yanit())
    monkeypatch.setattr(mr, "simdi", lambda: mr.datetime(2026, 12, 10, 9, 0, tzinfo=mr.timezone.utc))
    assert client.get("/api/maclar/gun?tarih=2026-12-10").status_code == 200
    monkeypatch.setattr(mr.httpx, "get", lambda *a, **k: (_ for _ in ()).throw(httpx.ConnectTimeout("yok")))
    temiz.t += 45                                  # taze süre doldu: arka plan yenilemesi dener, hata verir
    for _ in range(4):
        r = client.get("/api/maclar/gun?tarih=2026-12-10")
        assert r.status_code == 200, "yukarı akış çökse bile eski liste sunulur"


def test_devre_sure_dolunca_tek_denemeyle_iyilesir(monkeypatch, temiz):
    monkeypatch.setattr(mr.httpx, "get", lambda *a, **k: (_ for _ in ()).throw(httpx.ConnectTimeout("yok")))
    for gun in ("2026-12-10", "2026-12-11", "2026-12-12"):
        client.get(f"/api/maclar/gun?tarih={gun}")
    assert client.get("/api/maclar/gun?tarih=2026-12-13").status_code == 502

    class Yanit:
        def raise_for_status(self): pass
        def json(self): return {"matches": []}
    monkeypatch.setattr(mr.httpx, "get", lambda *a, **k: Yanit())
    temiz.t += 21
    assert client.get("/api/maclar/gun?tarih=2026-12-13").status_code == 200, "yarı açık deneme başarılı: devre kapanır"
    assert client.get("/api/maclar/gun?tarih=2026-12-12").status_code == 200

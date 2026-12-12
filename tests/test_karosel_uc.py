"""Karosel haftalık özet ucu: anahtar, hata gövdesi (§1), şema/tutarlılık hatasında 503. Veritabanı katmanı sahte."""
from datetime import datetime

from fastapi.testclient import TestClient

from app.main import app
from app.routers import karosel as r
from tests.test_karosel_ozet import MACLAR, SIMDI, SONRAKI

client = TestClient(app)
GW = {"X-Sunucu-Anahtari": "gizli"}


def kwargs(hafta=2):
    return dict(lig={"id": 71, "name": "Trendyol Süper Lig"}, sezon="2026/2027", hafta=hafta, toplam_hafta=6, tum_maclar=MACLAR,
                hafta_maclari=[m for m in MACLAR if m["round"] == hafta], sonraki=SONRAKI, simdi=SIMDI)


def test_anahtar_yoksa_401_ve_503(monkeypatch):
    monkeypatch.delenv("SUNUCU_ANAHTARI", raising=False)
    o = client.get("/api/karosel/ozet/super-lig?hafta=son", headers=GW)
    assert o.status_code == 503 and o.json()["error"] == "source_unavailable"
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")
    o = client.get("/api/karosel/ozet/super-lig?hafta=son")
    assert o.status_code == 401 and o.json()["error"] == "unauthorized"


def test_gecersiz_hafta_400(monkeypatch):
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")
    for h in ("0", "99x", "abc", "-1", ""):
        o = client.get(f"/api/karosel/ozet/super-lig?hafta={h}", headers=GW)
        assert o.status_code == 400 and o.json()["error"] == "invalid_round", h
    assert client.get("/api/karosel/ozet/super-lig", headers=GW).status_code == 400          # hafta zorunlu


def test_basarili_yanit_semaya_uyar(monkeypatch):
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")
    monkeypatch.setattr(r, "ozet_verisi", lambda hafta: kwargs())
    o = client.get("/api/karosel/ozet/super-lig?hafta=son", headers=GW)
    assert o.status_code == 200 and o.headers["content-type"].startswith("application/json")
    assert o.json()["round"]["number"] == 2


def test_olmayan_hafta_404(monkeypatch):
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")
    monkeypatch.setattr(r, "ozet_verisi", lambda hafta: None)
    o = client.get("/api/karosel/ozet/super-lig?hafta=30", headers=GW)
    assert o.status_code == 404 and o.json()["error"] == "round_not_found"


def test_veri_hatasi_503_yarim_veri_yok(monkeypatch):
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")
    def patla(hafta):
        raise RuntimeError("db yok")
    monkeypatch.setattr(r, "ozet_verisi", patla)
    o = client.get("/api/karosel/ozet/super-lig?hafta=son", headers=GW)
    assert o.status_code == 503 and o.json()["error"] == "source_unavailable" and "standings" not in o.json()


def test_tutarsiz_veri_503(monkeypatch):
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")
    k = kwargs()
    k["hafta_maclari"] = [{**m, "olaylar": []} for m in k["hafta_maclari"]]          # skorlu maç ama gol olayı yok
    monkeypatch.setattr(r, "ozet_verisi", lambda hafta: k)
    o = client.get("/api/karosel/ozet/super-lig?hafta=2", headers=GW)
    assert o.status_code == 503 and o.json()["error"] == "source_unavailable"


def test_buyuk_hafta_numarasi_gecerli_biçim_veritabani_404_der(monkeypatch):
    """Kontrat §8: ?hafta=99 -> 404 round_not_found (400 değil): biçim geçerli, öyle bir hafta yok."""
    monkeypatch.setenv("SUNUCU_ANAHTARI", "gizli")
    monkeypatch.setattr(r, "ozet_verisi", lambda hafta: None)
    o = client.get("/api/karosel/ozet/super-lig?hafta=99", headers=GW)
    assert o.status_code == 404 and o.json()["error"] == "round_not_found"

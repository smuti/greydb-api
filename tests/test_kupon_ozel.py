"""Hesaba özel kupon (geçici demo, ör. mağaza incelemesi için): `sadece_email` dolu kupon yalnız o hesaba görünür. Herkese açık liste, sonuç/istatistik, otomatik
sonuçlandırma ve yönetici listesi (bildirim döngüsü yönetici kimliğiyle okur: özel kupon herkese bildirim olmamalı) özel kuponu GÖRMEZ."""
import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.routers import kupon_sonuclari as S
from app.routers import kuponlar as r
from tests.test_kuponlar_uc import ADMIN, GIRDI, GW, Sahte

client = TestClient(app)
SAHIP = "reviewer@greysportstv.com"


@pytest.fixture
def db(monkeypatch):
    s = Sahte()
    monkeypatch.setattr(r, "_anahtar", lambda: "gizli")
    for ad, f in {"db_ekle": s.ekle, "db_getir": s.getir, "db_liste": s.liste, "db_guncelle": s.guncelle, "db_sil": s.sil, "db_bacak_sonucu": s.bacak_sonucu}.items():
        monkeypatch.setattr(r, ad, f)
    return s


def ozel_olustur(**ek):
    j = client.post("/api/kuponlar", json={**GIRDI, "sadece_email": SAHIP, **ek}, headers=ADMIN)
    assert j.status_code == 201, j.text
    return j.json()


def genel_olustur():
    j = client.post("/api/kuponlar", json={**GIRDI, "bacaklar": [{**GIRDI["bacaklar"][0], "iddaa_event_id": 999}]}, headers=ADMIN)
    assert j.status_code == 201
    return j.json()


def uye(email):
    return {**GW, "X-Uye-Seviyesi": "elit", "X-Kullanici-Email": email}


def idler(yanit):
    return sorted(k["id"] for k in yanit.json()["items"])


# ---- Doğrulama ----
def test_sadece_email_kucuk_harfe_cevrilir_ve_yoneticiye_gorunur(db):
    k = ozel_olustur(sadece_email="  Reviewer@GreySportsTV.com ")
    assert k["sadece_email"] == "reviewer@greysportstv.com"


@pytest.mark.parametrize("kotu", ["reviewer", "a@b", "bosluk var@x.com", "x" * 260 + "@a.com", 5])
def test_gecersiz_sadece_email_422(db, kotu):
    j = client.post("/api/kuponlar", json={**GIRDI, "sadece_email": kotu}, headers=ADMIN)
    assert j.status_code == 422 and j.json()["detail"]["alan"] == "sadece_email"


def test_bos_sadece_email_herkese_acik_kupon_olur(db):
    k = client.post("/api/kuponlar", json={**GIRDI, "sadece_email": ""}, headers=ADMIN).json()
    assert k["sadece_email"] is None


# ---- Liste ----
def test_baskalari_anonim_ve_diger_uyeler_ozel_kuponu_gormez_sahibi_gorur(db):
    ozel, genel = ozel_olustur(), genel_olustur()
    assert idler(client.get("/api/kuponlar", headers=GW)) == [genel["id"]]                                      # anonim
    assert idler(client.get("/api/kuponlar", headers=uye("baska@x.com"))) == [genel["id"]]                         # başka üye
    assert idler(client.get("/api/kuponlar", headers=uye("REVIEWER@greysportstv.com"))) == sorted([ozel["id"], genel["id"]])   # sahibi (büyük/küçük harf fark etmez)


def test_yonetici_listesi_ozel_kuponu_varsayilan_gostermez_bildirim_dongusu_yonetici_kimligiyle_okur(db):
    ozel, genel = ozel_olustur(), genel_olustur()
    assert idler(client.get("/api/kuponlar", headers=ADMIN)) == [genel["id"]]
    assert idler(client.get("/api/kuponlar?ozel=true", headers=ADMIN)) == sorted([ozel["id"], genel["id"]])


def test_sahibe_giden_cevapta_sadece_email_alani_yok_yoneticide_var(db):
    ozel_olustur()
    sahip = client.get("/api/kuponlar", headers=uye(SAHIP)).json()["items"][0]
    assert "sadece_email" not in sahip
    assert client.get("/api/kuponlar?ozel=true", headers=ADMIN).json()["items"][0]["sadece_email"] == SAHIP


# ---- Tek kupon ----
def test_tek_kupon_baskasina_404_sahibine_ve_yoneticiye_200(db):
    ozel = ozel_olustur()
    yol = f"/api/kuponlar/{ozel['id']}"
    assert client.get(yol, headers=GW).status_code == 404
    assert client.get(yol, headers=uye("baska@x.com")).status_code == 404
    assert client.get(yol, headers=uye(SAHIP)).status_code == 200
    assert client.get(yol, headers=ADMIN).status_code == 200


# ---- Güncelleme: gizlilik yanlışlıkla kalkmaz ----
def test_sadece_email_gondermeyen_tam_guncelleme_ozel_kuponu_herkese_acmaz(db):
    ozel = ozel_olustur()
    j = client.put(f"/api/kuponlar/{ozel['id']}", json={**GIRDI, "yorum": "güncel"}, headers=ADMIN)       # yönetici formu bu alanı bilmez
    assert j.status_code == 200 and j.json()["sadece_email"] == SAHIP
    assert idler(client.get("/api/kuponlar", headers=GW)) == []


def test_ust_bilgi_guncellemesi_ozel_kuponu_korur(db):
    ozel = ozel_olustur()
    j = client.put(f"/api/kuponlar/{ozel['id']}", json={"one_cikan": True}, headers=ADMIN)
    assert j.status_code == 200 and j.json()["sadece_email"] == SAHIP


def test_acik_null_gondermek_kuponu_herkese_acar(db):
    ozel = ozel_olustur()
    j = client.put(f"/api/kuponlar/{ozel['id']}", json={**GIRDI, "sadece_email": None}, headers=ADMIN)
    assert j.status_code == 200 and j.json()["sadece_email"] is None


# ---- SQL: sayfalama doğru kalsın, sonuç ve otomatik sonuçlandırma özel kuponu içermesin ----
def test_liste_sql_kosulu_uyeye_kendi_ozel_kuponunu_yoneticiye_hicbirini_eklemez(monkeypatch):
    sorgular = []

    def sahte(sql, p=None):
        sorgular.append((sql, p or {}))
        return [{"n": 0}] if "count(*)" in sql else []

    monkeypatch.setattr(r, "execute_query", sahte)
    monkeypatch.setattr(r, "_sadece_sutunu_hazirla", lambda: None)
    r._db_liste_ham({"durum": "yayinda", "ozel_filtre": True, "istek_email": "x@y.com", "limit": 5, "offset": 0})
    sql, p = sorgular[0]
    assert "sadece_email IS NULL" in sql and "lower(sadece_email) = :istek" in sql and p["istek"] == "x@y.com"
    sorgular.clear()
    r._db_liste_ham({"durum": "yayinda", "ozel_filtre": True, "istek_email": None, "limit": 5, "offset": 0})
    assert sorgular[0][1]["istek"] is None                                                                          # anonim: hiçbir özel kupon
    sorgular.clear()
    r._db_liste_ham({"durum": "yayinda", "limit": 5, "offset": 0})
    assert "sadece_email" not in sorgular[0][0]                                                                      # filtre istenmedi: koşul yok (yönetici ?ozel=true)


def test_otomatik_sonuclandirma_ozel_kuponun_bacaklarini_secmez():
    assert "k.sadece_email IS NULL" in S._BEKLEYEN


def test_sonuclar_ucu_ozel_kuponu_yoneticiye_bile_vermez(monkeypatch):
    gelen = {}

    def sahte_liste(filtre):
        gelen.update(filtre)
        return [], 0

    monkeypatch.setattr(r, "_anahtar", lambda: "gizli")
    monkeypatch.setattr(r, "db_liste", sahte_liste)
    assert client.get("/api/kuponlar/sonuclar", headers=ADMIN).status_code == 200
    assert gelen["ozel_filtre"] is True and gelen["istek_email"] is None

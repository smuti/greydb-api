"""Kuponlar: tek model (eski tahmin ve eski kupon yapılarının yerine). 1+ maç (bacak), kombine ya da sistem k/n, seviye Açık/Bayi/Elit.

Kimlik greydb-api'de doğrulanmaz: Supabase oturumunu bilen Next.js sunucusu GÜVENİLİR AĞ GEÇİDİdir ve X-Sunucu-Anahtari (ortam: SUNUCU_ANAHTARI)
ile tanıtır; üyenin seviyesini X-Uye-Seviyesi, admin yetkisini X-Yetki: admin, e-postayı X-Kullanici-Email başlığıyla bildirir.
Anahtarsız ya da yanlış anahtarlı istek anonimdir (yalnız Açık kuponlar açık görünür). Anahtar tanımlı değilse yazma kapalıdır (503).
"""
import copy
import functools
import hmac
import json
import os
import time
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Header, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict

from app.services.db import execute_insert, execute_query, transaction
from app.services.kupon_model import KuponHatasi, SEVIYELER, dogrula_olustur, gorunur_mu, kilitle, kupon_ozeti
from app.services.kupon_fotmob import fotmob_takim_kimlikleri, gun_getir
from app.services.kupon_takim import takim_kimlikleri

router = APIRouter(tags=["kuponlar"])


def _anahtar() -> Optional[str]:
    return os.environ.get("SUNUCU_ANAHTARI") or None


class Kimlik:
    def __init__(self, ag_gecidi: bool, admin: bool, seviye: Optional[str], email: Optional[str]):
        self.ag_gecidi, self.admin, self.seviye, self.email = ag_gecidi, admin, seviye, email

    @property
    def etkin_seviye(self) -> Optional[str]:
        return "elit" if self.admin else self.seviye


def kimlik(request: Request) -> Kimlik:
    anahtar = _anahtar()
    gelen = request.headers.get("x-sunucu-anahtari", "")
    gecit = bool(anahtar) and bool(gelen) and hmac.compare_digest(gelen.encode(), anahtar.encode())
    if not gecit:
        return Kimlik(False, False, None, None)
    seviye = request.headers.get("x-uye-seviyesi")
    return Kimlik(True, request.headers.get("x-yetki") == "admin", seviye if seviye in SEVIYELER else None, request.headers.get("x-kullanici-email"))


def admin_gerek(request: Request) -> Kimlik:
    if not _anahtar():
        raise HTTPException(status_code=503, detail="Yazma kapalı: sunucuda SUNUCU_ANAHTARI tanımlı değil")
    k = kimlik(request)
    if not k.ag_gecidi:
        raise HTTPException(status_code=401, detail="Geçersiz ya da eksik sunucu anahtarı")
    if not k.admin:
        raise HTTPException(status_code=403, detail="Admin yetkisi gerekli")
    return k


# ---------------- Veritabanı katmanı (testlerde değiştirilir) ----------------
# Liste/sonuçlar uçları aynı veriyi art arda ister (admin ana sayfası 3 istek atar): kısa süreli önbellek.
# Her yazma (ekle/güncelle/sil/bacak sonucu) önbelleği hemen boşaltır; başka yoldan değişirse en geç _LISTE_OMRU_SN sonra yansır.
_LISTE_OMRU_SN = 30
_LISTE_EN_FAZLA = 64
_liste_onbellek: Dict[Any, Any] = {}


def liste_onbellegini_bosalt() -> None:
    _liste_onbellek.clear()


def _yazma(fn):
    """Yazma bittikten sonra liste önbelleğini boşaltır (başarısız olsa da)."""
    @functools.wraps(fn)
    def sar(*a, **kw):
        try:
            return fn(*a, **kw)
        finally:
            liste_onbellegini_bosalt()
    return sar


def _bacak_satiri(b: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "id": b["id"], "sira": b["sira"], "iddaa_event_id": b["iddaa_event_id"], "fotmob_match_id": b["fotmob_match_id"], "ev": b["ev"], "dep": b["dep"],
        "lig": b["lig"], "mac_zamani": b["mac_zamani"].isoformat() + "Z", "bahis_turu": b["bahis_turu"], "secim": b["secim"], "oran": float(b["oran"]),
        "sonuc": b["sonuc"], "sonuc_kaynagi": b["sonuc_kaynagi"],
        "ev_takim_id": b.get("ev_takim_id"), "dep_takim_id": b.get("dep_takim_id"),     # FotMob takım kimlikleri (logo); gizli bilgi değil
        "kisa_nedenler": b.get("kisa_nedenler") or [],                                  # maç kartı gerekçeleri (paylaşım görseli); kilitli kuponda kilitle() gizler
    }


def _kupon_satiri(k: Dict[str, Any], bacaklar: List[Dict[str, Any]]) -> Dict[str, Any]:
    f = lambda v: None if v is None else float(v)   # noqa: E731
    z = lambda v: None if v is None else v.isoformat() + "Z"   # noqa: E731
    return {
        "id": k["id"], "seviye": k["seviye"], "durum": k["durum"], "zamanlama": k["zamanlama"], "one_cikan": k["one_cikan"], "sistem_k": k["sistem_k"],
        "nedenler": k["nedenler"] or [], "ana_risk": k["ana_risk"], "yorum": k["yorum"], "sinyal": k["sinyal"], "risk_seviyesi": k["risk_seviyesi"],
        "toplam_oran": f(k["toplam_oran"]), "en_yuksek_odeme": f(k["en_yuksek_odeme"]), "kombinasyon_sayisi": k["kombinasyon_sayisi"],
        "sonuc": k["sonuc"], "odeme": f(k["odeme"]), "sonuc_zamani": z(k["sonuc_zamani"]), "yayin_zamani": z(k["yayin_zamani"]),
        "olusturan_email": k["olusturan_email"], "sadece_email": k.get("sadece_email"), "olusturma": z(k["olusturma"]), "guncelleme": z(k["guncelleme"]),
        "bacaklar": sorted([_bacak_satiri(b) for b in bacaklar], key=lambda b: (b["sira"], b["id"])),
    }


_TAKIM_SUTUNLARI = ("ALTER TABLE greydb.kupon_bacaklari ADD COLUMN IF NOT EXISTS ev_takim_id INTEGER",
                    "ALTER TABLE greydb.kupon_bacaklari ADD COLUMN IF NOT EXISTS dep_takim_id INTEGER",
                    "ALTER TABLE greydb.kupon_bacaklari ADD COLUMN IF NOT EXISTS kisa_nedenler JSONB")
_takim_sutunlari_hazir = False


def _takim_sutunlarini_hazirla() -> None:
    """Takım kimliği sütunları henüz yoksa ekler (idempotent; ilk kullanımda bir kez). Dağıtım ile migration sırası önemli olmasın."""
    global _takim_sutunlari_hazir
    if _takim_sutunlari_hazir:
        return
    for q in _TAKIM_SUTUNLARI:
        execute_insert(q, {})
    _takim_sutunlari_hazir = True


_SADECE_SUTUNU = "ALTER TABLE greydb.kuponlar ADD COLUMN IF NOT EXISTS sadece_email TEXT"
_sadece_sutunu_hazir = False


def _sadece_sutunu_hazirla() -> None:
    """Hesaba özel kupon sütunu (sadece_email) yoksa ekler (idempotent; ilk kullanımda bir kez): dağıtım ile migration sırası önemli olmasın."""
    global _sadece_sutunu_hazir
    if _sadece_sutunu_hazir:
        return
    execute_insert(_SADECE_SUTUNU, {})
    _sadece_sutunu_hazir = True


def _takimli(bacaklar: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Her bacağa FotMob takım kimliklerini (logo) ve bulunabiliyorsa FotMob maç kimliğini ekler; önce veritabanı, bulunamazsa FotMob günlük listesi. Bulunamazsa None;
    yazmayı asla engellemez. İşlem (transaction) dışında çağrılır: iddaa_event_id sütunu yoksa sorgu hata verirdi ve açık işlemi bozardı."""
    sonuc = []
    for b in bacaklar:
        mac_id = {"v": None}

        def yedek(bacak, _m=mac_id):
            e, d, m = fotmob_takim_kimlikleri(gun_getir, bacak)
            _m["v"] = m
            return e, d, m
        try:
            ev_id, dep_id = takim_kimlikleri(execute_query, {"fotmob_match_id": b.get("fotmob_match_id"), "iddaa_event_id": b.get("iddaa_event_id"),
                                                             "ev": b["ev"], "dep": b["dep"], "mac_zamani": _naive_utc(b["mac_zamani"])}, yedek=yedek)
        except Exception:
            ev_id, dep_id = None, None
        sonuc.append({**b, "ev_takim_id": ev_id, "dep_takim_id": dep_id, "fotmob_match_id": b.get("fotmob_match_id") or mac_id["v"]})
    return sonuc


def _naive_utc(z: Any):
    from datetime import datetime, timezone
    d = z if isinstance(z, datetime) else datetime.fromisoformat(str(z).replace("Z", "+00:00"))
    return d.astimezone(timezone.utc).replace(tzinfo=None) if d.tzinfo else d


def _bacaklari_yaz(kupon_id: int, bacaklar: List[Dict[str, Any]]) -> None:
    for i, b in enumerate(bacaklar):
        execute_insert(
            """INSERT INTO greydb.kupon_bacaklari (kupon_id, sira, iddaa_event_id, fotmob_match_id, ev, dep, lig, mac_zamani, bahis_turu, secim, oran, sonuc,
                                                   ev_takim_id, dep_takim_id, kisa_nedenler)
               VALUES (:kid, :sira, :iddaa, :fotmob, :ev, :dep, :lig, CAST(:zaman AS timestamptz) AT TIME ZONE 'utc', :tur, :secim, :oran, :sonuc, :evt, :dept,
                       CAST(:kisa AS jsonb))""",
            {"kid": kupon_id, "sira": i, "iddaa": b["iddaa_event_id"], "fotmob": b["fotmob_match_id"], "ev": b["ev"], "dep": b["dep"], "lig": b["lig"],
             "zaman": b["mac_zamani"], "tur": b["bahis_turu"], "secim": b["secim"], "oran": b["oran"], "sonuc": b["sonuc"],
             "evt": b.get("ev_takim_id"), "dept": b.get("dep_takim_id"), "kisa": json.dumps(b.get("kisa_nedenler") or [])},
        )


def db_getir(kupon_id: int) -> Optional[Dict[str, Any]]:
    satir = execute_query("SELECT * FROM greydb.kuponlar WHERE id = :id", {"id": kupon_id})
    if not satir:
        return None
    return _kupon_satiri(satir[0], execute_query("SELECT * FROM greydb.kupon_bacaklari WHERE kupon_id = :id", {"id": kupon_id}))


@_yazma
def db_ekle(k: Dict[str, Any], email: str) -> Dict[str, Any]:
    _takim_sutunlarini_hazirla()
    _sadece_sutunu_hazirla()
    k = {**k, "bacaklar": _takimli(k["bacaklar"])}
    with transaction():
        yayin = "COALESCE(CAST(:planli AS timestamp), now() AT TIME ZONE 'utc')" if k["durum"] == "yayinda" else "NULL"
        satir = execute_insert(
            f"""INSERT INTO greydb.kuponlar (seviye, durum, zamanlama, one_cikan, sistem_k, nedenler, ana_risk, yorum, sinyal, risk_seviyesi,
                    toplam_oran, en_yuksek_odeme, kombinasyon_sayisi, olusturan_email, sadece_email, yayin_zamani)
                VALUES (:seviye, :durum, :zamanlama, :one_cikan, :sistem_k, CAST(:nedenler AS jsonb), :ana_risk, :yorum, :sinyal, :risk,
                    :toplam, :odeme, :komb, :email, :sadece, {yayin}) RETURNING id""",
            {"seviye": k["seviye"], "durum": k["durum"], "zamanlama": k["zamanlama"], "one_cikan": k["one_cikan"], "sistem_k": k["sistem_k"],
             "nedenler": json.dumps(k["nedenler"]), "ana_risk": k["ana_risk"], "yorum": k["yorum"], "sinyal": k["sinyal"], "risk": k["risk_seviyesi"],
             "toplam": k["toplam_oran"], "odeme": k["en_yuksek_odeme"], "komb": k["kombinasyon_sayisi"], "email": email, "sadece": k.get("sadece_email"), "planli": k.get("planli_yayin")},
        )
        _bacaklari_yaz(satir["id"], k["bacaklar"])
    return db_getir(satir["id"])


def db_liste(filtre: Dict[str, Any]):
    anahtar = tuple(sorted((k, str(v)) for k, v in filtre.items()))
    simdi = time.monotonic()
    var = _liste_onbellek.get(anahtar)
    if var and var[0] > simdi:
        return copy.deepcopy(var[1])
    sonuc = _db_liste_ham(filtre)
    if len(_liste_onbellek) >= _LISTE_EN_FAZLA:
        _liste_onbellek.clear()
    _liste_onbellek[anahtar] = (simdi + _LISTE_OMRU_SN, copy.deepcopy(sonuc))
    return sonuc


def _db_liste_ham(filtre: Dict[str, Any]):
    kosul, p = ["1=1"], {"limit": filtre.get("limit", 20), "offset": filtre.get("offset", 0)}
    if filtre.get("ozel_filtre"):
        _sadece_sutunu_hazirla()
        kosul.append("(sadece_email IS NULL OR lower(sadece_email) = :istek)"); p["istek"] = filtre.get("istek_email")
    if filtre.get("durum"):
        kosul.append("durum = :durum"); p["durum"] = filtre["durum"]
    if filtre.get("seviye"):
        kosul.append("seviye = :seviye"); p["seviye"] = filtre["seviye"]
    if filtre.get("one_cikan") is not None:
        kosul.append("one_cikan = :one"); p["one"] = filtre["one_cikan"]
    if filtre.get("yazar"):
        kosul.append("lower(olusturan_email) = :yazar"); p["yazar"] = filtre["yazar"]
    if filtre.get("yayinlanmis"):
        kosul.append("(yayin_zamani IS NULL OR yayin_zamani <= (now() AT TIME ZONE 'utc'))")      # zamanlı kupon saatine kadar üyeye görünmez
    if filtre.get("sonuclanmis") is True:
        kosul.append("sonuc IS NOT NULL")
    elif filtre.get("sonuclanmis") is False:
        kosul.append("sonuc IS NULL")
    nerede = " AND ".join(kosul)
    toplam = execute_query(f"SELECT count(*) AS n FROM greydb.kuponlar WHERE {nerede}", {k: v for k, v in p.items() if k not in ("limit", "offset")})[0]["n"]
    satirlar = execute_query(
        f"SELECT * FROM greydb.kuponlar WHERE {nerede} ORDER BY COALESCE(yayin_zamani, olusturma) DESC, id DESC LIMIT :limit OFFSET :offset", p)
    if not satirlar:
        return [], toplam
    bac = execute_query("SELECT * FROM greydb.kupon_bacaklari WHERE kupon_id = ANY(:ids)", {"ids": [s["id"] for s in satirlar]})
    return [_kupon_satiri(s, [b for b in bac if b["kupon_id"] == s["id"]]) for s in satirlar], toplam


@_yazma
def db_guncelle(kupon_id: int, k: Dict[str, Any]) -> Dict[str, Any]:
    _takim_sutunlarini_hazirla()
    _sadece_sutunu_hazirla()
    k = {**k, "bacaklar": _takimli(k["bacaklar"])}
    with transaction():
        execute_insert(
            """UPDATE greydb.kuponlar SET seviye=:seviye, durum=:durum, zamanlama=:zamanlama, one_cikan=:one_cikan, sistem_k=:sistem_k,
                   nedenler=CAST(:nedenler AS jsonb), ana_risk=:ana_risk, yorum=:yorum, sinyal=:sinyal, risk_seviyesi=:risk,
                   toplam_oran=:toplam, en_yuksek_odeme=:odeme, kombinasyon_sayisi=:komb, guncelleme=(now() AT TIME ZONE 'utc'),
                   sadece_email = CASE WHEN :sadece_verildi THEN :sadece ELSE sadece_email END,
                   yayin_zamani = CASE WHEN :durum <> 'yayinda' THEN yayin_zamani
                                       WHEN :verildi AND CAST(:planli AS timestamp) IS NOT NULL THEN CAST(:planli AS timestamp)
                                       WHEN yayin_zamani IS NULL OR (:verildi AND yayin_zamani > (now() AT TIME ZONE 'utc')) THEN (now() AT TIME ZONE 'utc')
                                       ELSE yayin_zamani END
               WHERE id=:id""",
            {"id": kupon_id, "seviye": k["seviye"], "durum": k["durum"], "zamanlama": k["zamanlama"], "one_cikan": k["one_cikan"], "sistem_k": k["sistem_k"],
             "nedenler": json.dumps(k["nedenler"]), "ana_risk": k["ana_risk"], "yorum": k["yorum"], "sinyal": k["sinyal"], "risk": k["risk_seviyesi"],
             "toplam": k["toplam_oran"], "odeme": k["en_yuksek_odeme"], "komb": k["kombinasyon_sayisi"],
             "planli": k.get("planli_yayin"), "verildi": bool(k.get("planli_verildi")),
             "sadece": k.get("sadece_email"), "sadece_verildi": bool(k.get("sadece_verildi"))},
        )
        execute_insert("DELETE FROM greydb.kupon_bacaklari WHERE kupon_id = :id", {"id": kupon_id})
        _bacaklari_yaz(kupon_id, k["bacaklar"])
        _sonucu_yeniden_hesapla(kupon_id)
    return db_getir(kupon_id)


@_yazma
def db_sil(kupon_id: int) -> bool:
    return execute_insert("DELETE FROM greydb.kuponlar WHERE id = :id RETURNING id", {"id": kupon_id}) is not None


def _sonucu_yeniden_hesapla(kupon_id: int) -> None:
    k = execute_query("SELECT sistem_k FROM greydb.kuponlar WHERE id = :id", {"id": kupon_id})[0]
    bac = [{"oran": float(b["oran"]), "sonuc": b["sonuc"]} for b in execute_query("SELECT oran, sonuc FROM greydb.kupon_bacaklari WHERE kupon_id = :id", {"id": kupon_id})]
    o = kupon_ozeti(bac, k["sistem_k"]) if bac else {"sonuc": "pending", "odeme": None}
    belli = o["sonuc"] in ("won", "lost", "void")
    execute_insert(
        "UPDATE greydb.kuponlar SET sonuc = :s, odeme = :o, sonuc_zamani = CASE WHEN :s IS NULL THEN NULL ELSE COALESCE(sonuc_zamani, now() AT TIME ZONE 'utc') END, "
        "guncelleme = (now() AT TIME ZONE 'utc') WHERE id = :id",
        {"id": kupon_id, "s": o["sonuc"] if belli else None, "o": o.get("odeme") if belli else None},
    )


@_yazma
def db_bacak_sonucu(kupon_id: int, bacak_id: int, sonuc: str, kaynak: str = "elle") -> Optional[Dict[str, Any]]:
    with transaction():
        s = execute_insert(
            "UPDATE greydb.kupon_bacaklari SET sonuc = :s, sonuc_kaynagi = :k, sonuc_zamani = CASE WHEN :s = 'pending' THEN NULL ELSE (now() AT TIME ZONE 'utc') END "
            "WHERE id = :b AND kupon_id = :id RETURNING id",
            {"s": sonuc, "k": None if sonuc == "pending" else kaynak, "b": bacak_id, "id": kupon_id},
        )
        if s is None:
            return None
        _sonucu_yeniden_hesapla(kupon_id)
    return db_getir(kupon_id)


# ---------------- Uçlar ----------------
class KuponGirdisi(BaseModel):
    model_config = ConfigDict(extra="allow")


class BacakSonucu(BaseModel):
    sonuc: str


# Skorjin adına girilen kuponların yazarı (web ağ geçidi bu adresle yazar).
SKORJIN_EPOSTA = "skorjin@greysportstv.com"


def _cikti(kupon: Dict[str, Any], k: "Kimlik") -> Dict[str, Any]:
    """Seviyeye göre kilitle; editör e-postası yalnız admin'e (gizlilik)."""
    g = kilitle(kupon, k.etkin_seviye)
    g["kaynak"] = "skorjin" if (kupon.get("olusturan_email") or "").strip().lower() == SKORJIN_EPOSTA else "ekip"      # e-posta gizli kalır
    if not k.admin:
        g.pop("olusturan_email", None)
        g.pop("sadece_email", None)
    return g


def _istek_email(k: "Kimlik") -> Optional[str]:
    return (k.email or "").strip().lower() or None


def ozel_gorunur_mu(kupon: Dict[str, Any], k: "Kimlik", ozel_hepsi: bool = False) -> bool:
    """Hesaba özel kupon (sadece_email dolu): yalnız e-postanın sahibine görünür. Yönetici de listede varsayılan GÖRMEZ (bildirim döngüsü yönetici kimliğiyle
    okur; özel kupon herkese bildirim olmasın): ozel_hepsi=True ile (liste ?ozel=true) ya da tek kupon isteğinde görür."""
    sahip = (kupon.get("sadece_email") or "").strip().lower()
    if not sahip:
        return True
    if k.admin:
        return ozel_hepsi
    return _istek_email(k) == sahip


def _hata(e: KuponHatasi):
    return HTTPException(status_code=422, detail={"alan": e.alan, "mesaj": e.mesaj})


@router.post("/kuponlar", status_code=201)
def kupon_olustur(govde: KuponGirdisi, request: Request):
    k = admin_gerek(request)
    if not k.email:
        raise HTTPException(status_code=400, detail="X-Kullanici-Email gerekli")
    try:
        temiz = dogrula_olustur(govde.model_dump(), siki=True)
    except KuponHatasi as e:
        raise _hata(e)
    return _cikti(db_ekle(temiz, k.email), k)


@router.get("/kuponlar")
def kupon_listele(request: Request, durum: Optional[str] = None, seviye: Optional[str] = None, one_cikan: Optional[bool] = None,
                        sonuclanmis: Optional[bool] = None, ozel: bool = False, sayfa: int = Query(1, ge=1), sayfa_boyutu: int = Query(20, ge=1, le=100)):
    k = kimlik(request)
    filtre = {"durum": durum if k.admin else "yayinda", "yayinlanmis": None if k.admin else True, "seviye": seviye if seviye in SEVIYELER else None, "one_cikan": one_cikan,
              "sonuclanmis": sonuclanmis, "limit": sayfa_boyutu, "offset": (sayfa - 1) * sayfa_boyutu}
    if not (k.admin and ozel):         # yönetici ?ozel=true demedikçe özel kuponlar listeye girmez (üyede yalnız kendi özel kuponu)
        filtre.update({"ozel_filtre": True, "istek_email": None if k.admin else _istek_email(k)})
    items, toplam = db_liste(filtre)
    return {"items": [_cikti(i, k) for i in items if (k.admin or gorunur_mu(i, k.seviye)) and ozel_gorunur_mu(i, k, ozel_hepsi=k.admin and ozel)], "total": toplam, "sayfa": sayfa, "sayfa_boyutu": sayfa_boyutu}


@router.get("/kuponlar/{kupon_id}")
def kupon_getir(kupon_id: int, request: Request):
    k = kimlik(request)
    kupon = db_getir(kupon_id)
    if kupon is None or not (k.admin or (gorunur_mu(kupon, k.seviye) and ozel_gorunur_mu(kupon, k))):
        raise HTTPException(status_code=404, detail="Kupon bulunamadı")      # başkasının özel kuponu: varlığı da belli olmasın
    return _cikti(kupon, k)


@router.put("/kuponlar/{kupon_id}")
def kupon_guncelle(kupon_id: int, govde: KuponGirdisi, request: Request):
    yazar = admin_gerek(request)
    mevcut = db_getir(kupon_id)
    if mevcut is None:
        raise HTTPException(status_code=404, detail="Kupon bulunamadı")
    girdi = govde.model_dump()
    tam = "bacaklar" in girdi          # tam güncelleme yayın zorunluluklarına tabidir; yalnız üst bilgi (ör. durum) değişikliği değil
    if not tam:        # yalnız üst bilgi: mevcut bacaklar (sonuçlarıyla) korunur
        girdi = {**{a: mevcut[a] for a in ("seviye", "durum", "zamanlama", "one_cikan", "sistem_k", "nedenler", "ana_risk", "yorum", "sinyal", "risk_seviyesi")},
                 **girdi, "bacaklar": mevcut["bacaklar"]}
    if "sadece_email" not in girdi:        # yönetici formu bu alanı bilmez: gönderilmediyse mevcut gizlilik korunur (kupon yanlışlıkla herkese açılmasın)
        girdi["sadece_email"] = mevcut.get("sadece_email")
    elif any(b["sonuc"] != "pending" for b in mevcut["bacaklar"]):
        raise HTTPException(status_code=409, detail="Sonuçlanmış bacağı olan kuponun bacakları değiştirilemez")
    try:
        temiz = dogrula_olustur(girdi, siki=tam)
    except KuponHatasi as e:
        raise _hata(e)
    return _cikti(db_guncelle(kupon_id, temiz), yazar)


@router.delete("/kuponlar/{kupon_id}")
def kupon_sil(kupon_id: int, request: Request):
    admin_gerek(request)
    if not db_sil(kupon_id):
        raise HTTPException(status_code=404, detail="Kupon bulunamadı")
    return {"silindi": kupon_id}


@router.post("/kuponlar/{kupon_id}/bacaklar/{bacak_id}/sonuc")
def bacak_sonucu_isaretle(kupon_id: int, bacak_id: int, govde: BacakSonucu, request: Request):
    yazar = admin_gerek(request)
    if govde.sonuc not in ("pending", "won", "lost", "void"):
        raise HTTPException(status_code=422, detail={"alan": "sonuc", "mesaj": "pending, won, lost ya da void olmalı"})
    kupon = db_bacak_sonucu(kupon_id, bacak_id, govde.sonuc)
    if kupon is None:
        raise HTTPException(status_code=404, detail="Kupon ya da bacak bulunamadı")
    return _cikti(kupon, yazar)

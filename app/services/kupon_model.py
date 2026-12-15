"""Kupon modeli (saf fonksiyonlar): girdi doğrulama, oran hesabı, sonuç özeti, üyelik seviyesine göre kilit.

Seviyeler birikimli: Elit = Açık + Bayi + Elit görür; Bayi = Açık + Bayi; Açık/giriş yok = yalnız Açık.
Kilitli kuponda maç bilgisi (takımlar, lig, saat) ve kuponun tuttu/yattı sonucu görünür; bahis türü, seçim, oran, neden, ana risk, yorum ve
bacak sonuçları gizlenir (bacak sonucu seçimi ele verirdi).
"""
import copy
from datetime import datetime, timezone
import re
from typing import Any, Dict, List, Optional

from app.services.kupon_hesap import en_yuksek_odeme, kombinasyon_sayisi, kupon_sonucu, toplam_oran

SEVIYELER = ("acik", "bayi", "elit")
DURUMLAR = ("taslak", "yayinda", "arsiv")     # arsiv: yayından kaldırıldı (herkesten gizli); sonuçlanmış kuponlar yayinda kalır, Sonuçlar'da görünür
ZAMANLAMALAR = ("pre", "live")
MAX_BACAK, MAX_NEDEN = 20, 10
MAX_KISA_NEDEN, KISA_NEDEN_KARAKTER = 3, 80     # paylaşım görselinde maç kartının altındaki maddeler
SINYALLER = ("zayif", "orta", "guclu")
RISKLER = ("dusuk", "dusuk-orta", "orta", "orta-yuksek", "yuksek")


class KuponHatasi(ValueError):
    def __init__(self, alan: str, mesaj: str):
        super().__init__(mesaj)
        self.alan, self.mesaj = alan, mesaj


def _metin(v: Any, alan: str, zorunlu: bool = True, azami: int = 200) -> Optional[str]:
    if v is None or (isinstance(v, str) and not v.strip()):
        if zorunlu:
            raise KuponHatasi(alan, "boş olamaz")
        return None
    if not isinstance(v, str):
        raise KuponHatasi(alan, "metin olmalı")
    v = v.strip()
    if len(v) > azami:
        raise KuponHatasi(alan, f"en fazla {azami} karakter")
    return v


def _zaman(v: Any, alan: str) -> str:
    try:
        s = str(v)
        datetime.fromisoformat(s.replace("Z", "+00:00"))
        return s
    except Exception:
        raise KuponHatasi(alan, "geçerli bir tarih-saat olmalı (ISO)")


def _kisa_nedenler(v: Any, alan: str) -> List[str]:
    if v is None:
        return []
    if not isinstance(v, list) or any(not isinstance(x, str) for x in v):
        raise KuponHatasi(alan, "madde listesi (her madde metin) olmalı")
    maddeler = [_metin(x, alan, azami=KISA_NEDEN_KARAKTER) for x in v if x.strip()]
    if len(maddeler) > MAX_KISA_NEDEN:
        raise KuponHatasi(alan, f"en fazla {MAX_KISA_NEDEN} madde")
    return maddeler


def _bacak(b: Dict[str, Any], i: int) -> Dict[str, Any]:
    p = f"bacaklar[{i}]"
    oran = b.get("oran")
    if isinstance(oran, bool) or not isinstance(oran, (int, float)) or not (0 < oran <= 1000):
        raise KuponHatasi(f"{p}.oran", "0 ile 1000 arasında bir sayı olmalı")
    return {
        "iddaa_event_id": b.get("iddaa_event_id"), "fotmob_match_id": b.get("fotmob_match_id"),
        "ev": _metin(b.get("ev"), f"{p}.ev"), "dep": _metin(b.get("dep"), f"{p}.dep"), "lig": _metin(b.get("lig"), f"{p}.lig", zorunlu=False),
        "mac_zamani": _zaman(b.get("mac_zamani"), f"{p}.mac_zamani"),
        "bahis_turu": _metin(b.get("bahis_turu"), f"{p}.bahis_turu"), "secim": _metin(b.get("secim"), f"{p}.secim"), "oran": round(float(oran), 2),
        "sonuc": b.get("sonuc") if b.get("sonuc") in ("pending", "won", "lost", "void") else "pending",
        "kisa_nedenler": _kisa_nedenler(b.get("kisa_nedenler"), f"{p}.kisa_nedenler"),
    }


def _utc_naif(v: Any) -> datetime:
    d = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    return d.astimezone(timezone.utc).replace(tzinfo=None) if d.tzinfo else d


def _planli_yayin(v: Any) -> Optional[str]:
    """Zamanlı yayın saati: boşsa None (hemen); değilse UTC'ye çevrilmiş, saat dilimsiz ISO. Saat dilimsiz gelen değer UTC sayılır."""
    if v in (None, ""):
        return None
    try:
        return _utc_naif(v).isoformat(timespec="seconds")
    except Exception:
        raise KuponHatasi("yayin_zamani", "geçerli bir tarih-saat olmalı (ISO)")


def yayinlandi_mi(kupon: Dict[str, Any], simdi: Optional[datetime] = None) -> bool:
    """Yayın saati geldi mi: zamanlı kupon (yayin_zamani ileride) saatine kadar üyeye görünmez. Saat yoksa ya da okunamıyorsa yayında sayılır."""
    z = kupon.get("yayin_zamani")
    if not z:
        return True
    try:
        return _utc_naif(z) <= (simdi or datetime.now(timezone.utc).replace(tzinfo=None))
    except ValueError:
        return True


_EPOSTA = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def _sadece_email(v: Any) -> Optional[str]:
    """Hesaba özel kupon: yalnız bu e-postanın sahibi görür (geçici demo, ör. mağaza incelemesi). Boş/None = herkese açık. Küçük harfe çevrilir."""
    if v is None:
        return None
    if not isinstance(v, str):
        raise KuponHatasi("sadece_email", "e-posta adresi (metin) olmalı")
    e = v.strip().lower()
    if not e:
        return None
    if len(e) > 254 or not _EPOSTA.match(e):
        raise KuponHatasi("sadece_email", "geçerli bir e-posta adresi olmalı")
    return e


def dogrula_olustur(g: Dict[str, Any], siki: bool = False) -> Dict[str, Any]:
    """İstemci girdisini doğrular, temizler ve hesaplanan alanları (oran, kombinasyon) sunucuda ekler. Hata: KuponHatasi(alan, mesaj).
    siki=True ve durum 'yayinda' ise yayın zorunlulukları da aranır: ana risk, sinyal gücü, risk seviyesi (admin formuyla aynı kurallar)."""
    if g.get("seviye") not in SEVIYELER:
        raise KuponHatasi("seviye", f"{', '.join(SEVIYELER)} olmalı")
    durum = g.get("durum", "taslak")
    if durum not in DURUMLAR:
        raise KuponHatasi("durum", f"{', '.join(DURUMLAR)} olmalı")
    zaman = g.get("zamanlama", "pre")
    if zaman not in ZAMANLAMALAR:
        raise KuponHatasi("zamanlama", "pre ya da live olmalı")
    ham = g.get("bacaklar")
    if not isinstance(ham, list) or not (1 <= len(ham) <= MAX_BACAK):
        raise KuponHatasi("bacaklar", f"1 ile {MAX_BACAK} arasında bacak olmalı")
    bacaklar = [_bacak(b, i) for i, b in enumerate(ham)]
    anahtarlar = [("id", b["iddaa_event_id"]) if b["iddaa_event_id"] else ("ad", b["ev"].lower(), b["dep"].lower(), b["mac_zamani"]) for b in bacaklar]
    if len(set(anahtarlar)) != len(anahtarlar):
        raise KuponHatasi("bacaklar", "Aynı maçtan birden fazla bacak eklenemez")
    k = g.get("sistem_k")
    if k is not None and (isinstance(k, bool) or not isinstance(k, int) or not (2 <= k <= len(bacaklar) - 1)):
        raise KuponHatasi("sistem_k", "2 ile bacak sayısı-1 arasında olmalı (kombine için boş bırakın)")
    ham_nedenler = g.get("nedenler", [])
    if not isinstance(ham_nedenler, list) or any(not isinstance(x, str) for x in ham_nedenler):
        raise KuponHatasi("nedenler", "madde listesi (her madde metin) olmalı")
    nedenler = [_metin(x, "nedenler", azami=300) for x in ham_nedenler if x.strip()]
    if len(nedenler) > MAX_NEDEN:
        raise KuponHatasi("nedenler", f"en fazla {MAX_NEDEN} madde")
    if g.get("sinyal") is not None and g["sinyal"] not in SINYALLER:
        raise KuponHatasi("sinyal", f"{', '.join(SINYALLER)} olmalı")
    if g.get("risk_seviyesi") is not None and g["risk_seviyesi"] not in RISKLER:
        raise KuponHatasi("risk_seviyesi", f"{', '.join(RISKLER)} olmalı")
    ana_risk = _metin(g.get("ana_risk"), "ana_risk", zorunlu=False, azami=500)
    planli = _planli_yayin(g.get("yayin_zamani")) if "yayin_zamani" in g else None
    if planli and durum != "yayinda":
        raise KuponHatasi("yayin_zamani", "Zamanlı yayın için kupon yayına alınmalı")
    if siki and durum == "yayinda":
        if not ana_risk:
            raise KuponHatasi("ana_risk", "Yayınlamak için ana risk gerekli")
        if not g.get("sinyal"):
            raise KuponHatasi("sinyal", "Yayınlamak için sinyal gücü gerekli")
        if not g.get("risk_seviyesi"):
            raise KuponHatasi("risk_seviyesi", "Yayınlamak için risk seviyesi gerekli")
    return {
        "seviye": g["seviye"], "durum": durum, "zamanlama": zaman, "one_cikan": bool(g.get("one_cikan", False)),
        "sistem_k": k, "nedenler": nedenler, "ana_risk": ana_risk,
        "yorum": _metin(g.get("yorum"), "yorum", zorunlu=False, azami=4000), "sinyal": g.get("sinyal"), "risk_seviyesi": g.get("risk_seviyesi"),
        "bacaklar": bacaklar,
        # Zamanlı yayın: girdi yayin_zamani gönderdiyse (None = hemen) onu uygular; göndermediyse mevcut yayın saati korunur.
        "planli_verildi": "yayin_zamani" in g, "planli_yayin": planli,
        "sadece_email": _sadece_email(g.get("sadece_email")), "sadece_verildi": "sadece_email" in g,
        "toplam_oran": toplam_oran([{"odds": b["oran"]} for b in bacaklar]) if k is None else None,
        "en_yuksek_odeme": en_yuksek_odeme([{"odds": b["oran"]} for b in bacaklar], k),
        "kombinasyon_sayisi": 1 if k is None else kombinasyon_sayisi(len(bacaklar), k),
    }


def kupon_ozeti(bacaklar: List[Dict[str, Any]], sistem_k: Optional[int]) -> Dict[str, Any]:
    """Bacak sonuçlarından kupon sonucu ve ödeme (kupon_hesap.kupon_sonucu'nun bacak şemasına uyarlaması)."""
    return kupon_sonucu([{"odds": b["oran"], "result": b["sonuc"]} for b in bacaklar], sistem_k)


def seviye_yeter(kupon_seviyesi: str, uye_seviyesi: Optional[str]) -> bool:
    return SEVIYELER.index(uye_seviyesi if uye_seviyesi in SEVIYELER else "acik") >= SEVIYELER.index(kupon_seviyesi)


def gorunur_mu(kupon: Dict[str, Any], uye_seviyesi: Optional[str]) -> bool:
    return kupon.get("durum") == "yayinda" and yayinlandi_mi(kupon)


# Kilitli görünüm: kupon (toplam) oranı ve maç adları görünür. Tercih, tek tek oran, gerekçe ve yorum gizli.
_GIZLI_KUPON = ("nedenler", "ana_risk", "yorum", "en_yuksek_odeme", "odeme", "sinyal", "risk_seviyesi")
_GIZLI_BACAK = ("bahis_turu", "secim", "oran", "sonuc", "iddaa_event_id", "fotmob_match_id", "kisa_nedenler")


def kilitle(kupon: Dict[str, Any], uye_seviyesi: Optional[str]) -> Dict[str, Any]:
    """Görüntüleyenin seviyesine göre kuponun görünümü. Girdiyi değiştirmez.

    uye_seviyesi: None = siteye girmemiş ziyaretçi, "acik" = giriş yapmış üye, "bayi"/"elit" = üstü.
    - Seviyesi yetenler tam görür. Ziyaretçi, SONUÇLANMAMIŞ kuponların hiçbirini (Açık dahil) tam göremez; sonuçlanmış Açık kuponları görür (şeffaflık).
    - Kilitli görünümde kupon (toplam) oranı, maç adları ve maç sayısı görünür; tercihler, tek tek oranlar, gerekçe ve yorum gizlidir.
    """
    k = copy.deepcopy(kupon)
    k["bacak_sayisi"] = len(k.get("bacaklar", []))
    sonuclandi = k.get("sonuc") is not None
    ziyaretci = uye_seviyesi is None
    if seviye_yeter(k["seviye"], uye_seviyesi) and not (ziyaretci and not sonuclandi):
        k["kilitli"] = False
        return k
    k["kilitli"] = True
    for a in _GIZLI_KUPON:
        k[a] = None
    for b in k.get("bacaklar", []):
        for a in _GIZLI_BACAK:
            b[a] = None
    return k

"""Günün maçları: web ve mobilin ORTAK, hazır veri kaynağı. UI mantığı dışındaki her şey burada: takip ligi kuralları, gizli/dışlanan ligler,
durum sınıflandırma, gruplama ve sıralama, sayılar, ülke ve takım adı çevirisi, saat ve gün etiketleri. İstemciler yalnızca çizer ve
kendi arayüz durumunu (seçili gün, seçili çip) tutar. (Eskiden web'in `grupla.ts` / `ligler.ts` dosyalarındaydı; buraya taşındı.)

Saf fonksiyonlar (ağ ve veritabanı yok); veri toplama `app/routers/maclar.py`'dadır. Tüm gün/saat hesabı Türkiye saatiyle.
"""
import re
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from app.services.maclar_adlari import ULKE_ADLARI, ULKE_BAYRAKLARI, ULKE_TAKIM_ADLARI
from app.services.tracked_leagues_seed import SEED

TSI = ZoneInfo("Europe/Istanbul")
GUN_ADLARI = ["Pzt", "Sal", "Çar", "Per", "Cum", "Cmt", "Paz"]
AY_ADLARI = ["Oca", "Şub", "Mar", "Nis", "May", "Haz", "Tem", "Ağu", "Eyl", "Eki", "Kas", "Ara"]
DURUM_FILTRELERI = ("tumu", "canli", "biten", "yaklasan")

# Kadın, gençlik ve alt yaş turnuvaları takip kapsamı dışındadır.
_DISLA = re.compile(r"women|\(w\)|femenil|femenin|féminin|\bu-?\d{2}\b|youth|reserves?", re.I)

# Karar: bu iki lig sayfada hiç görünmez (adı yanıltıcı, kullanıcıyı şaşırtıyor).
def lig_gizli(m: dict) -> bool:
    lig = m.get("league") or ""
    ulke = m.get("country")
    return (ulke == "RUS" and re.fullmatch(r"premier league", lig, re.I) is not None) or (
        ulke == "BOL" and re.search(r"primera divisi[oó]n", lig, re.I) is not None
    )


# FotMob yeni sezonda bazı liglere sezonluk kimlik verir (1000001862 gibi): kimlikle eşleşme kopar. Kuralda ad kalıbı yoksa büyük ligler ülke + adla da tanınır.
_AD_YEDEGI = {
    "super-lig": ("TUR", r"^s[uü]per lig$"),
    "premier-lig": ("ENG", r"^premier league$"),
    "la-liga": ("ESP", r"^la ?liga$"),
    "serie-a": ("ITA", r"^serie a$"),
    "bundesliga": ("GER", r"^bundesliga$"),
    "ligue-1": ("FRA", r"^ligue 1$"),
}


def _kural(s: dict) -> dict:
    return {
        "anahtar": s["anahtar"], "ad": s["ad"], "oncelik": s["oncelik"], "logo_id": s.get("logo_id"),
        "fotmob_ids": list(s.get("fotmob_ids") or []), "ulke": s.get("ulke"), "ad_kalibi": s.get("ad_kalibi"),
    }


# Başlangıç listesiyle aynı kaynak (tracked_leagues_seed.SEED): API boş/erişilemezse sayfa hiçbir koşulda boş açılmaz.
VARSAYILAN_KURALLAR: list[dict] = sorted((_kural(s) for s in SEED), key=lambda k: k["oncelik"])


def _logo_kimligi(s: dict):
    lid = s.get("logo_id")
    if isinstance(lid, int) and lid > 0:
        return lid
    return next((v["logo_id"] for v in VARSAYILAN_KURALLAR if v["anahtar"] == s.get("anahtar")), None)


def kurallari_coz(yanit) -> list[dict]:
    """tracked-leagues yanıtını kurallara çevirir; boş/bozuk yanıtta varsayılanı verir, bozuk regex'li ya da eksik satırı atlar."""
    liste = (yanit or {}).get("leagues") if isinstance(yanit, dict) else None
    if not isinstance(liste, list) or not liste:
        return VARSAYILAN_KURALLAR
    kurallar = []
    for s in liste:
        if not isinstance(s, dict) or not isinstance(s.get("anahtar"), str) or not isinstance(s.get("ad"), str) or not isinstance(s.get("oncelik"), (int, float)):
            continue
        if s.get("ad_kalibi"):
            try:
                re.compile(s["ad_kalibi"], re.I)
            except re.error:
                continue
        kurallar.append({**_kural(s), "logo_id": _logo_kimligi(s)})
    return sorted(kurallar, key=lambda k: k["oncelik"]) if kurallar else VARSAYILAN_KURALLAR


def _ulke_kodu(c):
    return re.sub(r"-\d+$", "", c) if c else None


def takip_ligi(m: dict, kurallar: list[dict]):
    """Takip ettiğimiz lig ise {anahtar, ad, oncelik, logo_id}, değilse None."""
    lig = (m.get("league") or "").strip()
    if lig_gizli(m) or _DISLA.search(m.get("league") or ""):
        return None
    ulke = _ulke_kodu(m.get("country"))
    for k in kurallar:
        id_tutar = m.get("league_id") in (k.get("fotmob_ids") or [])
        if k.get("ad_kalibi"):
            ad_tutar = k.get("ulke") == ulke and re.search(k["ad_kalibi"], lig, re.I) is not None
        else:
            yedek = _AD_YEDEGI.get(k["anahtar"])
            ad_tutar = yedek is not None and yedek[0] == ulke and re.search(yedek[1], lig, re.I) is not None
        if id_tutar or ad_tutar:
            return {"anahtar": k["anahtar"], "ad": k["ad"], "oncelik": k["oncelik"], "logo_id": k.get("logo_id")}
    return None


ERKEN_BASLADI_PAYI_SN = 10 * 60        # "başladı" işareti, başlama saatinden en fazla bu kadar önce kabul edilir (saat farkı payı)
EN_UZUN_MAC_SN = 4 * 3600              # uzatma + penaltı dahil bir maç bundan uzun sürmez; sonrası bayat işaret sayılır


def durumu(m: dict, simdi: datetime | None = None) -> str:
    """`simdi` verilirse kaynağın bayat "başladı" işareti düzeltilir: başlama saatine çok varken canlı sayılmaz (yaklasan), 4 saati geçmişse canlı kalmaz (biten)."""
    # FotMob ertelemede de cancelled:true verir; ayırt eden status_id 5 ("PP")
    if m.get("cancelled"):
        return "ertelendi" if m.get("status_id") == 5 else "iptal"
    if m.get("finished"):
        return "biten"
    if m.get("started"):
        if simdi is not None:
            fark = simdi.timestamp() - _kickoff_ms_sn(m)
            if fark < -ERKEN_BASLADI_PAYI_SN:
                return "yaklasan"
            if fark > EN_UZUN_MAC_SN:
                return "biten"
        return "canli"
    return "yaklasan"


def _kickoff_ms_sn(m: dict) -> float:
    try:
        return datetime.fromisoformat(str(m.get("kickoff")).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return float("nan")   # saat okunamazsa kıyaslar yanlış çıkar, işaret olduğu gibi kalır


def bayat_duzelt(m: dict, simdi: datetime) -> dict:
    """Maçın bayat başladı işaretini düzeltilmiş bir kopya olarak verir; geri kalan her yer durumu yeniden hesaplamadan okur."""
    d = durumu(m, simdi)
    if d == "yaklasan" and m.get("started") and not m.get("finished"):
        return {**m, "started": False}
    if d == "biten" and not m.get("finished"):
        return {**m, "finished": True}
    return m


def _kickoff_ms(m: dict) -> float:
    try:
        return datetime.fromisoformat(str(m.get("kickoff")).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return float("inf")


def grupla(maclar: list[dict], filtre: str, kurallar: list[dict]) -> dict:
    """İki gruba böler: takip ligleri (sabit öncelik sırası) ve diğer ligler (maç sayısı, sonra ad). Sayılar durum filtresinden bağımsızdır."""
    gorunur = [m for m in maclar if not lig_gizli(m)]
    sayilar = {"tumu": len(gorunur), "canli": 0, "biten": 0, "yaklasan": 0}
    takip: dict[str, dict] = {}
    diger: dict[str, dict] = {}
    for m in gorunur:
        d = durumu(m)
        if d in ("canli", "biten", "yaklasan"):
            sayilar[d] += 1
        if filtre != "tumu" and d != filtre:       # iptal ve ertelenenler yalnızca "Tümü"nde görünür
            continue
        t = takip_ligi(m, kurallar)
        hedef = takip if t else diger
        anahtar = t["anahtar"] if t else f"{m.get('country') or ''}|{m.get('league_id')}"
        g = hedef.get(anahtar)
        if g is None:
            g = {
                "anahtar": anahtar, "ad": t["ad"] if t else m.get("league"), "ulke": m.get("country"), "oncelik": t["oncelik"] if t else 999,
                "logo_id": t["logo_id"] if t else None, "takipli": t is not None, "maclar": [],
            }
            hedef[anahtar] = g
        g["maclar"].append(m)
    for g in [*takip.values(), *diger.values()]:
        g["maclar"].sort(key=lambda m: (_kickoff_ms(m), m.get("id") or 0))
    return {
        "sayilar": sayilar,
        "takip": sorted(takip.values(), key=lambda g: g["oncelik"]),
        "diger": sorted(diger.values(), key=lambda g: (-len(g["maclar"]), (g["ad"] or "").casefold())),
    }


def lig_adi_tr(ad: str) -> str:
    """Kaynak lig adları İngilizce gelir: "UEFA Nations League A Grp. 2" -> "UEFA Uluslar Ligi A · Grup 2". Yalnız görünüm için."""
    ad = re.sub(r"\bNations League\b", "Uluslar Ligi", ad or "")
    return re.sub(r"\s*Grp\.?\s*(\d+)\s*$", r" · Grup \1", ad, flags=re.I)


def uluslararasi_mi(ulke) -> bool:
    return ulke == "International" or (ulke is not None and ulke.split("-")[0] == "INT")


def ulke_adi(kod) -> str | None:
    if not kod:
        return None
    k = _ulke_kodu(kod).upper()
    if k == "INT":
        return "Uluslararası"
    return ULKE_ADLARI.get(k, k)


def bayrak_yolu(kod) -> str | None:
    """Ülke bayrağının site yolu ("/flags/tr.png"); uluslararası ve bilinmeyen kodlarda None."""
    if not kod:
        return None
    iso = ULKE_BAYRAKLARI.get(_ulke_kodu(kod).upper())
    return f"/flags/{iso}.png" if iso else None


def lig_logo_yolu(logo_id) -> str | None:
    """Lig logosunun site yolu ("/league-logos/71.png"); lig kimliği yoksa None."""
    return f"/league-logos/{logo_id}.png" if isinstance(logo_id, int) and logo_id > 0 else None


# ---- Tarih (her şey Türkiye saatiyle) ----
_TARIH = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def tarih_gecerli(s: str) -> bool:
    if not isinstance(s, str) or not _TARIH.match(s):
        return False
    try:
        return date.fromisoformat(s).isoformat() == s
    except ValueError:
        return False


def bugun_tsi(simdi: datetime | None = None) -> str:
    return (simdi or datetime.now(timezone.utc)).astimezone(TSI).date().isoformat()


def gun_ekle(s: str, n: int) -> str:
    return (date.fromisoformat(s) + timedelta(days=n)).isoformat()


def tarihi_sinirla(tarih: str, bugun: str, ileri: int) -> str:
    """Tarih bugünden `ileri` günden fazla ileriyse en ileri güne çeker (geçmiş serbesttir)."""
    en_ileri = gun_ekle(bugun, ileri)
    return en_ileri if tarih > en_ileri else tarih


def serit_etiketi(s: str, bugun: str) -> dict:
    d = date.fromisoformat(s)
    fark = (d - date.fromisoformat(bugun)).days
    ust = "Bugün" if fark == 0 else "Dün" if fark == -1 else "Yarın" if fark == 1 else GUN_ADLARI[d.weekday()]
    return {"ust": ust, "alt": f"{d.day} {AY_ADLARI[d.month - 1]}"}


def gun_seridi(bugun: str, gecmis: int, ileri: int) -> list[dict]:
    return [{"tarih": gun_ekle(bugun, i), **serit_etiketi(gun_ekle(bugun, i), bugun)} for i in range(-gecmis, ileri + 1)]


def saat_tsi(iso: str) -> str:
    try:
        return datetime.fromisoformat(str(iso).replace("Z", "+00:00")).astimezone(TSI).strftime("%H:%M")
    except ValueError:
        return ""


def _etiket(m: dict, d: str) -> str:
    """Satırdaki küçük durum etiketi: canlıda dakika ("D.A." devre arası, dakika yoksa "CANLI"), bitende "MS", diğerlerinde saat."""
    if d == "canli":
        dk = (m.get("live_minute") or "").strip()
        return "CANLI" if not dk else "D.A." if dk == "HT" else dk
    return {"biten": "MS", "iptal": "İptal", "ertelendi": "Ertelendi"}.get(d) or saat_tsi(m.get("kickoff"))


def _takim(t: dict, skor_var: bool, ad_cevir: bool) -> dict:
    ad = t.get("name") or ""
    return {"id": t.get("id"), "ad": ULKE_TAKIM_ADLARI.get(ad, ad) if ad_cevir else ad, "skor": t.get("score") if skor_var else None}


def skorjin_var(m: dict, kurallar: list[dict]) -> bool:
    """Skorjin ile konuşulabilen maç: takip ettiğimiz ligin iptal/ertelenmemiş maçı (sitedeki Skorjin düğmesinin kuralı)."""
    return takip_ligi(m, kurallar) is not None and durumu(m) not in ("iptal", "ertelendi")


def _mac_cikti(m: dict, analiz: set, ad_cevir: bool, takipli: bool) -> dict:
    d = durumu(m)
    skor_var = d in ("canli", "biten")
    return {
        "id": m["id"], "kickoff": m.get("kickoff"), "durum": d, "etiket": _etiket(m, d),
        "ev": _takim(m.get("home") or {}, skor_var, ad_cevir), "dep": _takim(m.get("away") or {}, skor_var, ad_cevir),
        "skorjin": takipli and d not in ("iptal", "ertelendi"),
        "oda": takipli and d not in ("iptal", "ertelendi"),   # Maç Odası girişi: yaklaşanda maç öncesi okuma, canlıda canlı ekran, bitende maç sonu (aynı ekran, /canli ucu)
        "analiz": m["id"] in analiz,       # yayında analizimiz var ("Analiz" rozeti); Skorjin düğmesinden ayrıdır
    }


def _grup_cikti(g: dict, analiz: set) -> dict:
    ad_cevir = uluslararasi_mi(g["ulke"])
    return {
        "anahtar": g["anahtar"], "ad": g["ad"] if g["takipli"] else lig_adi_tr(g["ad"]), "ulke_kodu": g["ulke"], "ulke_ad": ulke_adi(g["ulke"]),
        "oncelik": g["oncelik"], "logo_id": g["logo_id"], "takipli": g["takipli"],
        "bayrak": bayrak_yolu(g["ulke"]), "logo": lig_logo_yolu(g["logo_id"]),     # site yolları: istemci kendi site adresiyle birleştirir
        "maclar": [_mac_cikti(m, analiz, ad_cevir, g["takipli"]) for m in g["maclar"]],
    }


def gun_yaniti(tarih: str, bugun: str, maclar: list[dict], kurallar: list[dict], analiz_idleri: set, durum: str, sadece_skorjin: bool, gecmis: int = 1, ileri: int = 6, simdi: datetime | None = None) -> dict:
    """İstemcinin çizeceği hazır yanıt. `sadece_skorjin`: yalnızca Skorjin ile konuşulabilen maçlar (takip ligi, iptal/ertelenmemiş); sayılar da buna göre."""
    if simdi is not None:
        maclar = [bayat_duzelt(m, simdi) for m in maclar]
    if sadece_skorjin:
        maclar = [m for m in maclar if skorjin_var(m, kurallar)]
    g = grupla(maclar, durum, kurallar)
    diger = [_grup_cikti(x, analiz_idleri) for x in g["diger"]]
    return {
        "tarih": tarih, "bugun": bugun, "gunler": gun_seridi(bugun, gecmis, ileri), "durum": durum, "sayilar": g["sayilar"],
        "takip": [_grup_cikti(x, analiz_idleri) for x in g["takip"]],
        "diger": diger, "diger_mac_sayisi": sum(len(x["maclar"]) for x in diger),
    }

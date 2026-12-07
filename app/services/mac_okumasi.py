"""Maç Odası okuması: Skorjin `/api/v1/prematch/okuma/genel` yanıtını doğrular ve istemcinin çizeceği hazır modele çevirir (saf, testli).
Web'in `okuma/genel.ts` + `okuma/model.ts` (ozetModeli) mantığının Python karşılığı: işaretler, dikkat, sayılar, kısaca, veri saati ve dipnot sunucuda hazırlanır.
Yalnızca herkese açık kısım: tahminler, piyasa özeti ve ayrıntı katmanları bu modelde YOKTUR (üyeye ayrılmıştır)."""
from datetime import datetime
from zoneinfo import ZoneInfo

TSI = ZoneInfo("Europe/Istanbul")
ADET = 3
# (okumadaki satır adı, ekranda etiket)
SAYI_SATIRLARI = [
    ("Beklenen toplam gol", "Beklenen gol"), ("Karşılıklı gol", "Karşılıklı gol"), ("2,5 üst", "2,5 üst"),
    ("Beklenen korner (toplam)", "Beklenen korner"), ("Beklenen şut (toplam)", "Beklenen şut"),
]


def _metin(v) -> bool:
    return isinstance(v, str)


def _sayi(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _metinler(v) -> bool:
    return isinstance(v, list) and all(_metin(x) for x in v)


def _yapi_gecerli(x) -> bool:
    """Yanıt beklenen yapıdaysa True. Kullanılan alanlar sıkı doğrulanır (bozuk yanıt ekrana yansımasın)."""
    if not isinstance(x, dict) or not _sayi(x.get("match_id")) or isinstance(x.get("match_id"), float):
        return False
    if x.get("data_as_of") is not None and not _metin(x.get("data_as_of")):
        return False
    o = x.get("okuma")
    if not isinstance(o, dict):
        return False
    if o.get("baslik") is not None and not _metin(o.get("baslik")):
        return False
    havasi = o.get("havasi")
    if not isinstance(havasi, list) or not all(
        isinstance(e, dict) and _metin(e.get("id")) and _metin(e.get("metin")) and _sayi(e.get("guc")) and isinstance(e.get("olumsuz"), bool) and _metinler(e.get("neden", []))
        for e in havasi
    ):
        return False
    kisaca = o.get("kisaca")
    if not isinstance(kisaca, list) or not all(isinstance(m, dict) and _metin(m.get("baslik")) and _metin(m.get("metin")) for m in kisaca):
        return False
    return True


def veri_saati(iso) -> str | None:
    """İstanbul saatiyle SS:DD; boş ya da geçersiz tarihte None."""
    if not _metin(iso):
        return None
    try:
        return datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(TSI).strftime("%H:%M")
    except ValueError:
        return None


def _bolum(o: dict, bolum_id: str, tur: str):
    for b in o.get("bolumler") or []:
        if isinstance(b, dict) and b.get("id") == bolum_id:
            for k in b.get("bloklar") or []:
                if isinstance(k, dict) and k.get("tur") == tur:
                    return k
    return None


def _piyasali(metin: str) -> bool:
    """Piyasa (oran) ile ilgili madde: Skorjin görüşünde gösterilmez (oran/piyasa içeriği üyeye ayrılmıştır)."""
    return "piyasa" in (metin or "").casefold()


def _en_olasi_skorlar(o: dict) -> list[dict]:
    """Skorjin'in en olası skorları: [{"skor": "1-0", "yuzde": 19}], en çok 2, olasılık azalan. Yok ya da bozuksa boş liste (eski Skorjin yanıtı)."""
    ham = o.get("en_olasi_skorlar")
    if not isinstance(ham, list):
        return []
    gecerli = [x for x in ham if isinstance(x, dict) and _metin(x.get("skor")) and _sayi(x.get("olasilik"))]
    return [{"skor": x["skor"], "yuzde": round(x["olasilik"] * 100)} for x in gecerli[:2]]


def genel_okuma_modeli(x) -> dict | None:
    """Ekran modeli: {baslik, isaretler, dikkat, sonuc_dagilimi[{etiket,yuzde}], en_olasi_skorlar[{skor,yuzde}], sayilar, kisaca, veri_saati, dipnot}; yapı bozuksa ya da içerik boşsa None."""
    if not _yapi_gecerli(x):
        return None
    o = x["okuma"]
    etiketler = [e for e in o["havasi"] if e["id"] != "guc" and not _piyasali(e["metin"])]

    def guc_sirali(olumsuz: bool, en_az: int) -> list[str]:
        secilen = [e for e in etiketler if e["olumsuz"] == olumsuz and e["guc"] >= en_az]
        return [e["metin"] for e in sorted(secilen, key=lambda e: -e["guc"])[:ADET]]     # sort kararlı: eşitlikte sıra korunur

    sayilar = []
    sonuc_dagilimi = []
    guc = _bolum(o, "guc_dengesi", "uclu")
    if guc and isinstance(guc.get("uclu"), list) and len(guc["uclu"]) == 3 and isinstance(guc.get("takimlar"), list) and len(guc["takimlar"]) == 2:
        u, t = guc["uclu"], guc["takimlar"]
        sonuc_dagilimi = [{"etiket": t[0], "yuzde": u[0]}, {"etiket": "Beraberlik", "yuzde": u[1]}, {"etiket": t[1], "yuzde": u[2]}]
    akis = _bolum(o, "mac_akisi", "tablo")
    for satir_adi, etiket in SAYI_SATIRLARI:
        satir = next((r for r in (akis or {}).get("satirlar", []) if isinstance(r, dict) and (r.get("hucreler") or [None])[0] == satir_adi), None)
        if satir and len(satir["hucreler"]) > 1 and satir["hucreler"][1]:
            sayilar.append({"etiket": etiket, "deger": satir["hucreler"][1]})

    isaretler, dikkat = guc_sirali(False, 2), guc_sirali(True, 1)
    kisaca = [{"baslik": m["baslik"], "metin": m["metin"]} for m in o["kisaca"] if not _piyasali(m["baslik"]) and not _piyasali(m["metin"])]
    if not o.get("baslik") and not (isaretler or dikkat or sayilar or kisaca or sonuc_dagilimi):
        return None
    saat = veri_saati(x.get("data_as_of"))
    dipnot = "Skorjin'in veriye dayalı maç öncesi görüşü" + (f"; veriler {saat} itibarıyla" if saat else "") + ". Kesin sonuç değildir."
    return {"baslik": o.get("baslik"), "isaretler": isaretler, "dikkat": dikkat, "sonuc_dagilimi": sonuc_dagilimi, "en_olasi_skorlar": _en_olasi_skorlar(o), "sayilar": sayilar, "kisaca": kisaca, "veri_saati": saat, "dipnot": dipnot}

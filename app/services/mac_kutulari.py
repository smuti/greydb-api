"""Maç Odası kutuları (saf, testli): her kutu bir üretici fonksiyon; uç (`/api/maclar/{id}/oda`) hepsini tek listede döner.
Yeni kutu = buraya yeni bir üretici + uçta listeye ekleme; yeni uç AÇILMAZ. Veri yoksa üretici None döner ve kutu listeye girmez.

Kutu türleri:
  gorus: Skorjin görüşü: başlık cümlesi, sonuç dağılımı, en olası iki skor, dipnot (başka içerik yok; beklenen gol ve KG yüzdesi kendi kutularında)
  beklenen_gol: yalnızca beklenen gol sayısı
  kg:           Karşılıklı gol: beklenen KG % (Skorjin), her takımın bu sezon KG olan maç sayısı (x/y), evinde/deplasmanda
  takim_gol:    bir takımın kutusu (ev sahibi, deplasman): ligde ve evinde/deplasmanda gol atma/yeme sırası, maç başı ortalama ve toplam gol dağılımı
"""
import re
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from app.services.tracked_leagues_seed import SEED

# Kaynak (FotMob) lig adları İngilizce gelir ("Conference League"); Maç Odası Türkçe konuşur. Çeviri sitenin takip ettiği lig listesindeki
# ad kalıplarından (tracked_leagues_seed) yapılır; kalıbı olmayan ama adı İngilizce gelen ligler burada eklenir. Eşleşmeyen ad olduğu gibi kalır.
_LIG_ADI_KALIPLARI = [(re.compile(s["ad_kalibi"], re.I), s["ad"]) for s in SEED if s.get("ad_kalibi")] + [(re.compile(r"^premier league$", re.I), "Premier Lig")]


def lig_adi_tr(ad: str | None) -> str | None:
    """Maçın lig/turnuva adını Türkçeleştirir; boş ya da bilinmeyen ad değişmez (boş -> None)."""
    ad = (ad or "").strip()
    if not ad:
        return None
    return next((tr for kalip, tr in _LIG_ADI_KALIPLARI if kalip.search(ad)), ad)

ETIKETLER = ["0 gol", "1 gol", "2 gol", "3 gol", "3'ten fazla"]


TASINAN = ("Beklenen gol", "Karşılıklı gol", "Beklenen korner")      # görüşte değil, kendi kutularında gösterilen sayılar


def gorus_kutusu(okuma: dict | None) -> tuple[dict | None, dict]:
    """(görüş kutusu, kendi kutusuna taşınan sayılar {etiket: değer}). Okuma yoksa (None, {}).
    Görüş kutusu sadedir: başlık cümlesi, sonuç dağılımı, en olası iki skor ve dipnot. Öne çıkanlar, dikkat, kısaca ve diğer sayılar gösterilmez."""
    if not okuma:
        return None, {}
    tasinan = {s["etiket"]: s["deger"] for s in okuma.get("sayilar", []) if s.get("etiket") in TASINAN}
    if not (okuma.get("baslik") or okuma.get("sonuc_dagilimi") or okuma.get("en_olasi_skorlar")):
        return None, tasinan                                    # gösterilecek içerik yok: boş kart yerine hiç görüş (taşınan sayılar yine gol/korner/KG kutularına gider)
    kutu = {
        "tur": "gorus", "baslik": okuma.get("baslik"), "sonuc_dagilimi": okuma.get("sonuc_dagilimi", []),
        "en_olasi_skorlar": okuma.get("en_olasi_skorlar", []), "veri_saati": okuma.get("veri_saati"), "dipnot": okuma.get("dipnot", ""),
    }
    return kutu, tasinan


def _yarisma_sirasi(deger: float, tum: list[float], kucuk_iyi: bool) -> int:
    """Eşit değerler aynı sırayı alır (1, 1, 3, ...). kucuk_iyi=False: büyük değer 1."""
    daha_iyi = sum(1 for d in tum if (d < deger if kucuk_iyi else d > deger) and abs(d - deger) > 1e-9)
    return daha_iyi + 1


def _oran(sayi: float, mac: float) -> float:
    return sayi / mac if mac else 0.0


def _siralama(tablo: list[dict], takim: dict, alan: str, kucuk_iyi: bool, on_ek: str = "") -> dict | None:
    """Takımın ligdeki sırası: maç başı `alan` ortalamasına göre. on_ek: '' (tüm maçlar), 'ic_' ya da 'dis_'."""
    mac_alan = f"{on_ek}oynanan" if on_ek else "oynanan"
    deger_alan = f"{on_ek}{alan}"
    oynayan = [t for t in tablo if t.get(mac_alan, 0) > 0 and deger_alan in t]
    if takim.get(mac_alan, 0) <= 0 or deger_alan not in takim:
        return None
    oranlar = [_oran(t[deger_alan], t[mac_alan]) for t in oynayan]
    o = _oran(takim[deger_alan], takim[mac_alan])
    return {"sira": _yarisma_sirasi(o, oranlar, kucuk_iyi), "ort": round(o, 1), "toplam_takim": len(oynayan)}


def _virgul(n: float) -> str:
    return str(n).replace(".", ",")


def _sira_blogu(baslik: str, s: dict | None, ort_on_ek: str, saha_adi: str, aciklama: str, kapsam: str = "ligde") -> dict:
    """"Bu sezon ligde 9., evinde 7." cümlesi ve "Maç başı ortalama ... 1,6" satırı (sunucuda hazır)."""
    s = s or {}
    parcalar = [f"{kapsam} {s['sira']}."] if "sira" in s else []
    if s.get("saha"):
        parcalar.append(f"{saha_adi} {s['saha']['sira']}.")
    metin = "Bu sezon " + ", ".join(parcalar) if parcalar else ""
    return {"baslik": baslik, "metin": metin, "ort": f"{ort_on_ek} {_virgul(s['ort'])}" if "ort" in s else "", "aciklama": aciklama}


def _dagilim_satirlari(adetler: list[int], toplam: int) -> list[dict]:
    """0 / 1 / 2 / 3 / 3'ten fazla gol satırları: adet ve toplam maça göre yüzde (çubuk uzunluğu için hazır; istemci hesaplamaz)."""
    return [{"etiket": e, "adet": a, "yuzde": round(a / toplam * 100) if toplam else 0} for e, a in zip(ETIKETLER, adetler)]


def _dagilim(t: dict, on_ek: str) -> list[dict]:
    """Toplam gol dağılımı: 0, 1, 2, 3, 3'ten fazla gol olan maç sayıları. on_ek: '' (tüm maçlar), 'ic_' ya da 'dis_'."""
    mac = t.get(f"{on_ek}oynanan", 0)
    u05, u15, u25, u35 = (t[f"{on_ek}ust{c}"] for c in ("05", "15", "25", "35"))
    adetler = [mac - u05, u05 - u15, u15 - u25, u25 - u35, u35]
    return _dagilim_satirlari(adetler, mac)


# etiket: sekmedeki kısa yazı; okunus: ekran okuyucunun okuyacağı tam ad
_KAPSAMLAR = [("tum", "", "Tüm", "Tümü", "Bu sezon toplam {n} maçta"), ("ic", "ic_", "Ev", "Evinde", "Bu sezon evinde toplam {n} maçta"), ("dis", "dis_", "Dep", "Deplasmanda", "Bu sezon deplasmanda toplam {n} maçta")]


def _dagilim_kapsamlari(t: dict) -> list[dict]:
    """Tümü / Evinde / Deplasmanda: tıklanınca değişen dağılımlar (hazır başlıklarla). Maçı olmayan ya da verisi eksik kapsam listede olmaz."""
    sonuc = []
    for kod, on, etiket, okunus, baslik in _KAPSAMLAR:
        n = t.get(f"{on}oynanan", 0)
        if n <= 0 or any(f"{on}ust{c}" not in t for c in ("05", "15", "25", "35")):
            continue
        sonuc.append({"kapsam": kod, "etiket": etiket, "okunus": okunus, "baslik": baslik.format(n=n), "mac": n, "dagilim": _dagilim(t, on)})
    return sonuc


def _kapsam_dagilimlari(t: dict, sayilar: dict | None) -> list[dict]:
    """Tüm/Ev/Dep kapsamlı dağılım listesi, hazır sayılardan (`gol_dagilimi.atilan|yenilen`: {tum, ic, dis} -> 5 adet)."""
    if not sayilar:
        return []
    sonuc = []
    for kod, on, etiket, okunus, baslik in _KAPSAMLAR:
        n = t.get(f"{on}oynanan", 0)
        adetler = sayilar.get(kod)
        if n <= 0 or not adetler or len(adetler) != 5:
            continue
        sonuc.append({"kapsam": kod, "etiket": etiket, "okunus": okunus, "baslik": baslik.format(n=n), "mac": n,
                      "dagilim": _dagilim_satirlari(adetler, n)})
    return sonuc


def _dagilim_tablolari(t: dict) -> list[dict]:
    """Takım kutusundaki üç dağılım tablosu: attığı gol, yediği gol (lig tablosunda `gol_dagilimi` varsa) ve takımın maçlarındaki toplam gol (iki takımın golleri toplamı; başlıkta takım adı, ek yok)."""
    gd = t.get("gol_dagilimi") or {}
    tablolar = [("atilan", "Attığı gol", _kapsam_dagilimlari(t, gd.get("atilan"))), ("yenilen", "Yediği gol", _kapsam_dagilimlari(t, gd.get("yenilen"))),
                ("toplam", f"{t['takim']} maçlarında toplam gol", _dagilim_kapsamlari(t))]
    return [{"tur": tur, "baslik": baslik, "kapsamlar": k} for tur, baslik, k in tablolar if k]


def _takim_kutusu(tablo: list[dict], takim: dict, ev_mi: bool, lig_ad: str | None, turnuva: bool = False) -> dict:
    ic_dis = "ic_" if ev_mi else "dis_"
    saha_adi = "evinde" if ev_mi else "deplasmanda"
    kapsam = "turnuvada" if turnuva else "ligde"          # kupa ve Avrupa turnuvalarında "ligde" yanıltıcı olur

    def alan(alan_adi: str, kucuk_iyi: bool):
        genel = _siralama(tablo, takim, alan_adi, kucuk_iyi) or {}
        saha = _siralama(tablo, takim, alan_adi, kucuk_iyi, ic_dis)
        return {**genel, "saha": {"sira": saha["sira"]} if saha else None}

    g = _dagilim(takim, "")
    return {
        "tur": "takim_gol", "id": takim["takim_id"], "ad": takim["takim"], "mac": takim["oynanan"], "lig_ad": lig_ad,
        "gol_atma": _sira_blogu("Gol atmada", alan("atilan", False), "Maç başı ortalama gol", saha_adi, f"1. sıra {kapsam} en çok gol atan takımdır.", kapsam),
        "gol_yeme": _sira_blogu("Gol yemede", alan("yenilen", True), "Maç başı ortalama yenen gol", saha_adi, f"1. sıra {kapsam} en az gol yiyen takımdır.", kapsam),
        "dagilim_baslik": f"Bu sezon toplam {takim['oynanan']} maçta",
        "dagilim": g,
        "dagilimlar": _dagilim_kapsamlari(takim),
        "dagilim_tablolari": _dagilim_tablolari(takim),
    }


def gol_kutulari(tablo: list[dict], ev_id: int, dep_id: int, beklenen: str | None, lig_ad: str | None, turnuva: bool = False) -> list[dict]:
    """Ayrı kutular: [Beklenen gol (sayı yoksa atlanır), ev sahibi takım kutusu, deplasman takım kutusu].
    Takımlardan biri tabloda yoksa, hiç maç oynamadıysa ya da tabloda `ust05` yoksa (eski sunucu) boş liste."""
    if not tablo:
        return []
    by: dict[Any, dict] = {t["takim_id"]: t for t in tablo}
    ev, dep = by.get(ev_id), by.get(dep_id)
    if not ev or not dep or ev.get("oynanan", 0) <= 0 or dep.get("oynanan", 0) <= 0 or "ust05" not in ev or "ust05" not in dep:
        return []
    kutular = [{"tur": "beklenen_gol", "baslik": "Beklenen gol", "beklenen": beklenen, "lig_ad": lig_ad}] if beklenen else []
    return [*kutular, _takim_kutusu(tablo, ev, True, lig_ad, turnuva), _takim_kutusu(tablo, dep, False, lig_ad, turnuva)]


def _kg_blogu(baslik: str, adet: int, mac: int) -> dict:
    return {"baslik": baslik, "adet": adet, "mac": mac, "metin": f"{adet}/{mac}", "yuzde": round(adet / mac * 100) if mac else 0}


# Modelin beklenen KG yüzdesi güvenilir değil: geri test (2025-08..2026-12) 2. Bundesliga (FotMob 146) KG log-loss sabit orana göre +0,017 ± 0,006 (kötü); Serie B (86) fark yok.
# Takımların gerçek x/y sayıları veri olduğu için kutuda kalır, yalnızca model yüzdesi gizlenir.
KG_MODEL_GIZLI_LIGLER = frozenset({146})


def kg_beklenen(lig_id: int | None, beklenen: str | None) -> str | None:
    return None if lig_id in KG_MODEL_GIZLI_LIGLER else beklenen


def kg_kutusu(tablo: list[dict], ev_id: int, dep_id: int, beklenen: str | None, lig_ad: str | None) -> dict | None:
    """Karşılıklı gol kutusu: beklenen KG yüzdesi (Skorjin) ve her takımın bu sezon KG olan maç sayısı (x/y), ev sahibi evinde, deplasman deplasmanda.
    Takım tabloda yoksa, hiç maç oynamadıysa ya da tabloda `kg_var` yoksa None."""
    by: dict[Any, dict] = {t["takim_id"]: t for t in tablo}
    ev, dep = by.get(ev_id), by.get(dep_id)
    if not ev or not dep or ev.get("oynanan", 0) <= 0 or dep.get("oynanan", 0) <= 0 or "kg_var" not in ev or "kg_var" not in dep:
        return None

    def takim(t: dict, ev_mi: bool) -> dict:
        on = "ic_" if ev_mi else "dis_"
        saha_mac = t.get(f"{on}oynanan", 0)
        return {
            "id": t["takim_id"], "ad": t["takim"], "sezon": _kg_blogu("Bu sezon KG var", t["kg_var"], t["oynanan"]),
            "saha": _kg_blogu("Evinde" if ev_mi else "Deplasmanda", t.get(f"{on}kg_var", 0), saha_mac) if saha_mac > 0 else None,
        }

    return {"tur": "kg", "baslik": "Karşılıklı gol", "beklenen": beklenen, "lig_ad": lig_ad, "takimlar": [takim(ev, True), takim(dep, False)]}


def mac_basligi(puan_durumu: list[dict], ev_id: int, dep_id: int) -> dict | None:
    """Maç başlığındaki takım altı satırı: ligdeki sıra ve puan ("3. sıra · 24 puan"). Takım puan durumunda yoksa ya da `sira` yoksa None."""
    by = {t.get("takim_id"): t for t in puan_durumu or []}

    def satir(kimlik: int) -> dict | None:
        t = by.get(kimlik)
        if not t or t.get("sira") is None or t.get("puan") is None:
            return None
        sira_metin, puan_metin = f"{t['sira']}. sıra", f"{t['puan']} puan"       # iki ayrı rozet için ayrı ayrı hazır
        return {"id": kimlik, "sira": t["sira"], "puan": t["puan"], "metin": f"{sira_metin} · {puan_metin}", "sira_metin": sira_metin, "puan_metin": puan_metin}

    ev, dep = satir(ev_id), satir(dep_id)
    return {"ev": ev, "dep": dep} if ev and dep else None


def analiz_listesi(gol_kutulari_listesi: list[dict], form_kutulari_listesi: list[dict], korner_kutulari_listesi: list[dict] | None = None) -> list[dict]:
    """Maç Odası'ndaki analizler (form, gol, korner sırasıyla); her biri sekme çubuğunda bir sekmedir (`kisa`: sekmedeki kısa ad) ve kendi kutularını taşır.
    Hiçbirinin verisi yoksa liste boştur. Form verisi yoksa `durum: "yakinda"`; gol ve korner verisi hiç gelmeyecek ligde (lig tablosu ya da korner istatistiği yok) sekmesi hiç çıkmaz."""
    korner = korner_kutulari_listesi or []
    if not gol_kutulari_listesi and not form_kutulari_listesi and not korner:
        return []
    analizler = [{"anahtar": "form", "baslik": "Form analizi", "kisa": "Form", "durum": "hazir" if form_kutulari_listesi else "yakinda", "kutular": form_kutulari_listesi}]
    if gol_kutulari_listesi:
        analizler.append({"anahtar": "gol", "baslik": "Gol analizi", "kisa": "Gol", "durum": "hazir", "kutular": gol_kutulari_listesi})
    analizler.append({"anahtar": "korner", "baslik": "Korner analizi", "kisa": "Korner", "durum": "hazir" if korner else "yakinda", "kutular": korner})
    return analizler


# ---- Form analizi ----
_PUAN = {"G": 3, "B": 1, "M": 0}
_SAHA_AD = {"H": "ev", "A": "dep"}
_BANT = {
    "belirgin_iyilesme": ("Belirgin iyileşme", "▲▲", "iyi"), "iyilesme": ("İyileşme", "▲", "iyi"), "degismedi": ("Değişmedi", "＝", "notr"),
    "kotulesme": ("Kötüleşme", "▼", "kotu"), "belirgin_kotulesme": ("Belirgin kötüleşme", "▼▼", "kotu"),
}


def _sayi1(x: float) -> str:
    return f"{x:.1f}".replace(".", ",")


def _sayi2(x: float) -> str:
    return f"{x:.2f}".replace(".", ",")


def _sonuc(gf: int, ga: int) -> str:
    return "G" if gf > ga else "B" if gf == ga else "M"


_AYLAR = ["Oca", "Şub", "Mar", "Nis", "May", "Haz", "Tem", "Ağu", "Eyl", "Eki", "Kas", "Ara"]


def _tarih_metni(deger) -> str | None:
    """Maç günü kısa Türkçe metin ("1 Ara"), İstanbul saatine göre (veritabanı saati UTC). Yoksa ya da çözülemezse None."""
    if not deger:
        return None
    try:
        s = str(deger).strip().replace("T", " ").replace("Z", "")
        d = datetime.fromisoformat(s if " " in s else s + " 12:00:00")           # yalnız gün verildiyse öğlen: saat dilimi kaymaz
        d = d.replace(tzinfo=timezone.utc).astimezone(ZoneInfo("Europe/Istanbul"))
    except ValueError:
        return None
    return f"{d.day} {_AYLAR[d.month - 1]}"


def _mac_satiri(sonuc: str, taraf: str, ev: dict, dep: dict, tarih=None) -> dict:
    """Bir form maçı ev-deplasman sırasıyla: iki takım (kimlik, ad, gol), takımın hangi tarafta oynadığı (`taraf`), sonucu (G/B/M) ve maç günü (`tarih`: "1 Ara")."""
    return {"sonuc": sonuc, "taraf": taraf, "ev": ev, "dep": dep, "tarih": _tarih_metni(tarih)}


def _kapsam_sozlugu(kod: str, etiket: str, okunus: str, baslik: str, maclar: list[dict]) -> dict | None:
    if not maclar:
        return None
    sonuclar = [m["sonuc"] for m in maclar]
    ort = sum(_PUAN[r] for r in sonuclar) / len(sonuclar)
    g, b, m = (sonuclar.count(x) for x in "GBM")
    return {
        "kapsam": kod, "etiket": etiket, "okunus": okunus, "baslik": baslik.format(n=len(maclar)), "maclar": maclar,
        "ortalama_puan": _sayi1(ort), "puan_metin": f"Maç başı ortalama puan {_sayi1(ort)}", "ozet": f"{g} G · {b} B · {m} M",
        # istemci üç kutucuk çizer (3 G · 1 B · 1 M); 0 olanlar da gelir
        "sonuclar": [{"sonuc": "G", "ad": "galibiyet", "adet": g}, {"sonuc": "B", "ad": "beraberlik", "adet": b}, {"sonuc": "M", "ad": "mağlubiyet", "adet": m}],
    }


_KAPSAM_TANIMI = {
    "tum": ("Tüm", "Tümü", "Son {n} maç"), "ic": ("Ev", "Evinde", "Son {n} evinde maç"), "dis": ("Dep", "Deplasmanda", "Son {n} deplasman maçı"),
}
# Maçın lig ya da turnuva adı bilindiğinde başlıklar adı taşır ("Son 5 Süper Lig maçı"): form o yarışmanın maçlarıdır.
_KAPSAM_TANIMI_LIGLI = {"tum": "Son {{n}} {lig} maçı", "ic": "Son {{n}} {lig} ev maçı", "dis": "Son {{n}} {lig} deplasman maçı"}


def _kapsam_ver(kod: str, lig_ad: str | None) -> tuple[str, str, str]:
    etiket, okunus, baslik = _KAPSAM_TANIMI[kod]
    return etiket, okunus, _KAPSAM_TANIMI_LIGLI[kod].format(lig=lig_ad) if lig_ad else baslik


def _db_kapsamlari(satirlar: list[dict], takim_id: int, lig_ad: str | None = None) -> list[dict]:
    """Veritabanı satırlarından (EN YENİDEN eskiye, bitmiş maçlar) Tüm / Ev / Dep kapsamları: her biri son 5 maç, en yeni üstte."""
    maclar = []
    for r in satirlar:
        if r.get("ev_gol") is None or r.get("dep_gol") is None:
            continue
        ev_mi = r["ev_id"] == takim_id
        if not ev_mi and r["dep_id"] != takim_id:
            continue
        gf, ga = (r["ev_gol"], r["dep_gol"]) if ev_mi else (r["dep_gol"], r["ev_gol"])
        maclar.append(_mac_satiri(_sonuc(gf, ga), "ev" if ev_mi else "dep",
                                  {"id": r["ev_id"], "ad": r["ev_ad"], "gol": r["ev_gol"]}, {"id": r["dep_id"], "ad": r["dep_ad"], "gol": r["dep_gol"]}, r.get("tarih")))
    secimler = {"tum": maclar[:5], "ic": [m for m in maclar if m["taraf"] == "ev"][:5], "dis": [m for m in maclar if m["taraf"] == "dep"][:5]}
    return [k for k in (_kapsam_sozlugu(kod, *_kapsam_ver(kod, lig_ad), secimler[kod]) for kod in ("tum", "ic", "dis")) if k]


def _skorjin_kapsami(kod: str, ad: str, t: dict, lig_ad: str | None = None) -> dict | None:
    """Skorjin form şeridi satırından (kimliksiz yedek): maçlar ev-deplasman sırasıyla; rakip yalnız adıyla."""
    sonuclar, maclar = t.get("results") or [], t.get("matches") or []
    if not sonuclar or len(sonuclar) != len(maclar):
        return None
    satirlar = []
    for r, x in zip(reversed(sonuclar), reversed(maclar)):                # Skorjin eskiden yeniye verir; en yeni üstte olsun
        try:
            gf, ga = (int(v) for v in str(x.get("score")).split("-"))
        except (TypeError, ValueError):
            return None
        ev_mi = x.get("venue") != "A"
        takim, rakip = {"id": None, "ad": ad, "gol": gf}, {"id": None, "ad": x.get("opponent") or "", "gol": ga}
        satirlar.append(_mac_satiri(r, "ev" if ev_mi else "dep", *((takim, rakip) if ev_mi else ({**rakip, "gol": ga}, {**takim, "gol": gf})), tarih=x.get("date")))
    return _kapsam_sozlugu(kod, *_kapsam_ver(kod, lig_ad), satirlar)


def _form_takim(ad: str, kimlik: int, bloklar: dict, ev_mi: bool, satirlar: list[dict] | None = None, lig_ad: str | None = None) -> dict | None:
    kapsamlar = _db_kapsamlari(satirlar, kimlik, lig_ad) if satirlar else []
    if not kapsamlar:                                                      # veritabanı satırı yok: Skorjin yedeği (Tüm + takımın kendi sahası)
        sirket = [t for t in (bloklar.get("form_strip") or {}).get("teams", []) if t.get("name") == ad]
        tum = next((t for t in sirket if t.get("venue") == "all"), None)
        saha = next((t for t in sirket if t.get("venue") == ("home" if ev_mi else "away")), None)
        kapsamlar = [k for k in (_skorjin_kapsami("tum", ad, tum, lig_ad) if tum else None, _skorjin_kapsami("ic" if ev_mi else "dis", ad, saha, lig_ad) if saha else None) if k]
    if not kapsamlar:
        return None

    # Sezon maç başı puan: genel ve takımın kendi sahası, iki kutucuk (lig ortalaması şimdilik yok).
    olcek = bloklar.get("scale") or {}
    genel = saha_satiri = None
    for sec in olcek.get("sections", []):
        for r in sec.get("rows", []):
            if r.get("name") == ad:
                if sec.get("scope") == "all":
                    genel = r
                elif sec.get("scope") == "venue":
                    saha_satiri = r
    satirlar = []
    if genel:
        satirlar.append({"etiket": "Sezon", "deger": _sayi2(genel["value"]), "alt": "maç başı puan"})
    if saha_satiri:
        satirlar.append({"etiket": "Evinde" if ev_mi else "Deplasmanda", "deger": _sayi2(saha_satiri["value"]), "alt": f"maç başı puan · {saha_satiri['played']} maç"})
    sezon = {"satirlar": satirlar} if satirlar else None

    gidisat = None
    tr = bloklar.get("trend") or {}
    satir = next((r for r in tr.get("rows", []) if r.get("name") == ad and r.get("band") in _BANT), None)
    if satir:
        etiket, ok, ton = _BANT[satir["band"]]
        w = tr.get("window", 5)
        degisim = satir.get("change_pct")
        gidisat = {
            "baslik": "Gidişat", "etiket": etiket, "ok": ok, "ton": ton,
            "metin": f"Son {w} maçta maç başı {_sayi1(satir['recent'])} puan, önceki {w} maçta {_sayi1(satir['previous'])}",
            "degisim": f"%{round(abs(degisim))}" if isinstance(degisim, (int, float)) else None,
        }
    return {"tur": "takim_form", "id": kimlik, "ad": ad, "maclar": {"baslik": "Son maçlar", "kapsamlar": kapsamlar}, "sezon": sezon, "gidisat": gidisat}


def form_kutulari(bloklar: dict, ev_id: int, dep_id: int, son_maclar: dict | None = None, adlar: list[str] | None = None, lig_ad: str | None = None) -> list[dict]:
    """Form analizi kutuları: ev sahibi ve deplasman için birer `takim_form` kutusu: son maçlar (Tüm / Ev / Dep, ev-deplasman sıralı iki takım kimlikli satır),
    aldığı ortalama puan (G=3, B=1), sezon maç başı puan ve gidişat (Skorjin blokları). `son_maclar`: {takım kimliği: veritabanı satırları, en yeniden eskiye}; yoksa ya da boşsa
    Skorjin form şeridine düşülür. Takım adları Skorjin şeridindeki ilk iki takımdır (ev sahibi önce); şerit yoksa `adlar` verilir."""
    takimlar = []
    for t in (bloklar.get("form_strip") or {}).get("teams", []):
        if t.get("name") and t["name"] not in takimlar:
            takimlar.append(t["name"])
    takimlar = takimlar if len(takimlar) >= 2 else list(adlar or [])
    if len(takimlar) < 2:
        return []
    son_maclar = son_maclar or {}
    kutular = [_form_takim(takimlar[0], ev_id, bloklar, True, son_maclar.get(ev_id), lig_ad), _form_takim(takimlar[1], dep_id, bloklar, False, son_maclar.get(dep_id), lig_ad)]
    return [k for k in kutular if k]


# ---- Korner analizi ----
KORNER_ASGARI_MAC = 3                                                   # bir takımın korner verili en az bu kadar maçı olmalı
KORNER_TAKIM_ETIKETLERI = ["3 ve altı", "4-5", "6-7", "8-9", "10 ve üstü"]
KORNER_TOPLAM_ETIKETLERI = ["7 ve altı", "8-9", "10-11", "12-13", "14 ve üstü"]


def _korner_ort(t: dict, kapsam: str, alan: str) -> float | None:
    o = (t.get("korner_ozet") or {}).get(kapsam) or {}
    return o[alan] / o["mac"] if o.get("mac") else None


def _korner_siralama(tablo: list[dict], takim: dict, kapsam: str, alan: str, kucuk_iyi: bool) -> dict | None:
    """Takımın ligdeki korner sırası (maç başı ortalamaya göre; eşitlikte aynı sıra). kapsam: tum | ic | dis."""
    o = _korner_ort(takim, kapsam, alan)
    if o is None:
        return None
    hepsi = [x for x in (_korner_ort(t, kapsam, alan) for t in tablo) if x is not None]
    return {"sira": _yarisma_sirasi(o, hepsi, kucuk_iyi), "ort": round(o, 1)}


def _korner_dagilim_kapsamlari(t: dict, tur: str, etiketler: list[str]) -> list[dict]:
    sonuc = []
    for kod, _on, etiket, okunus, baslik in _KAPSAMLAR:
        n = ((t.get("korner_ozet") or {}).get(kod) or {}).get("mac", 0)
        adetler = (((t.get("korner_dagilimi") or {}).get(tur)) or {}).get(kod)
        if n <= 0 or not adetler or len(adetler) != 5:
            continue
        sonuc.append({"kapsam": kod, "etiket": etiket, "okunus": okunus, "baslik": baslik.format(n=n), "mac": n,
                      "dagilim": [{"etiket": e, "adet": a, "yuzde": round(a / n * 100)} for e, a in zip(etiketler, adetler)]})
    return sonuc


def _takim_korner_kutusu(tablo: list[dict], t: dict, ev_mi: bool, lig_ad: str | None, turnuva: bool) -> dict:
    kapsam = "turnuvada" if turnuva else "ligde"
    saha, saha_adi = ("ic", "evinde") if ev_mi else ("dis", "deplasmanda")

    def blok(baslik, alan, kucuk_iyi, ort_on_ek, aciklama):
        genel, ozel = _korner_siralama(tablo, t, "tum", alan, kucuk_iyi) or {}, _korner_siralama(tablo, t, saha, alan, kucuk_iyi)
        return _sira_blogu(baslik, {**genel, "saha": {"sira": ozel["sira"]} if ozel else None}, ort_on_ek, saha_adi, aciklama, kapsam)

    return {
        "tur": "takim_korner", "id": t["takim_id"], "ad": t["takim"], "mac": t["korner_ozet"]["tum"]["mac"], "lig_ad": lig_ad,
        "atma": blok("Korner almada", "alinan", False, "Maç başı ortalama korner", f"1. sıra {kapsam} en çok korner alan takımdır."),
        "yeme": blok("Korner vermede", "verilen", True, "Maç başı verilen korner", f"1. sıra {kapsam} en az korner veren takımdır."),
        "dagilim_tablolari": [x for x in (
            {"tur": "alinan", "baslik": "Aldığı korner", "kapsamlar": _korner_dagilim_kapsamlari(t, "alinan", KORNER_TAKIM_ETIKETLERI)},
            {"tur": "verilen", "baslik": "Verdiği korner", "kapsamlar": _korner_dagilim_kapsamlari(t, "verilen", KORNER_TAKIM_ETIKETLERI)},
            {"tur": "toplam", "baslik": f"{t['takim']} maçlarında toplam korner", "kapsamlar": _korner_dagilim_kapsamlari(t, "toplam", KORNER_TOPLAM_ETIKETLERI)},
        ) if x["kapsamlar"]],
    }


def _korner_ust_kutusu(ev: dict, dep: dict, lig_ad: str | None) -> dict | None:
    def takim(t: dict, ev_mi: bool) -> dict | None:
        k = (t.get("korner_ust95_kapsam") or {})
        tum, saha = k.get("tum"), k.get("ic" if ev_mi else "dis")
        if not tum or not tum.get("mac"):
            return None
        satir = lambda baslik, x: _kg_blogu(baslik, x["ust"], x["mac"])
        return {"id": t["takim_id"], "ad": t["takim"], "sezon": satir("Bu sezon 9,5 üst", tum), "saha": satir("Evinde" if ev_mi else "Deplasmanda", saha) if saha and saha.get("mac") else None}

    e, d = takim(ev, True), takim(dep, False)
    return {"tur": "korner_ust", "baslik": "9,5 üst korner", "beklenen": None, "lig_ad": lig_ad, "takimlar": [e, d]} if e and d else None


def korner_kutulari(tablo: list[dict], ev_id: int, dep_id: int, beklenen: str | None, lig_ad: str | None, turnuva: bool = False) -> list[dict]:
    """Korner analizi kutuları (gol analizinin korner karşılığı): beklenen korner (Skorjin; yoksa atlanır), her takım için kutu (ligdeki korner alma/verme sırası,
    maç başı ortalama, aldığı/verdiği/toplam korner dağılımı Tüm/Ev/Dep) ve 9,5 üst kutusu (x/y). Takımlardan birinin korner verili en az 3 maçı yoksa boş liste."""
    by = {t["takim_id"]: t for t in tablo}
    ev, dep = by.get(ev_id), by.get(dep_id)
    if not ev or not dep:
        return []
    for t in (ev, dep):
        if ((t.get("korner_ozet") or {}).get("tum") or {}).get("mac", 0) < KORNER_ASGARI_MAC:
            return []
    kutular = [{"tur": "beklenen_korner", "baslik": "Beklenen korner", "beklenen": beklenen, "lig_ad": lig_ad}] if beklenen else []
    kutular += [_takim_korner_kutusu(tablo, ev, True, lig_ad, turnuva), _takim_korner_kutusu(tablo, dep, False, lig_ad, turnuva)]
    ust = _korner_ust_kutusu(ev, dep, lig_ad)
    return kutular + ([ust] if ust else [])


BASLAMIS_UYARISI = "Maç başladı. Görüş ve analizler maç öncesi okumadır."


def baslamis_uyarisi(kickoff: str | None, simdi) -> str | None:
    """Maç başlamışsa (kickoff geçmişse) ekranda gösterilecek etiket; yoksa ya da kickoff bilinmiyorsa None. Önbellekli yanıta istek anında eklenir."""
    from datetime import datetime, timezone
    try:
        k = datetime.fromisoformat(str(kickoff).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    k = k if k.tzinfo else k.replace(tzinfo=timezone.utc)
    return BASLAMIS_UYARISI if simdi >= k else None

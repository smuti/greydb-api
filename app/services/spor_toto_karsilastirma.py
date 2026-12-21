"""Spor Toto maç karşılaştırması: bir maçın 10 boyutlu kart listesi (saf hesap, veritabanı yok).

Girdi: Skorjin hafta paketindeki maç (`dayanaklar`, `adimlar`, `model`) ve veritabanından toplanan satırlar (form, saha, aralarındaki maçlar, puan tablosu, hakem).
Çıktı: her boyut için iki takım yan yana ("ev" / "dep"), kimin önde olduğu ve ayrıntılar; özet sayıları; model olasılıklarının yüzdesi.

Kurallar:
- Piyasa/iddaa, oranlar, "kupon dolduranların seçimi" ve oynanma yüzdesi hiçbir kartta yer almaz.
- Veri yoksa uydurma yok: kart "bilgi yok" olur.
- Kimin önde olduğu yalnız bilgi içindir (olasılığı belirleyen etken olarak sunulmaz): aralarındaki maçlar, hakem ve derbi geçmişi tahmini iyileştirmedi.
- Form ve saha satırları takımın KENDİ ligindeki maçlarıdır (paketteki form dizileriyle 30'da 30 uyuşur); tüm kupalarla karıştırınca uyuşmaz.
"""
import re
from collections import defaultdict
from typing import Any, Dict, List, Optional, Sequence, Tuple

BASLIKLAR = (
    ("heart-pulse", "Sakatlık, ceza, kadro"),
    ("trending-up", "Son maçlardaki form"),
    ("swords", "Aralarındaki maçlar"),
    ("house", "İç saha / dış saha"),
    ("trophy", "Puan durumu ve maçın önemi"),
    ("goal", "Gol, şut, xG, topla oynama"),
    ("timer", "Fikstür yoğunluğu ve yorgunluk"),
    ("route", "Taktik ve oyun stili"),
    ("flame", "Teknik direktör ve takımın havası"),
    ("flag", "Hakem"),
)
FARK_ESIGI = 3                                       # form/saha puan farkı (3G=9, B=1, M=0) bu kadar ya da fazlaysa bir taraf önde sayılır
BILGI_YOK = "Bu maç için bilgi yok."


# ---------------------------------------------------------------- küçük yardımcılar
def _kart(onde: str, ek: str, dk: str, ev: List[str], dep: List[str], ozet: Optional[str] = None) -> Dict[str, Any]:
    return {"onde": onde, "ek": ek, "dk": dk, "ev": ev, "dep": dep, "ozet": ozet}


def _bilgi_yok() -> Dict[str, Any]:
    return _kart("yok", "—", "—", [BILGI_YOK], [BILGI_YOK])


def _dayanak(mac: Dict[str, Any], dayanak_id: str) -> Optional[Dict[str, Any]]:
    return next((x for x in mac.get("dayanaklar") or [] if x.get("id") == dayanak_id), None)


def _adim(mac: Dict[str, Any], tur: str) -> Optional[Dict[str, Any]]:
    return next((a for a in mac.get("adimlar") or [] if a.get("tur") == tur), None)


def _say(sonuclar: Sequence[str]) -> Dict[str, int]:
    return {x: list(sonuclar).count(x) for x in "GBM"}


def _puan(s: Dict[str, int]) -> int:
    return 3 * s["G"] + s["B"]


def _fark_onde(se: Dict[str, int], sd: Dict[str, int]) -> str:
    fark = _puan(se) - _puan(sd)
    return "ev" if fark >= FARK_ESIGI else "dep" if fark <= -FARK_ESIGI else "denk"


def _gbm(s: Dict[str, int]) -> str:
    return f"{s['G']} G · {s['B']} B · {s['M']} M"


def _ilk_not(d: Dict[str, Any]) -> str:
    return (d.get("notlar") or [d["ozet"]])[0]


def konum(sira: int, n: int) -> str:
    """Tablodaki sıranın dilsel karşılığı (liglere özel eşik tablosu gerekirse burada genişler)."""
    if sira <= 3:
        return "Şampiyonluk potasında"
    if sira <= 6:
        return "Avrupa potasında"
    if sira >= n - 2:
        return "Küme düşme hattında"
    if sira >= n - 4:
        return "Kümeye yakın"
    return "Orta sırada"


# ---------------------------------------------------------------- veritabanı satırlarından türeyenler
def mac_satiri(satir: Tuple[Any, int, int, int, int], takim: int, adlar: Dict[int, Tuple[str, Optional[int]]]) -> Dict[str, Any]:
    """(tarih, ev takım id, deplasman takım id, ev golü, deplasman golü) -> takımın gözünden maç satırı. adlar: takım id -> (ad, FotMob kimliği)."""
    tarih, h, a, gh, ga = satir
    ev = h == takim
    ben, onlar = (gh, ga) if ev else (ga, gh)
    rakip = a if ev else h
    ad, fid = adlar.get(rakip, ("?", None))
    return {"t": tarih.strftime("%d.%m"), "y": tarih.strftime("%Y"), "yer": "E" if ev else "D", "rk": ad, "rkId": fid, "sk": f"{ben}-{onlar}",
            "s": "G" if ben > onlar else "B" if ben == onlar else "M"}


def puan_tablosu(satirlar: Sequence[Tuple[int, int, int, int]]) -> Dict[int, Dict[str, Dict[str, int]]]:
    """(ev id, dep id, ev golü, dep golü) satırlarından her takımın genel, evinde ve deplasmandaki satırı (O G B M A Y Av P) ve üç ayrı sıralama.
    Sıralama: puan, averaj, atılan gol."""
    t: Dict[int, Dict[str, Dict[str, int]]] = defaultdict(lambda: {k: {"O": 0, "G": 0, "B": 0, "M": 0, "A": 0, "Y": 0} for k in ("genel", "ic", "dis")})
    for h, a, hs, as_ in satirlar:
        for takim, ben, onlar, yer in ((h, hs, as_, "ic"), (a, as_, hs, "dis")):
            for anahtar in ("genel", yer):
                r = t[takim][anahtar]
                r["O"] += 1
                r["A"] += ben
                r["Y"] += onlar
                r["G" if ben > onlar else "B" if ben == onlar else "M"] += 1
    for takim in t:
        for r in t[takim].values():
            r["Av"] = r["A"] - r["Y"]
            r["P"] = 3 * r["G"] + r["B"]
    for anahtar in ("genel", "ic", "dis"):
        for sira, takim in enumerate(sorted(t, key=lambda x: (-t[x][anahtar]["P"], -t[x][anahtar]["Av"], -t[x][anahtar]["A"])), start=1):
            t[takim][anahtar]["sira"] = sira
    return {k: v for k, v in t.items()}


# ---------------------------------------------------------------- boyut kartları
def _sakatlik(mac: Dict[str, Any]) -> Dict[str, Any]:
    d = _dayanak(mac, "kilit_eksik")
    if not d:
        return _bilgi_yok()
    ev, dep = mac["ev"], mac["dep"]
    satirlar: Dict[str, List[str]] = {ev: [], dep: []}
    for n in d.get("notlar") or []:
        for takim in (ev, dep):
            if n.startswith(takim + ":"):
                satirlar[takim].append(n[len(takim) + 1:].strip())
    sayi = {t: sum(1 for n in satirlar[t] if "(sakat)" in n or "(cezalı)" in n) for t in satirlar}
    onde = "denk" if sayi[ev] == sayi[dep] else ("dep" if sayi[ev] > sayi[dep] else "ev")
    etiket = lambda t: f"{sayi[t]} kilit eksik" if sayi[t] else "Kilit eksik yok"
    return _kart(onde, etiket(ev), etiket(dep), satirlar[ev] or ["Bildirilen kilit eksik yok."], satirlar[dep] or ["Bildirilen kilit eksik yok."])


def _mac_karti(ev_satirlari, dep_satirlari, ayrinti_ev, ayrinti_dep) -> Dict[str, Any]:
    if not ev_satirlari and not dep_satirlari:
        return _bilgi_yok()

    def ozet(L):
        s = _say([x["s"] for x in L])
        return s, sum(int(x["sk"].split("-")[0]) for x in L), sum(int(x["sk"].split("-")[1]) for x in L)

    se, ge, ye = ozet(ev_satirlari)
    sd, gd, yd = ozet(dep_satirlari)
    k = _kart(_fark_onde(se, sd), _gbm(se), _gbm(sd), [ayrinti_ev(len(ev_satirlari), ge, ye)], [ayrinti_dep(len(dep_satirlari), gd, yd)])
    k["mac"] = {"ev": ev_satirlari, "dep": dep_satirlari}
    return k


def _karsilasmalar(h2h: List[Dict[str, Any]]) -> Dict[str, Any]:
    if not h2h:
        return _kart("yok", "—", "—", ["Kayıtlı karşılaşma yok."], ["Kayıtlı karşılaşma yok."])
    we = sum(1 for x in h2h if x["evIcin"] == "G")
    wd = sum(1 for x in h2h if x["evIcin"] == "M")
    b = sum(1 for x in h2h if x["evIcin"] == "B")
    n = len(h2h)
    onde = "ev" if we > wd else "dep" if wd > we else "denk"
    k = _kart(onde, f"{we} galibiyet", f"{wd} galibiyet", [f"Son {n} karşılaşma: {b} beraberlik, {wd} mağlubiyet."], [f"Son {n} karşılaşma: {b} beraberlik, {we} mağlubiyet."])
    k["h2h"] = h2h
    return k


def _puan_durumu(puan: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if not puan or not puan.get("ev") or not puan.get("dep"):
        return _bilgi_yok()
    n = puan["n"]
    se, sd = puan["ev"]["genel"]["sira"], puan["dep"]["genel"]["sira"]
    le, ld = konum(se, n), konum(sd, n)
    k = _kart("denk" if le == ld else ("ev" if se < sd else "dep"), le, ld, [f"{se}. sırada ({n} takım)."], [f"{sd}. sırada ({n} takım)."])
    k["tablo"] = {"ev": puan["ev"], "dep": puan["dep"]}
    return k


def _gol_sut(mac: Dict[str, Any]) -> Dict[str, Any]:
    ev, dep = mac["ev"], mac["dep"]
    le: List[str] = []
    ld: List[str] = []
    taraflar: List[str] = []
    d = _dayanak(mac, "hucum")
    if d:
        mt = re.search(r"gol: (.+?) (\d+,\d+), (.+?) (\d+,\d+) \(lig ortalaması (\d+,\d+)\)", d["ozet"])
        if mt:
            lig = mt.group(5)
            le.append(f"Maç başına {mt.group(2) if mt.group(1) == ev else mt.group(4)} gol atıyor (lig {lig}).")
            ld.append(f"Maç başına {mt.group(4) if mt.group(3) == dep else mt.group(2)} gol atıyor (lig {lig}).")
            taraflar.append(d["taraf"])
    d = _dayanak(mac, "oyun_stili")
    if d:
        mt = re.search(r"takım (.+?) \(%(\d+), (.+?) %(\d+)\)", d["ozet"])
        if mt:
            v = {mt.group(1): int(mt.group(2)), mt.group(3): int(mt.group(4))}
            le.append(f"Sezon boyunca topla oynama %{v.get(ev, '—')}.")
            ld.append(f"Sezon boyunca topla oynama %{v.get(dep, '—')}.")
            taraflar.append(d["taraf"])
    for kimlik, L in (("hakim_ev", le), ("hakim_dep", ld)):
        d = _dayanak(mac, kimlik)
        if d:
            L.extend((d.get("notlar") or [])[:2])
            taraflar.append(d["taraf"])
    for kimlik, L in (("savunma_zaafi_ev", le), ("savunma_zaafi_dep", ld)):
        d = _dayanak(mac, kimlik)
        if d:
            L.append(_ilk_not(d))
            taraflar.append(d["taraf"])
    if not le and not ld:
        return _bilgi_yok()

    def baslik(L):
        if L and L[0].startswith("Maç başına"):
            return L[0].split(" (")[0].replace(" atıyor", "").replace("Maç başına ", "Maç başı ")
        if L and L[0].startswith("Sezon boyunca topla"):
            return L[0].replace("Sezon boyunca topla oynama", "Topla oynama").rstrip(".")
        return "Veriler aşağıda"

    e, dd = taraflar.count("ev"), taraflar.count("dep")
    return _kart("ev" if e > dd else "dep" if dd > e else "denk", baslik(le), baslik(ld), le or ["Dikkat çekici bir şey yok."], ld or ["Dikkat çekici bir şey yok."])


def _yorgunluk(mac: Dict[str, Any]) -> Dict[str, Any]:
    rev, rdep, y = _dayanak(mac, "rotasyon_ev"), _dayanak(mac, "rotasyon_dep"), _dayanak(mac, "yorgunluk")
    if not (rev or rdep or y):
        return _bilgi_yok()
    if y and not (rev or rdep):
        n = _ilk_not(y)
        return _kart("denk", "Yorgunluk notu", "Yorgunluk notu", [n], [n])
    te, td = (rev or {}).get("notlar") or [], (rdep or {}).get("notlar") or []
    onde = "denk" if (rev and rdep) else ("dep" if rev else "ev")
    yok = ["Dikkat çekici bir şey yok."]
    return _kart(onde, "Yoğun program" if rev else "—", "Yoğun program" if rdep else "—",
                 [te[0] if te else "Yorgunluk ya da rotasyon olabilir."] if rev else yok, [td[0] if td else "Yorgunluk ya da rotasyon olabilir."] if rdep else yok)


def _taktik(mac: Dict[str, Any]) -> Dict[str, Any]:
    ve, vd = _dayanak(mac, "oyuncu_hucum_ev_defans_dep"), _dayanak(mac, "oyuncu_hucum_dep_defans_ev")
    ke, kd = _dayanak(mac, "kontra_ev"), _dayanak(mac, "kontra_dep")
    if not (ve or vd or ke or kd):
        return _bilgi_yok()
    le: List[str] = []
    ld: List[str] = []
    taraflar: List[str] = []
    ee = ed = "—"
    if ve:
        n = ve.get("notlar") or []
        if n:
            le.append(n[0])
            ld.append(n[1] if len(n) > 1 else "")
        taraflar.append(ve["taraf"])
        ee = "Forvetler zorlanır" if "zor" in ve["ozet"] else "Belirgin üstünlük yok"
        ed = "Defans düelloda güçlü" if "güçlü" in ve["ozet"] else "Belirgin üstünlük yok"
    if vd:
        n = vd.get("notlar") or []
        if n:
            ld.insert(0, n[0])
            le.append(n[1] if len(n) > 1 else "")
        taraflar.append(vd["taraf"])
        ed = "Forvetler zorlanır" if "zor" in vd["ozet"] else ed
        ee = "Defans düelloda güçlü" if "güçlü" in vd["ozet"] and not ve else ee
    for d, L in ((ke, le), (kd, ld)):
        if d:
            L.append(_ilk_not(d))
            taraflar.append(d["taraf"])
    le, ld = [x for x in le if x], [x for x in ld if x]
    if ke and ee == "—":
        ee = "Kontraya açık"
    if kd and ed == "—":
        ed = "Kontraya açık"
    e, dd = taraflar.count("ev"), taraflar.count("dep")
    yok = ["Dikkat çekici bir şey yok."]
    return _kart("ev" if e > dd else "dep" if dd > e else "denk", ee, ed, le or yok, ld or yok)


def _hava(sonuclar: Sequence[str]) -> str:
    s, n = _say(sonuclar), len(sonuclar)
    if s["M"] == 0:
        return f"{n} maçtır yenilmedi"
    if s["M"] == n:
        return f"{n} maçın hepsini kaybetti"
    if s["G"] == 0:
        return f"{n} maçta kazanamadı"
    if s["M"] >= n - 1:
        return f"{n} maçta {s['M']} yenilgi"
    if s["G"] >= n - 1:
        return f"{n} maçta {s['G']} galibiyet"
    return "Dalgalı gidişat"


def _moral(ev_form: List[Dict[str, Any]], dep_form: List[Dict[str, Any]]) -> Dict[str, Any]:
    if not ev_form or not dep_form:
        return _bilgi_yok()
    se = [x["s"] for x in reversed(ev_form)]                      # eskiden yeniye
    sd = [x["s"] for x in reversed(dep_form)]
    yok = ["Teknik direktör verisi henüz yok."]
    return _kart(_fark_onde(_say(se), _say(sd)), _hava(se), _hava(sd), yok, yok)


def _hakem(mac: Dict[str, Any], hakem: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if not hakem:
        bekle = ["Hakem açıklandığında burada takımın o hakemle sonuçları görünür."]
        return _kart("yok", "Hakem henüz açıklanmadı", "", bekle, bekle)

    def satir(takim: str, sonuc: Sequence[int]) -> str:
        g, b, m = sonuc
        return f"{takim} bu hakemle {g + b + m} maça çıktı: {g} galibiyet, {b} beraberlik, {m} mağlubiyet." if g + b + m else f"{takim} bu hakemle daha önce maça çıkmadı."

    return _kart("yok", f"Hakem: {hakem['ad']}", "", [satir(mac["ev"], hakem["ev"])], [satir(mac["dep"], hakem["dep"])])


def _yuzdeler(model: Dict[str, float]) -> List[int]:
    """[ev, beraberlik, deplasman] yüzdesi; toplam 100 (en büyük kalan yöntemi)."""
    ham = [float(model["1"]), float(model["0"]), float(model["2"])]
    toplam = sum(ham)
    ham = [x * 100 / toplam for x in ham]
    alt = [int(x) for x in ham]
    for i in sorted(range(3), key=lambda i: -(ham[i] - alt[i]))[: 100 - sum(alt)]:
        alt[i] += 1
    return alt


def kartlari_kur(mac: Dict[str, Any], veri: Dict[str, Any]) -> Dict[str, Any]:
    """mac: paketteki maç; veri: {ev_form, dep_form, ev_ic, dep_dis, h2h, puan, hakem}. Döner: kartlar (10), ozet, p ([ev, ber, dep] %), cumle."""
    kartlar = [
        _sakatlik(mac),
        _mac_karti(veri.get("ev_form") or [], veri.get("dep_form") or [], lambda n, g, y: f"Son {n} maç; {g} gol attı, {y} yedi.", lambda n, g, y: f"Son {n} maç; {g} gol attı, {y} yedi."),
        _karsilasmalar(veri.get("h2h") or []),
        _mac_karti(veri.get("ev_ic") or [], veri.get("dep_dis") or [], lambda n, g, y: f"Evinde son {n} maç.", lambda n, g, y: f"Deplasmanda son {n} maç."),
        _puan_durumu(veri.get("puan")),
        _gol_sut(mac),
        _yorgunluk(mac),
        _taktik(mac),
        _moral(veri.get("ev_form") or [], veri.get("dep_form") or []),
        _hakem(mac, veri.get("hakem")),
    ]
    for k, (ikon, baslik) in zip(kartlar, BASLIKLAR):
        k["ik"], k["baslik"] = ikon, baslik
    sonuc = _adim(mac, "sonuc")
    return {"kartlar": kartlar, "ozet": {s: sum(1 for k in kartlar if k["onde"] == s) for s in ("ev", "dep", "denk")},
            "p": _yuzdeler(mac["model"]), "cumle": sonuc["metin"] if sonuc else ""}


def h2h_satiri(satir: Tuple[Any, int, int, int, int], ev_takim: int, adlar: Dict[int, Tuple[str, Optional[int]]]) -> Dict[str, Any]:
    """Eski karşılaşma satırı; evIcin: şimdiki maçın ev sahibi takımı açısından sonuç."""
    tarih, h, a, gh, ga = satir
    ben, onlar = (gh, ga) if h == ev_takim else (ga, gh)
    return {"t": tarih.strftime("%d.%m.%Y"), "h": adlar[h][0], "hId": adlar[h][1], "a": adlar[a][0], "aId": adlar[a][1], "gh": gh, "ga": ga,
            "evIcin": "G" if ben > onlar else "B" if ben == onlar else "M"}

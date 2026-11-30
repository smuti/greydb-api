"""Farklı ülke liglerinden takımların maçında (Avrupa kupaları) piyasa oranından 1-0-2 ihtimali.

Neden: istatistiksel model (matchforge /api/ms/predict) yalnızca iç ligleri görür; Fenerbahçe'nin Süper Lig gücü ile Liverpool'un PL gücü aynı
ölçekte değildir (kupa maçları eğitime girmiyor). Oran ise lig farkını zaten fiyatlar. Bu modül iddaa "Maç Sonucu" pazarından komisyonu çıkarıp
matchforge sonucuyla AYNI şekilde (p1/p0/p2 + decision + facts) bir tahmin döndürür; böylece kayıt, ekran ve Skorjin akışı değişmeden çalışır.
"""
from typing import Any, Dict, List, Optional

from app.services.iddaa_eslestir import takim_benzer

SINGLE_MIN = 0.50   # matchforge ms_model/config.py ile aynı eşikler: >= tek (banko)
DOUBLE_MIN = 0.43   # >= favori + beraberlik, altı üçlü
KAYNAK = "piyasa-iddaa"

# Spor Toto turnuva kimliği -> ad. Haritada olmayan kimlikte ad UYDURULMAZ (çağıran genel ad kullanır).
TURNUVALAR = {218: "Şampiyonlar Ligi", 237: "Avrupa Ligi", 236: "Konferans Ligi", 258: "Uluslar Ligi"}   # 258: 15. Oyun Programı canlı API'sinden (30 takım, hepsi 258)
GENEL_TURNUVA = "Avrupa Kupası"
ULUSLAR_LIGI = "Uluslar Ligi"


# public.leagues (üretim DB): 10 Champions League, 11 Europa League, 34 Conference League (2026-11-08'de geçmiş doldurmayla açıldı; eski sabit {1, 2, 39} veritabanında olmayan kimliklerdi). Bu "lige" kayıtlı takımın iç ligi yoktur (Shakhtar, Sporting...):
# iki takım da aynı kupa kimliğinde görünse bile maç farklı ülke liglerindendir, model uygun değil.
AVRUPA_KUPA_LIG_IDLERI = {10, 11, 34}
# public.leagues: 24-27 UEFA Uluslar Ligi A-D. Milli takımların veritabanında geçmişi yok (2-6 maç); ms_model hepsine aynı varsayılan olasılığı döndürür
# (Bulgaristan-İzlanda ve Lihtenştayn-Azerbaycan canlıda birebir %43/%27/%29 kaydedildi), bu yüzden model değil piyasa oranı kullanılır.
ULUSLAR_LIGI_IDLERI = {24, 25, 26, 27}


def milli_mac_mi(ev_lig_id: Optional[int], dep_lig_id: Optional[int]) -> bool:
    return ev_lig_id in ULUSLAR_LIGI_IDLERI or dep_lig_id in ULUSLAR_LIGI_IDLERI


AYRISMA_ESIGI = 10      # puan: piyasa ile bizim hesabımız bir sonuçta bu kadar ya da daha fazla ayrışırsa "ayrışıyor" denir
_YON = {"p1": "ev sahibinin kazanmasını", "p0": "beraberliği", "p2": "deplasmanın kazanmasını"}


def ikinci_gorus(piyasa: Dict[str, Any], model: Dict[str, Any]) -> Dict[str, Any]:
    """Milli maçta karar piyasadan gelir; bizim istatistiksel hesabımız (milli-1.0) yazıda ikinci görüş olarak yer alır. İkisi arasındaki ayrışma açıkça işaretlenir.
    Kasıtlı olarak harmanlanmaz: harman ağırlığını doğrulayacak oran geçmişimiz yok. Çıktıdaki sayılar yüzde doğrulamasında desteklenmiş sayılır (match_data içinde)."""
    pi, mi = piyasa["facts"]["ihtimaller"], model["facts"]["ihtimaller"]
    fark = {k: (mi[k] - pi[k]) * 100 for k in ("p1", "p0", "p2")}
    k = max(fark, key=lambda x: abs(fark[x]))
    puan = round(abs(fark[k]))
    f = model["facts"]
    return dict(
        kaynak="bizim istatistiksel hesabımız (milli takım, yalnız maç sonucu)",
        ihtimaller={x: round(mi[x], 3) for x in ("p1", "p0", "p2")}, onerilen=f.get("onerilen"), guc_farki=f.get("guc_farki"),
        ayni_yon=max(pi, key=pi.get) == max(mi, key=mi.get), ayrisma=abs(fark[k]) >= AYRISMA_ESIGI, ayrisma_puani=puan,
        ayrisma_aciklama=f"Hesabımız {_YON[k]} piyasadan {puan} puan {'daha yüksek' if fark[k] > 0 else 'daha düşük'} görüyor.",
        uyarilar=[u for u in f.get("uyarilar", []) if "yeterli geçmiş veri yok" in u])


# Yerel kupalar: (ad, o ülkenin public.leagues kimlikleri, kupanın kendi kimliği). 42 DFB Pokal, 43 Coppa Italia; Türkiye ve İngiltere kupalarının lig kaydı yok.
# Kupa kimliği ülke kümesinde de durur: yalnız kupada görülmüş alt küme takımının public.teams.league_id'si kupa kimliğidir.
YEREL_KUPALAR = (
    ("Türkiye Kupası", frozenset({4, 28}), None),
    ("İngiltere Kupası", frozenset({5, 36}), None),
    ("Almanya Kupası", frozenset({7, 41, 42}), 42),
    ("İtalya Kupası", frozenset({8, 44, 43}), 43),
)
YEREL_KUPA_LIG_IDLERI = tuple(k for _, _, k in YEREL_KUPALAR if k is not None)


def yerel_kupa_adi(turnuva_id: Optional[int], ev_lig_id: Optional[int], dep_lig_id: Optional[int]) -> Optional[str]:
    """Maç yerel kupa maçıysa adı, değilse None. Fikstürde turnuva biliniyorsa yalnız o belirler; bilinmiyorsa aynı ülkenin iki FARKLI kümesinden
    takımlar ancak kupada karşılaşır. Aynı kümeden iki takımın fikstürü bulunamazsa lig maçı sayılır."""
    for ad, ligler, kupa_id in YEREL_KUPALAR:
        if turnuva_id is not None:
            if turnuva_id == kupa_id:
                return ad
        elif ev_lig_id != dep_lig_id and {ev_lig_id, dep_lig_id} <= ligler:
            return ad
    return None


def farkli_lig_mi(ev_lig_id: Optional[int], dep_lig_id: Optional[int]) -> bool:
    if ev_lig_id in AVRUPA_KUPA_LIG_IDLERI or dep_lig_id in AVRUPA_KUPA_LIG_IDLERI or milli_mac_mi(ev_lig_id, dep_lig_id):
        return True
    return ev_lig_id != dep_lig_id


def turnuva_adi(turnuva_id: Optional[int]) -> Optional[str]:
    return TURNUVALAR.get(turnuva_id) if turnuva_id is not None else None


def ms_pazari(olay: Dict[str, Any]) -> Optional[Dict[str, float]]:
    """iddaa olayındaki 'Maç Sonucu' (t=1, st=1) pazarının 1/0/2 oranları. 'Handikaplı MS' (st=100) ve diğer 1-0-2 pazarları KARIŞTIRILMAZ."""
    for p in olay.get("m") or []:
        if p.get("t") == 1 and p.get("st") == 1:
            oran = {str(o.get("n")): o.get("odd") for o in p.get("o") or []}
            if all(isinstance(oran.get(k), (int, float)) and oran[k] > 1 for k in ("1", "0", "2")):
                return {k: float(oran[k]) for k in ("1", "0", "2")}
    return None


def ihtimaller(oran: Dict[str, float]) -> Dict[str, float]:
    """Oranların tersi, toplam 1'e normalize edilir (bahis komisyonu çıkar)."""
    ters = {k: 1.0 / v for k, v in oran.items()}
    toplam = sum(ters.values())
    return {k: v / toplam for k, v in ters.items()}


def olay_bul(olaylar: List[Dict[str, Any]], ev: str, dep: str) -> Optional[Dict[str, Any]]:
    """Ev VE deplasman adı benzeyen olay. iddaa listesinde aynı maç bazen oransız boş bir kayıtla ikinci kez geçer (canlıda Fenerbahçe–Liverpool):
    yalnızca Maç Sonucu oranı olan adaylar sayılır; oranları birbirinden FARKLI birden çok aday varsa yanlış bağlamak yerine None."""
    aday = [e for e in olaylar if e.get("hn") and e.get("an") and takim_benzer(ev, e["hn"]) and takim_benzer(dep, e["an"]) and ms_pazari(e)]
    return aday[0] if aday and all(ms_pazari(e) == ms_pazari(aday[0]) for e in aday) else None


def _guven(p: float, n: int) -> str:
    """matchforge ms_model/explain.py coverage_language ile aynı dil."""
    if n == 3:
        return "tam kapsama"
    if n == 1:
        return "güçlü ihtimal" if p >= 0.65 else "ağırlıklı ihtimal" if p >= 0.50 else "gerçekçi ihtimal" if p >= 0.35 else "sürpriz ihtimali" if p >= 0.20 else "zor ihtimal"
    return "güvenli kapanış" if p >= 0.80 else ("geniş kapsama" if p >= 0.70 else "temkinli kapsama")


def karar(p1: float, p0: float, p2: float) -> Dict[str, Any]:
    """matchforge ms_model/decision.py decide ile aynı kural: beraberlik favori seçilmez, en yüksek ihtimale göre tek / çift / üçlü."""
    p = (p1, p0, p2)
    kod = ("1", "0", "2")
    top = max(range(3), key=lambda i: p[i])
    if top == 1 or p[top] < DOUBLE_MIN:
        return dict(tier="uclu", senaryo="1-0-2", secimler=["1", "0", "2"], kolon=3, banko=False)
    if p[top] >= SINGLE_MIN:
        return dict(tier="tek", senaryo=kod[top], secimler=[kod[top]], kolon=1, banko=True)
    return dict(tier="cift", senaryo="1-0" if top == 0 else "0-2", secimler=[kod[top], "0"], kolon=2, banko=False)


_PARCALAR = {"1": ("1",), "0": ("0",), "2": ("2",), "1-0": ("1", "0"), "1-2": ("1", "2"), "0-2": ("0", "2"), "1-0-2": ("1", "0", "2")}   # 1-2: beraberlik dışarıda; yalnız Fuat seçimi için, karar kuralı (karar) bunu seçmez


def piyasa_tahmini(olaylar: List[Dict[str, Any]], ev_adi: str, dep_adi: str, yerel_kupa: bool = False) -> Optional[Dict[str, Any]]:
    """matchforge /api/ms/predict sonucuyla aynı şekilde sözlük; iddaa'da maç ya da Maç Sonucu pazarı yoksa None."""
    olay = olay_bul(olaylar, ev_adi, dep_adi)
    oran = ms_pazari(olay) if olay else None
    if not oran:
        return None
    ih = ihtimaller(oran)
    p1, p0, p2 = ih["1"], ih["0"], ih["2"]
    dec = karar(p1, p0, p2)
    senaryolar = []
    for kod, parca in _PARCALAR.items():
        p = sum(ih[k] for k in parca)
        senaryolar.append(dict(senaryo=kod, ihtimal=p, guven_dili=_guven(p, len(parca)), onerilen=(kod == dec["senaryo"])))
    neden = "farklı kümelerden" if yerel_kupa else "farklı ülke liglerinden"
    facts = dict(
        ev=ev_adi, deplasman=dep_adi, ihtimaller=dict(p1=p1, p0=p0, p2=p2),
        favori_taraf="ev" if p1 >= p2 else "deplasman",
        kademe=dec["tier"], onerilen=dec["senaryo"], banko=dec["banko"], kolon=dec["kolon"], senaryolar=senaryolar,
        uyarilar=[f"Bu ihtimaller iddaa Maç Sonucu oranlarından (bahis payı çıkarılarak) hesaplandı; {neden} takımlar karşılaştığı için istatistiksel modelin yerine kullanıldı.",
                  "Kadro, sakatlık, hakem ve hava durumu hesaba katılmadı; tahmin maçtan günler önce üretilir."],
        model_version=KAYNAK, as_of=None, kaynak="piyasa", oranlar=oran)
    return dict(home_team_id=None, away_team_id=None, p1=p1, p0=p0, p2=p2, decision=dec, facts=facts)

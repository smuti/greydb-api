"""Karosel kontratı §9-§10: oyuncu arama ve sezon istatistiği (saf fonksiyonlar)."""
import re
import unicodedata
from typing import Any, Dict, List, Optional

from app.services.karosel_ozet import TutarsizVeri, _tsi, kisa_oyuncu_adi

FOTO = "https://images.fotmob.com/image_resources/playerimages/{id}.png"
EN_FAZLA = 10


def ad_anahtari(ad: str) -> str:
    """Aksansız, küçük harf, tire/boşluk tek boşluk: `OSİMHEN`, `Aktürkoğlu`, `en-nesyri` -> osimhen, akturkoglu, en nesyri."""
    s = unicodedata.normalize("NFKD", (ad or "").replace("ı", "i").replace("İ", "i").casefold())
    s = "".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r"[\s\-_.']+", " ", s).strip()


def ara(adaylar: List[Dict[str, Any]], q: str) -> List[Dict[str, Any]]:
    """Her sorgu sözcüğü adın bir sözcüğüyle başlamalı. Sıra: tam ad > ad öneki > sözcük eşleşmesi; eşitlikte kısa ad önce, sonra kimlik."""
    anahtar = ad_anahtari(q)
    parcalar = anahtar.split()
    if not parcalar:
        return []
    bulunan = []
    for o in adaylar:
        ad = ad_anahtari(o["name"])
        sozcukler = ad.split()
        if not all(any(w.startswith(p) for w in sozcukler) for p in parcalar):
            continue
        puan = 0 if ad == anahtar else 1 if ad.startswith(anahtar) else 2
        bulunan.append((puan, len(ad), o["id"], o))
    bulunan.sort(key=lambda x: x[:3])
    return [{"id": o["id"], "name": o["name"], "shortName": kisa_oyuncu_adi(o["name"]), "position": o["position"], "team": o["team"],
             "shirtNumber": o.get("shirtNumber")} for *_, o in bulunan[:EN_FAZLA]]


def _sayi(v: Optional[Any]) -> Optional[int]:
    return None if v is None else int(v)


def _ondalik(v: Optional[Any], basamak: int) -> Optional[float]:
    return None if v is None else round(float(v), basamak)


def istatistik_olustur(kimlik: Dict[str, Any], a: Dict[str, Any], sezon: str, lig: Dict[str, Any], simdi) -> Dict[str, Any]:
    """Kontrat §10.1. `kimlik`: id, name, position, team, shirtNumber. `a`: ligdeki sezon toplamları (SQL; yoksa None)."""
    kaleci = None
    if kimlik["position"] == "GK":
        kurtaris, yenilen = _sayi(a.get("saves")), _sayi(a.get("goals_conceded")) or 0
        kaleci = {"saves": kurtaris, "savePercentage": None if kurtaris is None or kurtaris + yenilen == 0 else round(100 * kurtaris / (kurtaris + yenilen), 1),
                  "goalsConceded": yenilen, "cleanSheets": _sayi(a.get("clean_sheets")) or 0, "penaltiesSaved": _sayi(a.get("penalties_saved"))}
    stats = {
        "appearances": _sayi(a["appearances"]) or 0, "starts": _sayi(a["starts"]) or 0, "minutesPlayed": _sayi(a["minutes"]) or 0,
        "goals": _sayi(a["goals"]) or 0, "penaltyGoals": _sayi(a.get("penalty_goals")), "assists": _sayi(a["assists"]) or 0,
        "expectedGoals": _ondalik(a.get("xg"), 2), "expectedAssists": _ondalik(a.get("xa"), 2),
        "shots": _sayi(a.get("shots")), "shotsOnTarget": _sayi(a.get("shots_on_target")), "bigChancesCreated": _sayi(a.get("big_chances_created")),
        "keyPasses": _sayi(a.get("key_passes")), "accuratePasses": _sayi(a.get("accurate_passes")), "totalPasses": _sayi(a.get("total_passes")),
        "successfulDribbles": _sayi(a.get("successful_dribbles")), "dribbleAttempts": _sayi(a.get("dribble_attempts")),
        "duelsWon": _sayi(a.get("duels_won")), "duelsTotal": _sayi(a.get("duels_total")), "aerialsWon": _sayi(a.get("aerials_won")), "aerialsTotal": _sayi(a.get("aerials_total")),
        "tackles": _sayi(a.get("tackles")), "interceptions": _sayi(a.get("interceptions")), "recoveries": _sayi(a.get("recoveries")), "clearances": _sayi(a.get("clearances")),
        "foulsCommitted": _sayi(a.get("fouls_committed")), "foulsWon": _sayi(a.get("fouls_won")),
        "yellowCards": _sayi(a["yellow"]) or 0, "redCards": _sayi(a["red"]) or 0,
        "averageRating": _ondalik(a.get("rating"), 2), "goalkeeper": kaleci,
    }
    return {"schemaVersion": "1.0", "generatedAt": _tsi(simdi), "season": sezon, "league": {"id": lig["id"], "name": lig["name"]},
            "player": {"id": kimlik["id"], "name": kimlik["name"], "shortName": kisa_oyuncu_adi(kimlik["name"]), "position": kimlik["position"], "positionDetail": None,
                       "birthDate": None, "nationality": None, "shirtNumber": kimlik.get("shirtNumber"), "team": kimlik.get("team"), "photoUrl": FOTO.format(id=kimlik["id"])},
            "stats": stats}


def oyuncu_dogrula(y: Dict[str, Any]) -> None:
    """Kontrat §13 (şemanın yakalayamadıkları)."""
    s = y["stats"]
    def hata(kural):
        raise TutarsizVeri(f"oyuncu {y['player']['id']}: {kural}")
    def kucuk(a, b, kural):
        if s[a] is not None and s[b] is not None and s[a] > s[b]:
            hata(kural)
    kucuk("starts", "appearances", "starts > appearances")
    if s["appearances"] == 0 and s["minutesPlayed"] != 0:
        hata("hiç oynamamış ama dakikası var")
    kucuk("penaltyGoals", "goals", "penaltyGoals > goals")
    kucuk("shotsOnTarget", "shots", "shotsOnTarget > shots")
    kucuk("goals", "shots", "goals > shots")
    for a, b in (("accuratePasses", "totalPasses"), ("successfulDribbles", "dribbleAttempts"), ("duelsWon", "duelsTotal"), ("aerialsWon", "aerialsTotal")):
        kucuk(a, b, f"{a} > {b}")
    kucuk("aerialsWon", "duelsWon", "aerialsWon > duelsWon")
    kucuk("aerialsTotal", "duelsTotal", "aerialsTotal > duelsTotal")
    if s["minutesPlayed"] > s["appearances"] * 130:
        hata("minutesPlayed > appearances × 130")
    if (y["player"]["position"] == "GK") != (s["goalkeeper"] is not None):
        hata("goalkeeper yalnız kalecide dolu olmalı")

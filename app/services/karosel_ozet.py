"""Instagram karosel veri kontratı (v1.1): kendi veritabanımızdan, FotMob'a istek atmadan. Saf fonksiyonlar; SQL ayrı katmanda."""
from typing import Any, Dict, List, Optional

_TUR = {"YELLOW_CARD": "yellow", "YELLOW_RED_CARD": "second_yellow", "RED_CARD": "red"}


def kisa_oyuncu_adi(ad: str) -> str:
    """`<ad baş harfi>. <soyad>`; tek sözcüklü adlar (Fred) olduğu gibi."""
    parca = (ad or "").split()
    return ad.strip() if len(parca) < 2 else f"{parca[0][0]}. {parca[-1]}"


def _taraf(team_id: Any, ev_id: Any, dep_id: Any) -> Optional[str]:
    return "home" if team_id == ev_id else "away" if team_id == dep_id else None


def _dakika(minute: Optional[int], ek: Optional[int]):
    """Kontrat: minute 1-90, uzatma ayrı alanda (45+1' -> 45, 1). 90'ı aşan dakika 90 + fark'a katlanır; ek 0 -> None."""
    m, e = int(minute or 0), int(ek or 0)
    if m > 90:
        e, m = e + (m - 90), 90
    return max(m, 1), (e or None)


def olaylar_donustur(satirlar: List[Dict[str, Any]], ev_id: Any, dep_id: Any) -> List[Dict[str, Any]]:
    """match_events satırları -> yalnız gol ve kart olayları, kontrat sırasında, gollerde koşan skorla."""
    olaylar = []
    for s in satirlar:
        tip, taraf = s.get("event_type"), _taraf(s.get("team_id"), ev_id, dep_id)
        if taraf is None or (tip != "GOAL" and tip not in _TUR):
            continue
        if tip == "GOAL":
            kk = bool(s.get("is_own_goal"))
            tur = "own_goal" if kk else "penalty_goal" if s.get("is_penalty") else "goal"
            taraf = ("away" if taraf == "home" else "home") if kk else taraf       # kendi kalesine: skor rakibe yazılır
        else:
            tur = _TUR[tip]
        dk, ek = _dakika(s.get("minute"), s.get("added_time"))
        ad = (s.get("player_name") or "").strip()
        olaylar.append((dk, ek or 0, s.get("id") or 0, {"type": tur, "minute": dk, "addedTime": ek, "side": taraf,
                        "player": {"id": None, "name": ad, "shortName": kisa_oyuncu_adi(ad)}, "scoreAfter": None}))
    olaylar.sort(key=lambda x: x[:3])
    skor = {"home": 0, "away": 0}
    cikti = []
    for *_, o in olaylar:
        if o["type"] in ("goal", "penalty_goal", "own_goal"):
            skor[o["side"]] += 1
            o["scoreAfter"] = dict(skor)
        cikti.append(o)
    return cikti


def devre_arasi_skoru(olaylar: List[Dict[str, Any]]) -> Dict[str, int]:
    """İlk yarı: dakikası ≤ 45 olan goller (45+X dahil)."""
    skor = {"home": 0, "away": 0}
    for o in olaylar:
        if o["scoreAfter"] is not None and o["minute"] <= 45:
            skor[o["side"]] += 1
    return skor


_BITTI = {"finished", "postponed", "cancelled", "abandoned"}


def hafta_durumu(maclar: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Kontrat §3.2. Her maç `durum` (scheduled/live/finished/postponed/cancelled/abandoned) ve `bitis` (biten maçın bitiş saati) taşır.
    completed: her maç bitti/ertelendi/iptal/yarım kaldı VE en az biri finished; not_started: hepsi scheduled; kalanı in_progress."""
    toplam = len(maclar)
    biten = [m for m in maclar if m["durum"] == "finished"]
    if toplam and all(m["durum"] == "scheduled" for m in maclar):
        durum = "not_started"
    elif toplam and all(m["durum"] in _BITTI for m in maclar) and biten:
        durum = "completed"
    else:
        durum = "in_progress"
    saatler = [m["bitis"] for m in biten if m.get("bitis") is not None]
    return {"status": durum, "matchesTotal": toplam, "matchesFinished": len(biten), "lastMatchEndAt": max(saatler) if saatler else None}


_FORM = {"G": "W", "B": "D", "M": "L"}


def puan_durumu_satirlari(maclar: List[Dict[str, Any]], hafta: int) -> List[Dict[str, Any]]:
    """Kontrat §3.3: `hafta` sonundaki sıra; previousRank = bir önceki hafta sonundaki sıra (1. haftada null).
    maclar: round, tarih, ev_id, ev_ad, dep_id, dep_ad, ev_gol, dep_gol (takım kimlikleri FotMob kimliği). Hesap `puan_durumu.hesapla`."""
    from app.services.puan_durumu import hesapla
    simdi = hesapla([m for m in maclar if (m.get("round") or 0) <= hafta])
    onceki = {t["takim_id"]: t["sira"] for t in hesapla([m for m in maclar if (m.get("round") or 0) < hafta])} if hafta > 1 else {}
    return [{
        "rank": t["sira"], "previousRank": onceki.get(t["takim_id"]),
        "team": {"id": t["takim_id"], "name": t["takim"], "shortName": t["takim"], "logoUrl": None},
        "played": t["oynanan"], "won": t["galibiyet"], "drawn": t["beraberlik"], "lost": t["maglubiyet"],
        "goalsFor": t["atilan"], "goalsAgainst": t["yenilen"], "goalDifference": t["averaj"], "points": t["puan"],
        "form": [_FORM[f] for f in t["form"]],
    } for t in simdi]


class TutarsizVeri(ValueError):
    """Kontrat §6 tutarlılık kuralı bozuldu: yarım/yanlış veri dönmek yerine uç 503 verir."""


def _tsi(dt) -> str:
    """Veritabanı UTC (naif) saat tutar; Türkiye UTC+3 sabit (yaz saati yok)."""
    from datetime import timedelta
    return (dt + timedelta(hours=3)).strftime("%Y-%m-%dT%H:%M:%S+03:00")


def mac_karti(s: Dict[str, Any]) -> Dict[str, Any]:
    """Kontrat §3.4. `s`: fotmob_match_id, tarih (UTC), durum, ev/dep (Team sözlüğü), ev_ic_id/dep_ic_id (olay satırlarındaki iç takım kimliği),
    ev_gol/dep_gol (None = oynanmadı), olaylar (match_events satırları)."""
    skor = None if s.get("ev_gol") is None or s.get("dep_gol") is None else {"home": int(s["ev_gol"]), "away": int(s["dep_gol"])}
    olaylar = olaylar_donustur(s.get("olaylar") or [], s["ev_ic_id"], s["dep_ic_id"]) if skor is not None else []
    return {"id": s["fotmob_match_id"], "kickoff": _tsi(s["tarih"]), "status": s["durum"], "home": s["ev"], "away": s["dep"],
            "score": skor, "halfTimeScore": devre_arasi_skoru(olaylar) if skor is not None else None, "events": olaylar}


def ozet_dogrula(yanit: Dict[str, Any]) -> None:
    """Kontrat §6 (şemanın yakalayamadıkları): bozuksa TutarsizVeri."""
    gorulen = set()
    for m in yanit.get("matches", []):
        for takim in (m["home"]["id"], m["away"]["id"]):
            if takim in gorulen:
                raise TutarsizVeri(f"takım haftada iki kez geçiyor: {takim}")
            gorulen.add(takim)
        if m["status"] != "finished" or m["score"] is None:
            continue
        goller = [e for e in m["events"] if e["scoreAfter"] is not None]
        sayi = {"home": sum(1 for e in goller if e["side"] == "home"), "away": sum(1 for e in goller if e["side"] == "away")}
        if sayi != m["score"] or (goller and goller[-1]["scoreAfter"] != m["score"]):
            raise TutarsizVeri(f"maç {m['id']}: gol olayları skorla uyuşmuyor ({sayi} ≠ {m['score']})")
        sarilar = set()
        for e in m["events"]:
            anahtar = (e["side"], e["player"]["name"])
            if e["type"] == "yellow":
                sarilar.add(anahtar)
            elif e["type"] == "second_yellow" and anahtar not in sarilar:
                raise TutarsizVeri(f"maç {m['id']}: ikinci sarı, öncesinde sarı kart yok ({e['player']['name']})")
    for t in yanit.get("standings", []):
        if t["won"] + t["drawn"] + t["lost"] != t["played"] or t["goalsFor"] - t["goalsAgainst"] != t["goalDifference"]:
            raise TutarsizVeri(f"puan durumu satırı tutarsız: {t['team']['name']}")
    sira = [t["rank"] for t in yanit.get("standings", [])]
    if sira and sorted(sira) != list(range(1, len(sira) + 1)):
        raise TutarsizVeri("puan durumu sıraları 1..N değil")

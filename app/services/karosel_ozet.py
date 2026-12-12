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
            # match_events.team_id = FotMob isHome: golün SAYILDIĞI taraf (kendi kalesine golde de); oyuncu rakip takımdandır. Ters çevrilmez (canlı veriyle doğrulandı).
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


_SEMA_DIZINI = None


def sema_dogrula(yanit: Dict[str, Any], ad: str = "super-lig-haftalik-ozet-1.0.json") -> None:
    """Yanıtı kontratın JSON Schema'sına (draft 2020-12) karşı doğrular; uymazsa TutarsizVeri (uç 503 verir)."""
    import json
    from pathlib import Path
    from jsonschema import Draft202012Validator
    yol = Path(__file__).resolve().parent.parent / "semalar" / "karosel" / ad
    hatalar = sorted(Draft202012Validator(json.loads(yol.read_text(encoding="utf-8"))).iter_errors(yanit), key=lambda e: list(e.path))
    if hatalar:
        e = hatalar[0]
        raise TutarsizVeri(f"şemaya uymuyor: {'/'.join(str(p) for p in e.path)}: {e.message[:120]}")


def durum_esle(m: Dict[str, Any], simdi) -> str:
    """matches satırı -> kontrat durumu. Tabloda started/status_id yok: biten > iptal (FotMob ertelemeyi de cancelled verir; ayrım yok, ertelendi sayılır)
    > başlama saati geçmiş ama bitmemiş (canlı) > planlı."""
    if m.get("finished"):
        return "finished"
    if m.get("cancelled"):
        return "postponed"
    if m.get("match_date") is not None and m["match_date"] <= simdi:
        return "live"
    return "scheduled"


def son_hafta(satirlar: List[Dict[str, Any]], simdi) -> Optional[int]:
    """`hafta=son`: ilk maçı başlamış en son hafta."""
    baslamis = [s["round"] for s in satirlar if s.get("round") and (s.get("finished") or (s.get("match_date") and s["match_date"] <= simdi))]
    return max(baslamis) if baslamis else None


MAC_SURESI_SAAT = 2        # bitiş saati veritabanında yok: başlama + 2 saat (tahmin)


def ozet_olustur(lig: Dict[str, Any], sezon: str, hafta: int, toplam_hafta: int, tum_maclar: List[Dict[str, Any]],
                 hafta_maclari: List[Dict[str, Any]], sonraki: List[Dict[str, Any]], simdi) -> Dict[str, Any]:
    """Kontrat §3 yanıtı. tum_maclar: sezonun maçları (puan durumu için; yalnız bitmişler ve skoru olanlar sayılır, `round`, `ev_gol`, `dep_gol`, `durum`).
    hafta_maclari: bu haftanın maç satırları (mac_karti girdisi + `durum`). sonraki: sonraki haftanın Fixture sözlükleri (`kickoff` UTC datetime ya da None)."""
    from datetime import timedelta
    kartlar = sorted((mac_karti(m) for m in hafta_maclari), key=lambda k: (k["kickoff"], k["home"]["name"]))
    bitisler = [{"durum": m["durum"], "bitis": (m["tarih"] + timedelta(hours=MAC_SURESI_SAAT)) if m["durum"] == "finished" else None} for m in hafta_maclari]
    d = hafta_durumu(bitisler)
    puan_maclari = [{"round": m["round"], "tarih": m["tarih"], "ev_id": m["ev"]["id"], "ev_ad": m["ev"]["name"], "dep_id": m["dep"]["id"],
                     "dep_ad": m["dep"]["name"], "ev_gol": m["ev_gol"], "dep_gol": m["dep_gol"]} for m in tum_maclar if m["durum"] == "finished"]
    satirlar = puan_durumu_satirlari(puan_maclari, hafta)
    takimlar = {m["ev"]["id"]: m["ev"] for m in tum_maclar} | {m["dep"]["id"]: m["dep"] for m in tum_maclar}
    for s in satirlar:
        s["team"] = takimlar.get(s["team"]["id"], s["team"])
    y = {
        "schemaVersion": "1.0", "generatedAt": _tsi(simdi), "league": {**lig, "season": sezon},
        "round": {"number": hafta, "totalRounds": toplam_hafta, "status": d["status"], "matchesTotal": d["matchesTotal"],
                  "matchesFinished": d["matchesFinished"], "lastMatchEndAt": _tsi(d["lastMatchEndAt"]) if d["lastMatchEndAt"] else None},
        "standings": satirlar, "matches": kartlar,
        "nextRound": None if not sonraki else {"number": hafta + 1, "matches": [
            {**f, "kickoff": _tsi(f["kickoff"]) if f.get("kickoff") else None} for f in sorted(sonraki, key=lambda f: (f["kickoff"] is None, f["kickoff"] or simdi))]},
    }
    return y

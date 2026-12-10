"""Canlı maç ekranı için nötr yanıt (saf, testli): kaynak servis (matchforge `/live`) verisinden durum, olaylar, sahadaki oyuncular ve yalnız gerçek istatistikler.

Kaynağın adı ve ham yapısı istemciye hiç çıkmaz. Kaynak bayat "başladı" derse (başlama saati gelmemiş, 4 saati geçmiş) durum `maclar_gun.durumu` ile aynı kuralla düzeltilir."""
from datetime import datetime

from app.services import maclar_gun as mg

# (anahtar, etiket, kaynak alanı, her zaman gösterilir mi): veri varken sayaçlarda 0-0 gerçektir; xG ve net fırsat çoğu ligde kaynakta yoktur (0 = yok)
SATIRLAR = [
    ("xg", "Beklenen gol (xG)", "xg", False),
    ("sut", "Şut", "shots", True),
    ("isabetli_sut", "İsabetli şut", "shots_on_target", True),
    ("net_firsat", "Net gol fırsatı", "big_chances", False),
    ("topla_oynama", "Topla oynama", "possession", False),
    ("korner", "Korner", "corners", True),
    ("faul", "Faul", "fouls", True),
    ("sari_kart", "Sarı kart", "yellow_cards", True),
    ("kirmizi_kart", "Kırmızı kart", "red_cards", False),
]


def _cift(v) -> tuple[float, float] | None:
    if not isinstance(v, dict):
        return None
    e, d = v.get("home"), v.get("away")
    if not isinstance(e, (int, float)) or not isinstance(d, (int, float)):
        return None
    return e, d


def istatistikler(stats: dict) -> tuple[list[dict], str]:
    """(gösterilecek satırlar, veri kalitesi). Şut, xG ve pas sayısının hepsi 0 ise kaynak bu maç için istatistik vermiyordur: bölüm tamamen gizlenir."""
    stats = stats if isinstance(stats, dict) else {}
    deger = {k: _cift(stats.get(k)) for _, _, k, _ in SATIRLAR}
    deger["passes"] = _cift(stats.get("passes"))
    gercek = any(deger.get(k) and any(deger[k]) for k in ("shots", "xg", "passes"))
    if not gercek:
        return [], "sinirli"
    satirlar = []
    for anahtar, etiket, k, her_zaman in SATIRLAR:
        c = deger[k]
        if c is None:
            continue
        if k == "possession" and c == (50, 50) and not any(deger["passes"] or (0, 0)):
            continue                                      # kaynağın veri yokken verdiği varsayılan
        if any(c) or her_zaman:
            satirlar.append({"anahtar": anahtar, "etiket": etiket, "ev": c[0], "dep": c[1]})
    return satirlar, "tam"


GOL_TURLERI = ("gol", "penalti_golu", "kendi_kalesine")


def ilk_yari_skoru(olaylar: list, toplam: tuple) -> list[int] | None:
    """Biten maçın ilk yarı skoru, gol olaylarının yeni skorundan (ilk yarı: dakika <= 45, uzatma dahil). Olaylar maçın tüm golünü açıklamıyorsa
    (küçük liglerde kaynak gol olayı vermeyebilir) ya da skor bilinmiyorsa uydurulmaz: None."""
    goller = [o for o in olaylar if isinstance(o, dict) and o.get("tur") in GOL_TURLERI]
    if len(goller) != sum(toplam):
        return None
    ilk = [o for o in goller if isinstance(o.get("dk"), (int, float)) and o["dk"] <= 45]
    if not ilk:
        return [0, 0]
    skor = ilk[-1].get("skor")
    return [skor[0], skor[1]] if isinstance(skor, list) and len(skor) == 2 else None


def _kickoff(m: dict) -> datetime | None:
    try:
        return datetime.fromisoformat(str(m.get("kickoff")).replace("Z", "+00:00"))
    except ValueError:
        return None


def hazirla(ham: dict, simdi: datetime) -> dict:
    """Kaynak canlı yanıtından istemcinin çizeceği yapı. Bozuk ya da hatalı kaynak yanıtında ValueError."""
    m = (ham or {}).get("match") if isinstance(ham, dict) else None
    if not isinstance(m, dict) or "error" in ham:
        raise ValueError("canlı veri yok")
    durum_ham = m.get("status")
    # durum kararı liste ile aynı kuraldan geçer: bayat "başladı" işareti canlı sayılmaz
    d = mg.durumu({"kickoff": m.get("kickoff"), "started": durum_ham != "upcoming", "finished": durum_ham == "finished"}, simdi)
    if durum_ham == "halftime" and d == "canli":
        d = "devre_arasi"
    dk = m.get("minute") if isinstance(m.get("minute"), (int, float)) else 0
    etiket = {"biten": "MS", "devre_arasi": "D.A.", "yaklasan": mg.saat_tsi(m.get("kickoff"))}.get(d) or (f"{int(dk)}'" if dk > 0 else "CANLI")
    skor = m.get("score") if isinstance(m.get("score"), dict) else {}
    skor_var = d in ("canli", "devre_arasi", "biten")
    cikti = {
        "id": None, "durum": d, "etiket": etiket, "kickoff": m.get("kickoff"), "lig": m.get("league"),
        "ev": {"id": m.get("home_team_id"), "ad": m.get("home_team"), "skor": skor.get("home") if skor_var else None},
        "dep": {"id": m.get("away_team_id"), "ad": m.get("away_team"), "skor": skor.get("away") if skor_var else None},
    }
    if d == "yaklasan":
        return {**cikti, "ilk_yari": None, "veri_kalitesi": "yok", "olaylar": [], "saha": {"ev": {"formasyon": None, "oyuncular": []}, "dep": {"formasyon": None, "oyuncular": []}}, "istatistikler": []}
    satirlar, kalite = istatistikler(ham.get("stats"))
    olaylar = ham.get("zaman_cizgisi") or []
    ilk = ilk_yari_skoru(olaylar, (skor.get("home") or 0, skor.get("away") or 0)) if d == "biten" else None
    return {**cikti, "ilk_yari": ilk, "veri_kalitesi": kalite, "olaylar": ham.get("zaman_cizgisi") or [], "saha": ham.get("saha") or {"ev": {"formasyon": None, "oyuncular": []}, "dep": {"formasyon": None, "oyuncular": []}},
            "istatistikler": satirlar}

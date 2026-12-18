"""Lig tabloları: takım bazında sezon toplamları (gol, xG ve beklenen puan, şut, korner, kart, üst/alt çizgileri, KG).

Kırılımlar (iddaa için en değerli ölçüler):
- `golsuz`: gol atamadığı maç. `ust05`: toplam golü en az 1 olan maç (hiç gol olmayan maç = oynanan - ust05).
- İç/dış saha: `ic_`/`dis_` + oynanan, kg_var, atilan, yenilen, ust15..ust45.
- Son 5 maç: `son5_` + mac, kg_var, atilan, yenilen, ust15..ust45; kornerde `son5_korner_mac`/`son5_korner_toplam`, kartta `son5_kart_mac`/`son5_kart_toplam`
  (iki takımın toplamı; o verinin bulunduğu son 5 maç).
- Korner (maç maç): `korner_ozet` {tum|ic|dis: mac, alinan, verilen}, `korner_dagilimi` {alinan|verilen|toplam: {tum|ic|dis: 5 aralık adedi}}, `korner_ust95_kapsam` {tum|ic|dis: ust, mac}
- Eşikler: `korner_ust95` (iki takımın korneri toplamı 9,5 üstü biten maç; payda korner_mac), `kart_mac` ve `kart_ust25`/`kart_ust35`/`kart_ust45`
  (iki takımın sarı + kırmızısı 2,5 / 3,5 / 4,5 üstü; payda kart_mac).
Son 5 için maçlar tarih sırasıyla verilmelidir (SQL `ORDER BY match_date`).

- İlk yarı (match_events'ten, `iy_` önekli): `iy_mac` (ilk yarı skoru bilinen maç; kapsam), `iy_atilan/iy_yenilen`, `iy_g/iy_b/iy_m/iy_puan` (ilk yarı puan durumu),
  `iy_ust05/iy_ust15/iy_kg_var`; ikinci yarı (maç sonu - ilk yarı): `iy2_atilan/iy2_yenilen/iy2_g/iy2_b/iy2_m/iy2_puan`; `iy_ms` ve `ic_iy_ms`: IY/MS dokuz kombinasyonu
  [IY G/B/M x MS G/B/M] takım gözünden (tüm maçlar / yalnız iç saha: ev sahibi gözünden lig toplamı `ic_iy_ms` toplanarak bulunur). İlk yarı yalnız gol olayları maçın TÜM
  golünü açıklıyorsa sayılır (kaynak küçük liglerde gol olayı vermeyebilir): uydurma yok, kapsam `iy_mac`'tadır.

Skorlar bitmiş maçlardan, istatistikler (match_stats) varsa o maçlardan gelir; istatistiği olmayan maç yalnız skor sayılarına girer.
Yanıttaki `stat_mac` / `xg_mac` takımın kaç maçında o veri bulunduğunu söyler: ön yüz kapsamı düşük ölçüyü göstermez.
Saf fonksiyonlar (veritabanı yok): hesapla() satır listesini alır.
"""
import math
from typing import Any, Dict, List, Optional, Tuple

CIZGILER = (1, 2, 3, 4)          # üst/alt çizgileri: 1.5, 2.5, 3.5, 4.5 (toplam gol > çizgi)


def _poisson(ort: float, maks: int) -> List[float]:
    return [math.exp(-ort) * ort ** k / math.factorial(k) for k in range(maks + 1)]


def beklenen_sonuc(xg_ev: float, xg_dep: float, maks: int = 12) -> Tuple[float, float, float]:
    """İki takımın xG değerlerinden, golleri bağımsız Poisson sayarak (ev galibiyeti, beraberlik, deplasman galibiyeti) olasılıkları."""
    ev, dep = _poisson(max(xg_ev, 0.0), maks), _poisson(max(xg_dep, 0.0), maks)
    pw = sum(ev[i] * dep[j] for i in range(maks + 1) for j in range(maks + 1) if i > j)
    pb = sum(ev[i] * dep[i] for i in range(maks + 1))
    pl = sum(ev[i] * dep[j] for i in range(maks + 1) for j in range(maks + 1) if i < j)
    toplam = pw + pb + pl
    return (pw / toplam, pb / toplam, pl / toplam) if toplam > 0 else (0.0, 1.0, 0.0)


_STAT = ("sut", "isabetli", "korner", "faul", "sari", "kirmizi", "top")


def _gol_sayilari(goller: List[int]) -> List[int]:
    """Gol sayılarının dağılımı: [0 gol, 1 gol, 2 gol, 3 gol, 3'ten fazla] olan maç adedi."""
    return [sum(1 for x in goller if x == 0), sum(1 for x in goller if x == 1), sum(1 for x in goller if x == 2), sum(1 for x in goller if x == 3), sum(1 for x in goller if x > 3)]


# Korner aralıkları: takımın kendi/rakibinin korneri ve maçın toplam korneri için (gol dağılımındaki 0-1-2-3-3+ gibi).
KORNER_TAKIM_ESIKLERI = (3, 5, 7, 9)           # [3 ve altı, 4-5, 6-7, 8-9, 10+]
KORNER_TOPLAM_ESIKLERI = (7, 9, 11, 13)        # [7 ve altı, 8-9, 10-11, 12-13, 14+]


def _korner_araliklari(degerler: List[int], esikler: tuple) -> List[int]:
    """Korner sayılarının aralıklara dağılımı: her aralıktaki maç adedi (5 aralık)."""
    sayac = [0] * (len(esikler) + 1)
    for d in degerler:
        sayac[next((i for i, e in enumerate(esikler) if d <= e), len(esikler))] += 1
    return sayac


def _bos(kimlik: Any, ad: str) -> Dict[str, Any]:
    t: Dict[str, Any] = {"takim_id": kimlik, "takim": ad, "oynanan": 0, "puan": 0, "atilan": 0, "yenilen": 0, "temiz_sayfa": 0, "kg_var": 0, "golsuz": 0, "ust05": 0,
                         "korner_ust95": 0, "kart_mac": 0, "kart_ust25": 0, "kart_ust35": 0, "kart_ust45": 0,
                         "stat_mac": 0, "xg_mac": 0, "korner_mac": 0, "korner_puan": 0, "korner_g": 0, "korner_b": 0, "korner_m": 0, "xg_atilan": 0.0, "xg_yenilen": 0.0, "xp": 0.0}
    for c in CIZGILER:
        t[f"ust{c}5"] = 0
    for k in _STAT:
        t[k] = 0
        t[f"{k}_yenilen"] = 0
    for k in ("iy_mac", "iy_atilan", "iy_yenilen", "iy_g", "iy_b", "iy_m", "iy_puan", "iy_ust05", "iy_ust15", "iy_kg_var", "iy2_atilan", "iy2_yenilen", "iy2_g", "iy2_b", "iy2_m", "iy2_puan"):
        t[k] = 0
    t["iy_ms"] = [0] * 9
    t["ic_iy_ms"] = [0] * 9
    return t


def _sonuc(a: int, b: int) -> int:
    """0: galibiyet, 1: beraberlik, 2: mağlubiyet (a, takımın golü)."""
    return 0 if a > b else 1 if a == b else 2


_PUAN = (3, 1, 0)


def _say(deger: Any) -> Optional[float]:
    return float(deger) if deger is not None else None


def hesapla(maclar: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """maclar: ev_id, ev_ad, dep_id, dep_ad, ev_gol, dep_gol; isteğe bağlı ev_/dep_ xg, sut, isabetli, korner, faul, sari, kirmizi, top."""
    takimlar: Dict[Any, Dict[str, Any]] = {}
    gecmis: Dict[Any, List[Dict[str, Any]]] = {}       # takım başına maç maç (tarih sırasıyla): iç/dış ve son 5 kırılımları buradan
    for m in maclar:
        if m.get("ev_gol") is None or m.get("dep_gol") is None:
            continue
        evg, depg = int(m["ev_gol"]), int(m["dep_gol"])
        toplam = evg + depg
        # İlk yarı: gol olayları maçın TÜM golünü açıklıyorsa ve ilk yarı golleri maç sonunu aşmıyorsa geçerli (aksi halde uydurulmaz)
        iy_ev = iy_dep = None
        if m.get("iy_ev_gol") is not None and m.get("iy_dep_gol") is not None and m.get("gol_olay") is not None and int(m["gol_olay"]) == toplam:
            a_ev, a_dep = int(m["iy_ev_gol"]), int(m["iy_dep_gol"])
            if a_ev <= evg and a_dep <= depg:
                iy_ev, iy_dep = a_ev, a_dep
        yan = (("ev", "dep", evg, depg), ("dep", "ev", depg, evg))
        xg_var = m.get("ev_xg") is not None and m.get("dep_xg") is not None
        pw, pb, pl = beklenen_sonuc(float(m["ev_xg"]), float(m["dep_xg"])) if xg_var else (0.0, 0.0, 0.0)
        istat_var = any(m.get(f"ev_{k}") is not None or m.get(f"dep_{k}") is not None for k in ("sut", "korner", "sari", "faul")) or xg_var
        for taraf, rakip, atilan, yenilen in yan:
            t = takimlar.setdefault(m[f"{taraf}_id"], _bos(m[f"{taraf}_id"], m[f"{taraf}_ad"]))
            t["oynanan"] += 1
            t["atilan"] += atilan
            t["yenilen"] += yenilen
            t["puan"] += 3 if atilan > yenilen else 1 if atilan == yenilen else 0
            if yenilen == 0:
                t["temiz_sayfa"] += 1
            kg = atilan > 0 and yenilen > 0
            if kg:
                t["kg_var"] += 1
            if atilan == 0:
                t["golsuz"] += 1
            kart = [_say(m.get(f"{y}_{k}")) for y in (taraf, rakip) for k in ("sari", "kirmizi")]
            kart_toplam = sum(x or 0 for x in kart) if kart[0] is not None and kart[2] is not None else None
            if kart_toplam is not None:
                t["kart_mac"] += 1
                for esik in (2, 3, 4):
                    if kart_toplam > esik + 0.5:
                        t[f"kart_ust{esik}5"] += 1
            gecmis.setdefault(m[f"{taraf}_id"], []).append({"ic": taraf == "ev", "kg": kg, "atilan": atilan, "yenilen": yenilen, "toplam": toplam, "kart": kart_toplam,
                                                           "korner": (_say(m.get(f"{taraf}_korner")) or 0) + (_say(m.get(f"{rakip}_korner")) or 0) if m.get(f"{taraf}_korner") is not None and m.get(f"{rakip}_korner") is not None else None,
                                                           "korner_alinan": _say(m.get(f"{taraf}_korner")) if m.get(f"{taraf}_korner") is not None and m.get(f"{rakip}_korner") is not None else None,
                                                           "korner_verilen": _say(m.get(f"{rakip}_korner")) if m.get(f"{taraf}_korner") is not None and m.get(f"{rakip}_korner") is not None else None})
            if iy_ev is not None:
                ia, iyy = (iy_ev, iy_dep) if taraf == "ev" else (iy_dep, iy_ev)
                iy_s = _sonuc(ia, iyy)
                t["iy_mac"] += 1
                t["iy_atilan"] += ia
                t["iy_yenilen"] += iyy
                t[("iy_g", "iy_b", "iy_m")[iy_s]] += 1
                t["iy_puan"] += _PUAN[iy_s]
                if ia + iyy > 0:
                    t["iy_ust05"] += 1
                if ia + iyy > 1:
                    t["iy_ust15"] += 1
                if ia > 0 and iyy > 0:
                    t["iy_kg_var"] += 1
                a2, y2 = atilan - ia, yenilen - iyy                    # ikinci yarı = maç sonu - ilk yarı
                s2 = _sonuc(a2, y2)
                t["iy2_atilan"] += a2
                t["iy2_yenilen"] += y2
                t[("iy2_g", "iy2_b", "iy2_m")[s2]] += 1
                t["iy2_puan"] += _PUAN[s2]
                kombin = iy_s * 3 + _sonuc(atilan, yenilen)           # IY G/B/M x MS G/B/M
                t["iy_ms"][kombin] += 1
                if taraf == "ev":
                    t["ic_iy_ms"][kombin] += 1
            if toplam > 0:
                t["ust05"] += 1                       # en az 1 gol olan maç (0 gol = oynanan - ust05)
            for c in CIZGILER:
                if toplam > c:
                    t[f"ust{c}5"] += 1
            if istat_var:
                t["stat_mac"] += 1
                for k in _STAT:
                    t[k] += _say(m.get(f"{taraf}_{k}")) or 0
                    t[f"{k}_yenilen"] += _say(m.get(f"{rakip}_{k}")) or 0
            ka, kr = _say(m.get(f"{taraf}_korner")), _say(m.get(f"{rakip}_korner"))
            if ka is not None and kr is not None:       # korner puanı: rakipten çok korner 3, eşit 1, az 0
                t["korner_mac"] += 1
                if ka + kr > 9.5:
                    t["korner_ust95"] += 1
                if ka > kr:
                    t["korner_g"] += 1; t["korner_puan"] += 3
                elif ka == kr:
                    t["korner_b"] += 1; t["korner_puan"] += 1
                else:
                    t["korner_m"] += 1
            if xg_var:
                t["xg_mac"] += 1
                t["xg_atilan"] += float(m[f"{taraf}_xg"])
                t["xg_yenilen"] += float(m[f"{rakip}_xg"])
                t["xp"] += (3 * pw + pb) if taraf == "ev" else (3 * pl + pb)
    satirlar = list(takimlar.values())
    for t in satirlar:
        g = gecmis.get(t["takim_id"], [])
        for on, liste in (("ic_", [x for x in g if x["ic"]]), ("dis_", [x for x in g if not x["ic"]]), ("son5_", g[-5:])):
            t[f"{on}{'mac' if on == 'son5_' else 'oynanan'}"] = len(liste)
            t[f"{on}kg_var"] = sum(1 for x in liste if x["kg"])
            t[f"{on}atilan"] = sum(x["atilan"] for x in liste)
            t[f"{on}yenilen"] = sum(x["yenilen"] for x in liste)
            t[f"{on}ust05"] = sum(1 for x in liste if x["toplam"] > 0)         # en az 1 gol olan maç (0 gol = oynanan - ust05)
            for c in CIZGILER:
                t[f"{on}ust{c}5"] = sum(1 for x in liste if x["toplam"] > c)
        t["gol_dagilimi"] = {                      # takımın attığı/yediği gol: 0, 1, 2, 3, 3'ten fazla olan maç sayıları (tüm maçlar, evinde, deplasmanda)
            yon: {kapsam: _gol_sayilari([x[yon] for x in liste]) for kapsam, liste in (("tum", g), ("ic", [x for x in g if x["ic"]]), ("dis", [x for x in g if not x["ic"]]))}
            for yon in ("atilan", "yenilen")
        }
        kornerli = [x for x in g if x.get("korner_alinan") is not None]
        kapsamlar = (("tum", kornerli), ("ic", [x for x in kornerli if x["ic"]]), ("dis", [x for x in kornerli if not x["ic"]]))
        t["korner_ozet"] = {k: {"mac": len(l), "alinan": sum(x["korner_alinan"] for x in l), "verilen": sum(x["korner_verilen"] for x in l)} for k, l in kapsamlar}
        t["korner_dagilimi"] = {
            "alinan": {k: _korner_araliklari([x["korner_alinan"] for x in l], KORNER_TAKIM_ESIKLERI) for k, l in kapsamlar},
            "verilen": {k: _korner_araliklari([x["korner_verilen"] for x in l], KORNER_TAKIM_ESIKLERI) for k, l in kapsamlar},
            "toplam": {k: _korner_araliklari([x["korner_alinan"] + x["korner_verilen"] for x in l], KORNER_TOPLAM_ESIKLERI) for k, l in kapsamlar},
        }
        t["korner_ust95_kapsam"] = {k: {"ust": sum(1 for x in l if x["korner_alinan"] + x["korner_verilen"] > 9.5), "mac": len(l)} for k, l in kapsamlar}
        for olcu in ("korner", "kart"):
            son = [x[olcu] for x in g if x[olcu] is not None][-5:]
            t[f"son5_{olcu}_mac"], t[f"son5_{olcu}_toplam"] = len(son), round(sum(son), 1)
    for t in satirlar:
        for k in ("xg_atilan", "xg_yenilen", "xp"):
            t[k] = round(t[k], 2)
        for k in _STAT:
            t[k] = round(t[k], 1)
            t[f"{k}_yenilen"] = round(t[f"{k}_yenilen"], 1)
    satirlar.sort(key=lambda t: (-t["puan"], -(t["atilan"] - t["yenilen"]), -t["atilan"], t["takim"]))
    return satirlar

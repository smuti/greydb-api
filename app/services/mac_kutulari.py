"""Maç Odası kutuları (saf, testli): her kutu bir üretici fonksiyon; uç (`/api/maclar/{id}/oda`) hepsini tek listede döner.
Yeni kutu = buraya yeni bir üretici + uçta listeye ekleme; yeni uç AÇILMAZ. Veri yoksa üretici None döner ve kutu listeye girmez.

Kutu türleri:
  gorus: Skorjin görüşü + sonuç dağılımı (okuma modeli, "Beklenen gol" sayısı hariç; o gol kutusunda)
  gol:   Beklenen gol, ligde gol atma/yeme sırası (genel + ev için iç saha / deplasman için dış saha) ve toplam gol dağılımı
"""
from typing import Any

ETIKETLER = ["0 gol", "1 gol", "2 gol", "3 gol", "3'ten fazla"]


def gorus_kutusu(okuma: dict | None) -> tuple[dict | None, str | None]:
    """(görüş kutusu, "Beklenen gol" değeri). Okuma yoksa (None, None). Beklenen gol sayısı gol kutusuna taşınır."""
    if not okuma:
        return None, None
    beklenen = next((s["deger"] for s in okuma.get("sayilar", []) if s.get("etiket") == "Beklenen gol"), None)
    kutu = {**okuma, "tur": "gorus", "sayilar": [s for s in okuma.get("sayilar", []) if s.get("etiket") != "Beklenen gol"]}
    return kutu, beklenen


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


def _takim_ozeti(tablo: list[dict], takim: dict, ev_mi: bool) -> dict:
    ic_dis = "ic_" if ev_mi else "dis_"
    ad_saha = "iç saha" if ev_mi else "dış saha"

    def alan_ozeti(alan: str, kucuk_iyi: bool) -> dict:
        genel = _siralama(tablo, takim, alan, kucuk_iyi) or {}
        saha = _siralama(tablo, takim, alan, kucuk_iyi, ic_dis)
        return {**genel, "saha": {"ad": ad_saha, "sira": saha["sira"], "ort": saha["ort"]} if saha else None}

    g = [takim["oynanan"] - takim["ust05"], takim["ust05"] - takim["ust15"], takim["ust15"] - takim["ust25"], takim["ust25"] - takim["ust35"], takim["ust35"]]
    return {
        "id": takim["takim_id"], "ad": takim["takim"], "mac": takim["oynanan"],
        "gol_atma": alan_ozeti("atilan", False),       # 1 = ligde en çok gol atan
        "gol_yeme": alan_ozeti("yenilen", True),       # 1 = ligde en az gol yiyen
        "dagilim": [{"etiket": e, "adet": a} for e, a in zip(ETIKETLER, g)],
    }


def gol_kutusu(tablo: list[dict], ev_id: int, dep_id: int, beklenen: str | None, lig_ad: str | None) -> dict | None:
    """Beklenen gol kutusu. Takımlardan biri tabloda yoksa, hiç maç oynamadıysa ya da tabloda `ust05` yoksa (eski sunucu) None."""
    if not tablo:
        return None
    by: dict[Any, dict] = {t["takim_id"]: t for t in tablo}
    ev, dep = by.get(ev_id), by.get(dep_id)
    if not ev or not dep or ev.get("oynanan", 0) <= 0 or dep.get("oynanan", 0) <= 0:
        return None
    if "ust05" not in ev or "ust05" not in dep:
        return None
    return {"tur": "gol", "baslik": "Beklenen gol", "beklenen": beklenen, "lig_ad": lig_ad, "takimlar": [_takim_ozeti(tablo, ev, True), _takim_ozeti(tablo, dep, False)]}

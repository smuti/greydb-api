"""Maç Odası ısıtması: yaklaşan maçların Skorjin okuması, formu ve tabloları önceden hesaplanır; kullanıcı soğuk maçı ilk açtığında beklemez.
Skorjin'in soğuk hesabı 5-9 sn sürer, greydb ise 3 sn sonra vazgeçip görüşsüz döner. Zamanlayıcı (app/services/zamanlayici.py) her yarım saatte çalıştırır."""
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Dict, List

from app.services.db import execute_query

log = logging.getLogger("oda_isitma")

UFUK_SAAT = 48
ES_ZAMANLI = 3                  # Skorjin ve veritabanı aynı anda en çok bu kadar maç hesaplasın
TAZE_SN = 3 * 3600              # okuma ve form bundan tazeyse atlanır (önbellek ömrü 6 saat: yaklaşan maçta hiç dolmaz)
GOVDE_TAZE_SN = 2 * 3600        # tam yanıt bundan eskiyse (ya da düşmüşse) yenilenir: bayat sunma tek başına yetmez, hiç istenmeyen maç da hazır kalsın
EN_COK_SN = 900                 # bir koşu bu süreyi aşarsa kalan maçlar bir sonrakine kalır

_ADAY_SQL = """
SELECT fotmob_match_id FROM greydb.match_prematch
WHERE kickoff > now() AND kickoff < now() + make_interval(hours => :saat)
ORDER BY kickoff
"""


def aday_idleri(saat: int) -> List[int]:
    return [int(r["fotmob_match_id"]) for r in execute_query(_ADAY_SQL, {"saat": saat})]


def _taze_mi(mr, mac_id: int) -> bool:
    simdi = time.monotonic()
    kaynaklar = all((v := mr._onbellek.get((k, mac_id))) is not None and simdi - v[0] < TAZE_SN for k in ("okuma", "form"))
    govde = mr._onbellek.get(("oda", mac_id))
    return kaynaklar and govde is not None and simdi - govde[0] < GOVDE_TAZE_SN


def isit(ufuk_saat: int = UFUK_SAAT, es_zamanli: int = ES_ZAMANLI, en_cok_sn: float = EN_COK_SN,
         idler: Callable[[int], List[int]] = aday_idleri) -> Dict[str, int]:
    """Ufuktaki maçlardan okuması ya da formu taze olmayanları hesaplatır. Bir maçın hatası diğerlerini durdurmaz."""
    from app.routers import maclar as mr
    adaylar = idler(ufuk_saat)
    bekleyen = [i for i in adaylar if not _taze_mi(mr, i)]
    son = time.monotonic() + en_cok_sn
    isitilan = 0

    def calis(mac_id: int) -> bool:
        if time.monotonic() >= son:
            return False
        try:
            mr._isit_calistir(mac_id)
        except Exception:  # noqa: BLE001
            log.exception("oda ısıtma hatası: %s", mac_id)
        return True

    with ThreadPoolExecutor(max_workers=es_zamanli) as havuz:
        isitilan = sum(1 for yapildi in havuz.map(calis, bekleyen) if yapildi)
    return {"aday": len(adaylar), "isitilan": isitilan, "taze": len(adaylar) - len(bekleyen)}

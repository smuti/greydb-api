"""Saklanmadan önce maç verisinden hiçbir kodun okumadığı bölümleri çıkarır (veritabanı diski sınırlı). Girdiyi değiştirmez."""

ATILAN_UST = ("appFallback", "seo", "nav")
ATILAN_OLAY = ("reactKey", "profileUrl", "shotmapEvent")


def kirp_ham(ham):
    return {k: v for k, v in ham.items() if k not in ATILAN_UST}


def kirp_olay(olay):
    return {k: v for k, v in olay.items() if k not in ATILAN_OLAY}

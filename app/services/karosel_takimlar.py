"""Süper Lig takım adları (karosel kontratı: görselde yazan ad). Anahtar FotMob takım kimliği; veritabanındaki `short_name` adın ilk üç harfi olduğu için kullanılmaz.
Yeni sezonda takım değişirse buraya eklenir; sözlükte olmayan takım veritabanındaki adıyla gelir."""
from typing import Optional, Tuple

LIG_ADI = "Trendyol Süper Lig"

# FotMob takım kimliği -> (tam ad, kısa ad ≤ 14)
SUPER_LIG = {
    1569: ("Kocaelispor", "Kocaelispor"),
    1925: ("Göztepe", "Göztepe"),
    1933: ("Başakşehir", "Başakşehir"),
    2166: ("Çaykur Rizespor", "Rizespor"),
    4081: ("Gaziantep FK", "Gaziantep"),
    4678: ("Alanyaspor", "Alanyaspor"),
    4681: ("Eyüpspor", "Eyüpspor"),
    4685: ("Kasımpaşa", "Kasımpaşa"),
    7800: ("Gençlerbirliği", "Gençlerbirliği"),
    8622: ("Konyaspor", "Konyaspor"),
    8637: ("Galatasaray", "Galatasaray"),
    8695: ("Fenerbahçe", "Fenerbahçe"),
    9750: ("Samsunspor", "Samsunspor"),
    9752: ("Trabzonspor", "Trabzonspor"),
    10188: ("Beşiktaş", "Beşiktaş"),
    96498: ("Amed Sportif", "Amed"),
    281467: ("Erzurumspor FK", "Erzurumspor"),
    357274: ("Çorum FK", "Çorum FK"),
}


def takim_adlari(fotmob_id: int, veritabani_adi: str, veritabani_kisa: Optional[str]) -> Tuple[str, str]:
    """(tam ad, kısa ad). Sözlükte yoksa veritabanı adı; kısa ad adın kendisi (14'ten uzunsa kırpılır)."""
    if int(fotmob_id) in SUPER_LIG:
        return SUPER_LIG[int(fotmob_id)]
    return veritabani_adi, veritabani_adi if len(veritabani_adi) <= 14 else veritabani_adi[:14].rstrip()

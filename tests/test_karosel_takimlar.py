"""Süper Lig takım adı sözlüğü: tam ad + kısa ad (≤ 14 karakter, Türkçe karakterli); bilinmeyen takım için güvenli yedek."""
from app.services.karosel_takimlar import LIG_ADI, takim_adlari

SUPER_LIG_2026_27 = {1569, 1925, 1933, 2166, 4081, 4678, 4681, 4685, 7800, 8622, 8637, 8695, 9750, 9752, 10188, 96498, 281467, 357274}


def test_on_sekiz_takimin_hepsi_sozlukte_ve_kisa_ad_14u_gecmez():
    for fid in SUPER_LIG_2026_27:
        ad, kisa = takim_adlari(fid, "veritabani adi", "ver")
        assert ad != "veritabani adi", fid
        assert 1 <= len(kisa) <= 14, (fid, kisa)


def test_kontrat_ornekleri_ve_turkce_karakterler():
    assert takim_adlari(281467, "x", None) == ("Erzurumspor FK", "Erzurumspor")
    assert takim_adlari(2166, "Rizespor", "Riz") == ("Çaykur Rizespor", "Rizespor")
    assert takim_adlari(7800, "x", None)[0] == "Gençlerbirliği"
    assert takim_adlari(1933, "x", None)[1] == "Başakşehir"
    assert takim_adlari(4681, "x", None)[0] == "Eyüpspor"


def test_bilinmeyen_takim_veritabani_adi_uc_harfli_short_name_kullanilmaz():
    assert takim_adlari(99999, "Yeni Takım SK", "Yen") == ("Yeni Takım SK", "Yeni Takım SK")
    ad, kisa = takim_adlari(99999, "Çok Uzun Bir Kulüp Adı Spor Kulübü", "Çok")
    assert ad == "Çok Uzun Bir Kulüp Adı Spor Kulübü" and len(kisa) <= 14


def test_lig_adi_kontrattaki_gibi():
    assert LIG_ADI == "Trendyol Süper Lig"

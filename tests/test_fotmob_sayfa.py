"""FotMob maç ayrıntısı sayfadan (2026-11-30: /api/data/* imzalı x-mas başlığı istiyor, başlıksız 401)."""
import json

import httpx

from app.services import fotmob_sayfa as fs


def sayfa(pp):
    return f'<html><script id="__NEXT_DATA__" type="application/json" crossorigin="anonymous">{json.dumps({"props": {"pageProps": pp}})}</script></html>'


def test_sayfadaki_mac_ayrintisi_api_bicimiyle():
    pp = {"general": {"matchId": 5}, "header": {"status": {"finished": True}}, "content": {"stats": {}}}
    assert fs.ayikla(sayfa(pp)) == pp
    assert fs.ayikla("<html></html>") is None and fs.ayikla(sayfa({"fallback": {}})) is None and fs.ayikla(None) is None


def test_adres_onbellegi_atlar():
    assert fs.mac_adresi(5904819, 1700000000.7) == "https://www.fotmob.com/match/5904819?t=1700000000"


def test_istek_basarisizsa_none(monkeypatch):
    monkeypatch.setattr(fs.httpx, "get", lambda *a, **k: httpx.Response(404, text="yok"))
    assert fs.mac_detayi(1) is None
    monkeypatch.setattr(fs.httpx, "get", lambda *a, **k: httpx.Response(200, text=sayfa({"general": {"matchId": 1}})))
    assert fs.mac_detayi(1) == {"general": {"matchId": 1}}

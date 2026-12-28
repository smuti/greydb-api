"""Maç kaydı kırpılarak saklanır: hiçbir kodun okumadığı bölümler veritabanına yazılmaz; playerStats ve öbür bölümler aynen kalır (ağ ve veri tabanı yok)."""
import json

from app.services import match_saver as MS

HAM = {"general": {"matchId": "5"}, "header": {"teams": [{"score": 1}, {"score": 0}]}, "content": {"playerStats": {"9": {}}, "matchFacts": {"a": 1}},
       "appFallback": {"x": 1}, "seo": {"x": 1}, "nav": ["x"]}
KALAN = {k: HAM[k] for k in ("general", "header", "content")}
OLAY = {"type": "Card", "isHome": True, "time": 5, "card": "Yellow", "reactKey": "k", "profileUrl": "u", "shotmapEvent": {"x": 1}}
KALAN_OLAY = {"type": "Card", "isHome": True, "time": 5, "card": "Yellow"}


def test_mac_kirpilarak_yazilir(monkeypatch):
    yazilan = []
    monkeypatch.setattr(MS, "execute_query", lambda *a, **k: [{"id": 1}])
    monkeypatch.setattr(MS, "execute_insert", lambda q, p=None: yazilan.append(json.loads(p["raw_match_details"])))
    ham = json.loads(json.dumps(HAM))
    MS.save_match(ham, 1, 2, 3)
    assert yazilan == [KALAN]
    assert ham == HAM                                   # çağıranın verisi değişmez: öbür kaydediciler aynısını okur


def test_olay_kirpilarak_yazilir(monkeypatch):
    yazilan = []
    monkeypatch.setattr(MS, "execute_query", lambda *a, **k: [{"cnt": 0}])
    monkeypatch.setattr(MS, "execute_insert", lambda q, p=None: yazilan.append(json.loads(p["event_data"])) if p and "event_data" in p else None)
    MS.save_match_events(1, {"content": {"matchFacts": {"events": {"events": [dict(OLAY)]}}}}, 1, 2)
    assert yazilan == [KALAN_OLAY]

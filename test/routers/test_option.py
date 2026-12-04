import time
import threading
import asyncio
from unittest.mock import Mock

from fastapi.testclient import TestClient

from main import app
from option_cron_job import FinanceAPIThread
from routers import option

client = TestClient(app)


def test_cron_option_valuation_without_external_data(monkeypatch):
    valuation = Mock(return_value=(None, None, None, []))
    monkeypatch.setattr(option.option, "options_chain_quotes_valuation", valuation)

    result = FinanceAPIThread._FinanceAPIThread__get_option_valuation(
        "WFC", "", "yahoo", True, "90"
    )

    assert result == {
        "symbol": "WFC",
        "stockPrice": None,
        "stockExtraInfo": None,
        "EWMA_historicalVolatility": None,
        "contracts": [],
    }
    valuation.assert_called_once_with(
        "WFC", 0, 90, 10, 0.1, 3, 21, 0.94, True, None, None, "yahoo", True, 100000
    )


def test_options_chain_quotes():
    response = client.get("/option/quote?symbol=INTC")
    assert response.status_code == 200
    print(response.json())


def test_options_chain_quotes_valuation():
    # "/option/quote-valuation?symbol=T&ewma_his_vol_lambda=0.94&only_otm=false&specific_contract=call_2022-04-08_24"
    response = client.get("/option/quote-valuation?symbol=WFC&ewma_his_vol_lambda=0.94&only_otm=true&"
                          "calc_kelly_iv=true&iteration=100000")
    assert response.status_code == 200
    output = response.json()
    print(output)
    assert len(output["contracts"]) > 0
    assert len(output["contracts"][0]['calls']) > 0 or len(output["contracts"][0]['puts']) > 0


def test_ws_options_chain_quotes_valuation():
    with client.websocket_connect("/ws/option/quote-valuation?symbol=T&with_heartbeat=false") as websocket:
        output = websocket.receive_json()
        assert output is not None
        assert len(output["contracts"]) > 0
        print(output)


def test_get_option_pcr():
    response = client.get("/option/get-option-pcr?symbol=INTC&range_days=365")
    assert response.status_code == 200
    print(response.json())

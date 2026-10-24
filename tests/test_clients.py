from unittest.mock import MagicMock
from risk_monitor.clients.jupiter import classify, JupiterClient, VERIFIED_NO_ROUTE_CODES
from risk_monitor.models import QuoteStatus


def test_found():
    assert classify(200, '{"outAmount":"10"}').status == QuoteStatus.FOUND


def test_verified_no_routes_found_rule():
    assert VERIFIED_NO_ROUTE_CODES == frozenset({(400, 'errorCode', 'NO_ROUTES_FOUND')})
    real_no_route_body = '{"error":"No routes found","errorCode":"NO_ROUTES_FOUND"}'
    q = classify(400, real_no_route_body)
    assert q.status == QuoteStatus.ROUTE_LOSS
    assert q.status == QuoteStatus.NO_ROUTE
    assert q.out_amount is None
    assert q.raw == real_no_route_body

    # Other statuses, fields, or unverified codes remain SOURCE_ERROR
    assert classify(404, real_no_route_body).status == QuoteStatus.SOURCE_ERROR
    assert classify(400, '{"error":"NO_ROUTES_FOUND"}').status == QuoteStatus.SOURCE_ERROR
    assert classify(400, '{"errorCode":"ANYTHING"}').status == QuoteStatus.SOURCE_ERROR
    assert classify(400, '{"errorCode":"COULD_NOT_FIND_ANY_ROUTE"}').status == QuoteStatus.SOURCE_ERROR
    assert classify(400, '{"error":"COULD_NOT_FIND_ANY_ROUTE"}').status == QuoteStatus.SOURCE_ERROR


def test_verified_error():
    assert classify(400, '{"errorCode":"EXAMPLE"}', {'EXAMPLE'}).status == QuoteStatus.ROUTE_LOSS
    assert classify(400, '{"error":"EXAMPLE"}', {'EXAMPLE'}).status == QuoteStatus.ROUTE_LOSS


def test_uncertain_errors():
    for code, body in [(429, '{}'), (500, 'bad'), (200, '[]'), (200, '{"outAmount":"0"}')]:
        assert classify(code, body).status == QuoteStatus.SOURCE_ERROR


def test_exact_in_validation():
    valid_body = (
        '{"inputMint":"mint_in","outputMint":"mint_out","inAmount":"1000","outAmount":"2000"}'
    )
    # Matching expectations
    q = classify(
        200,
        valid_body,
        expected_input_mint="mint_in",
        expected_output_mint="mint_out",
        expected_in_amount=1000,
    )
    assert q.status == QuoteStatus.FOUND
    assert q.out_amount == 2000

    # Input mint mismatch
    q_in_mismatch = classify(
        200,
        valid_body,
        expected_input_mint="wrong_in",
        expected_output_mint="mint_out",
        expected_in_amount=1000,
    )
    assert q_in_mismatch.status == QuoteStatus.SOURCE_ERROR
    assert q_in_mismatch.error == "INPUT_MINT_MISMATCH"

    # Output mint mismatch
    q_out_mismatch = classify(
        200,
        valid_body,
        expected_input_mint="mint_in",
        expected_output_mint="wrong_out",
        expected_in_amount=1000,
    )
    assert q_out_mismatch.status == QuoteStatus.SOURCE_ERROR
    assert q_out_mismatch.error == "OUTPUT_MINT_MISMATCH"

    # In amount mismatch
    q_amt_mismatch = classify(
        200,
        valid_body,
        expected_input_mint="mint_in",
        expected_output_mint="mint_out",
        expected_in_amount=999,
    )
    assert q_amt_mismatch.status == QuoteStatus.SOURCE_ERROR
    assert q_amt_mismatch.error == "IN_AMOUNT_MISMATCH"


def test_amounts_must_be_positive_ascii_decimals():
    # Non-ascii decimal characters or non-integer amounts
    for bad_out in ['"-10"', '"10.5"', '"０10"', '"abc"', '10', 'null']:
        body = f'{{"outAmount":{bad_out}}}'
        assert classify(200, body).status == QuoteStatus.SOURCE_ERROR


def test_jupiter_client_keyless_and_headers():
    mock_http = MagicMock()
    mock_response = MagicMock(
        status_code=200,
        text='{"inputMint":"in","outputMint":"out","inAmount":"100","outAmount":"200"}',
    )
    mock_http.get.return_value = mock_response

    # Keyless client: no x-api-key header sent
    client_keyless = JupiterClient(mock_http, api_key=None, min_interval=0.0)
    client_keyless.quote("in", "out", 100)
    args, kwargs = mock_http.get.call_args
    assert "x-api-key" not in kwargs["headers"]
    assert kwargs["params"] == {"inputMint": "in", "outputMint": "out", "amount": "100"}

    # Client with api key: sends header
    client_keyed = JupiterClient(mock_http, api_key="secret-key", min_interval=0.0)
    client_keyed.quote("in", "out", 100)
    args, kwargs = mock_http.get.call_args
    assert kwargs["headers"].get("x-api-key") == "secret-key"


def test_jupiter_client_rate_limiter_and_timing_no_real_sleep():
    mock_http = MagicMock()
    mock_http.get.return_value = MagicMock(
        status_code=200,
        text='{"inputMint":"in","outputMint":"out","inAmount":"100","outAmount":"200"}',
    )

    current_time = 1000.0

    def fake_monotonic():
        return current_time

    def fake_sleep(seconds):
        nonlocal current_time
        current_time += seconds

    client = JupiterClient(
        mock_http,
        min_interval=2.5,
        time_func=fake_monotonic,
        sleep_func=fake_sleep,
    )

    # First request: no wait
    client.quote("in", "out", 100)
    assert client.last_limiter_wait == 0.0

    # Advance time only by 1.0s (less than min_interval of 2.5s)
    current_time += 1.0

    # Second request: must wait 1.5s
    client.quote("in", "out", 100)
    assert client.last_limiter_wait == 1.5


def test_jupiter_client_429_retry_after():
    mock_http = MagicMock()
    mock_http.get.return_value = MagicMock(
        status_code=429,
        text='{"message":"Rate limit exceeded"}',
        headers={"Retry-After": "5"},
    )

    current_time = 1000.0

    def fake_monotonic():
        return current_time

    def fake_sleep(seconds):
        nonlocal current_time
        current_time += seconds

    client = JupiterClient(
        mock_http,
        min_interval=1.0,
        time_func=fake_monotonic,
        sleep_func=fake_sleep,
    )

    q = client.quote("in", "out", 100)
    assert q.status == QuoteStatus.SOURCE_ERROR
    assert q.error == "HTTP_429"
    # retry_after_until must be 1005.0
    assert client.retry_after_until == 1005.0

    # Next request attempted at 1001.0 should wait 4.0s
    current_time = 1001.0
    mock_http.get.return_value = MagicMock(
        status_code=200,
        text='{"inputMint":"in","outputMint":"out","inAmount":"100","outAmount":"200"}',
        headers={},
    )
    client.quote("in", "out", 100)
    assert client.last_limiter_wait == 4.0


def test_classify_real_fixture():
    import json
    from pathlib import Path

    fixture_path = Path(__file__).parent / "fixtures" / "jupiter_quote_real.json"
    data = json.loads(fixture_path.read_text())
    resp_text = json.dumps(data["response"])

    q = classify(
        200,
        resp_text,
        expected_input_mint=data["params"]["inputMint"],
        expected_output_mint=data["params"]["outputMint"],
        expected_in_amount=int(data["params"]["amount"]),
    )
    assert q.status == QuoteStatus.FOUND
    assert q.out_amount == int(data["response"]["outAmount"])
    assert q.out_amount > 0


def test_classify_real_fixture_2():
    import json
    from pathlib import Path

    fixture_path = Path(__file__).parent / "fixtures" / "jupiter_quote_real_2.json"
    raw_text = fixture_path.read_text()
    data = json.loads(raw_text)

    # Verify fixture specific properties as requested
    assert data["priceImpactPct"] == "0"
    assert data["platformFee"] is None
    assert data["longtailMarketQuoteReport"] is None
    assert data["routePlan"][0]["bps"] is None

    # Call classify with the expected parameters
    q = classify(
        200,
        raw_text,
        expected_input_mint="So11111111111111111111111111111111111111112",
        expected_output_mint="EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
        expected_in_amount=10000000,
    )
    assert q.status == QuoteStatus.FOUND
    assert q.out_amount == 1039711
    assert q.error is None


def test_jupiter_client_dexes_and_direct_routes():
    mock_http = MagicMock()
    mock_response = MagicMock(
        status_code=200,
        text='{"inputMint":"So111","outputMint":"EPjFW","inAmount":"1000","outAmount":"2000"}',
    )
    mock_http.get.return_value = mock_response

    client = JupiterClient(http=mock_http, min_interval=0.0)

    # 1. Quote with dexes list and only_direct_routes=True
    client.quote("So111", "EPjFW", 1000, dexes=["Raydium CPMM", "Whirlpool"], only_direct_routes=True)
    called_params = mock_http.get.call_args[1]["params"]
    assert called_params["dexes"] == "Raydium CPMM,Whirlpool"
    assert called_params["onlyDirectRoutes"] == "true"
    assert called_params["inputMint"] == "So111"
    assert called_params["outputMint"] == "EPjFW"
    assert called_params["amount"] == "1000"

    # 2. Quote with dexes string and only_direct_routes=False
    client.quote("So111", "EPjFW", 1000, dexes="Raydium CPMM", only_direct_routes=False)
    called_params2 = mock_http.get.call_args[1]["params"]
    assert called_params2["dexes"] == "Raydium CPMM"
    assert "onlyDirectRoutes" not in called_params2

    # 3. quote_many passes dexes and direct routes correctly
    client.quote_many([
        ("So111", "EPjFW", 1000, ["Raydium CPMM"], True),
    ])
    called_params3 = mock_http.get.call_args[1]["params"]
    assert called_params3["dexes"] == "Raydium CPMM"
    assert called_params3["onlyDirectRoutes"] == "true"


from app import coingecko


def test_market_fields_are_normalized_without_fabricating_values():
    row = coingecko._normalize_market({
        "id": "bitcoin", "symbol": "btc", "name": "Bitcoin", "current_price": 61000,
        "market_cap": 1_200_000, "market_cap_rank": 1, "total_volume": 45000,
        "price_change_percentage_24h": 2.5, "price_change_percentage_7d_in_currency": -1.2,
        "price_change_percentage_30d_in_currency": 9.0,
    })
    assert row["current_price"] == 61000
    assert row["market_cap_rank"] == 1
    assert row["price_change_percentage_7d"] == -1.2
    assert row["last_updated"] is None


def test_coin_id_validation_rejects_path_injection():
    try:
        coingecko.validate_coin_id("bitcoin/../../settings")
    except coingecko.CoinGeckoError as error:
        assert error.status_code == 400
    else:
        raise AssertionError("Invalid coin ID was accepted")



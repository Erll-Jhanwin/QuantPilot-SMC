import httpx
import pandas as pd

BASE_URL = "https://open-api.bingx.com"

async def fetch_klines(symbol: str, interval: str = "15m", limit: int = 300) -> pd.DataFrame:
    url = f"{BASE_URL}/openApi/swap/v3/quote/klines"
    async with httpx.AsyncClient(timeout=15) as client:
        response = await client.get(url, params={"symbol": symbol, "interval": interval, "limit": limit}, headers={"X-SOURCE-KEY":"BX-AI-SKILL"})
        response.raise_for_status()
        payload = response.json()
    if payload.get("code") not in (0, "0", None):
        raise RuntimeError(f"BingX API error {payload.get('code')}: {payload.get('msg', payload)}")
    rows = payload.get("data", [])
    if not rows:
        raise RuntimeError(f"No candle data returned for {symbol}")
    if isinstance(rows[0], dict):
        df = pd.DataFrame(rows)
        aliases = {"open":"open", "high":"high", "low":"low", "close":"close", "volume":"volume", "time":"time", "timestamp":"time"}
        df = df.rename(columns={k:v for k,v in aliases.items() if k in df.columns})
    else:
        df = pd.DataFrame(rows)
        if df.shape[1] < 6:
            raise RuntimeError("Unexpected BingX candle response format")
        df = df.iloc[:, :6]
        df.columns = ["time", "open", "high", "low", "close", "volume"]
    for col in ["open", "high", "low", "close", "volume"]:
        if col not in df.columns: raise RuntimeError(f"Missing candle field: {col}")
        df[col] = pd.to_numeric(df[col], errors="coerce")
    if "time" in df.columns: df["time"] = pd.to_numeric(df["time"], errors="coerce")
    else: df["time"] = range(len(df))
    df = df.dropna(subset=["open","high","low","close","volume"]).sort_values("time").drop_duplicates("time")
    return df.reset_index(drop=True)

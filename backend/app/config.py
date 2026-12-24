from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field, SecretStr, model_validator

_ENV_FILE = Path(__file__).resolve().parent.parent / ".env"

class Settings(BaseSettings):
    app_env: str = "development"
    starting_balance: float = Field(100.0, gt=0)
    risk_per_trade: float = Field(0.01, gt=0, le=0.02)
    max_open_positions: int = Field(5, ge=1, le=5)
    daily_loss_limit: float = Field(0.02, gt=0, le=0.02)
    leverage: float = Field(5.0, ge=1, le=5)
    timeframe: str = "5m"
    poll_seconds: int = 15
    taker_fee_rate: float = 0.0005
    sl_atr_multiplier: float = 1.2
    risk_reward: float = 3.0
    database_url: str = "sqlite:///./quantpilot.db"
    trading_mode: str = "PAPER"  # PAPER or VST; live trading is deliberately unsupported
    enable_vst_orders: bool = False
    max_trades_per_day: int = Field(10, ge=1, le=10)
    min_signal_score: int = Field(75, ge=60, le=100)
    bingx_api_key: SecretStr = SecretStr("")
    bingx_secret_key: SecretStr = SecretStr("")
    bingx_live_api_key: SecretStr = SecretStr("")
    bingx_live_secret_key: SecretStr = SecretStr("")
    enable_live_trading: bool = False
    coingecko_api_key: SecretStr = SecretStr("")
    admin_username: SecretStr = SecretStr("")
    admin_password: SecretStr = SecretStr("")
    cors_origins: str = "http://localhost:5173,http://127.0.0.1:5173"
    model_config = SettingsConfigDict(env_file=(_ENV_FILE, ".env"), extra="ignore")

    @model_validator(mode="after")
    def validate_bingx_credential_pairs(self):
        pairs = (
            ("BINGX_API_KEY", self.bingx_api_key),
            ("BINGX_SECRET_KEY", self.bingx_secret_key),
            ("BINGX_LIVE_API_KEY", self.bingx_live_api_key),
            ("BINGX_LIVE_SECRET_KEY", self.bingx_live_secret_key),
        )
        for key_name, secret_name in (("BINGX_API_KEY", "BINGX_SECRET_KEY"), ("BINGX_LIVE_API_KEY", "BINGX_LIVE_SECRET_KEY")):
            values = {name: value.get_secret_value().strip() for name, value in pairs}
            if bool(values[key_name]) != bool(values[secret_name]):
                raise ValueError(f"{key_name} and {secret_name} must be configured together")
        return self

    @property
    def parsed_cors_origins(self) -> list[str]:
        origins = [o.strip().rstrip("/") for o in self.cors_origins.split(",") if o.strip()]
        return origins or ["http://localhost:5173", "http://127.0.0.1:5173"]

settings = Settings()
# Supported BingX USDT-M perpetual markets (20 total).
SYMBOLS = [
    "BTC-USDT", "ETH-USDT", "SOL-USDT", "XRP-USDT", "BNB-USDT",
    "DOGE-USDT", "ADA-USDT", "AVAX-USDT", "LINK-USDT", "DOT-USDT",
    "LTC-USDT", "BCH-USDT", "TRX-USDT", "SUI-USDT",
    "APT-USDT", "NEAR-USDT", "ARB-USDT", "OP-USDT", "ATOM-USDT", "FIL-USDT",
]
MAX_SYMBOLS = 20
assert len(SYMBOLS) <= MAX_SYMBOLS

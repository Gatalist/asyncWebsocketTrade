from decimal import Decimal
import time

from base import BaseWebSocket, ColorText
from logger import get_logger

logging  = get_logger(__name__)

class BinanceWebSocket(BaseWebSocket):
    endpoint = {
        True: {
            True: "wss://stream.binancefuture.com/stream",
            False: "wss://fstream.binance.com/stream"
        },
        False: {
            True: "wss://testnet.binance.vision/stream",
            False: "wss://stream.binance.com:9443/stream",
        }
    }

    def __init__(self, klines_cache: dict, eapi: dict, futures: bool, testnet: bool, database = None, api_version: int = 3):
        super().__init__(
            ws_url=self.endpoint[futures][testnet],
            eapi=eapi,
            klines_cache=klines_cache,
            database=database
        )

        self.futures = futures
        self.testnet = testnet
        self.ping_interval = 120  # 120s
        self.last_ping: time = time.time()
        self.created_time: time = time.time()

        self.base_interval = "1m"
        self.allowed_intervals = [
            "1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", "3d", "1w", "1M"
        ]

        self.payload_ping = {"id": 2, "method": "LIST_SUBSCRIPTIONS"}

    @staticmethod
    def replace_interval(interval: str):
        _interval = interval.replace(" ", "")
        return _interval.lower()

    async def payload_subscribe_klines(self, symbol: str, interval: str) -> dict:
        _interval = self.replace_interval(interval) if interval else self.base_interval
        return {
            "method": "SUBSCRIBE",
            "params": [f"{symbol.lower()}@kline_{_interval}"],
            "id": 1
        }

    async def read_message(self, message: dict) -> dict:
        if "data" in message:
            data = message["data"]
            symbol = data["s"]
            kline = data["k"]
            await self.check_update_kline(kline=kline, symbol=symbol)

    async def check_update_kline(self, kline: dict, symbol: str):
        """
        Check if the received message a new kline
        """
        print()
        print(kline['x'])
        print()
        if kline['x'] is True:
            await self.update_cache_kline(symbol=symbol, kline=kline)

    @staticmethod
    async def format_klines_dict(klines: dict, utc_offset: int = 0) -> dict[int, tuple]:
        """
        A function that formats the klines data into a dictionary with
        timestamps as keys and tuples of open, high, low, close, and volume as values.
        """
        return {int(klines.get("t")) // 1000 - utc_offset * 3600: (
            Decimal(klines.get("o")),
            Decimal(klines.get("h")),
            Decimal(klines.get("l")),
            Decimal(klines.get("c")),
            Decimal(klines.get("v"))
        )}

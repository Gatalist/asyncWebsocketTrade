from decimal import Decimal
import time

from .base import BaseWebSocket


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

    async def payload_subscribe_klines(self, symbol: str, interval: str) -> dict:
        return {
            "method": "SUBSCRIBE",
            "params": [f"{symbol.lower()}@kline_{interval}m"],
            "id": 1
        }

    async def payload_ping(self) -> dict:
        return {
            "method": "LIST_SUBSCRIPTIONS",
            "id": 2
        }

    async def check_update_kline(self, message: dict):
        """
        Check if the received message a new kline
        """
        data = message["data"]
        symbol = data["s"]
        kline = data["k"]
        if symbol_kline := self.klines[symbol]:
            if symbol_kline["kline"]:
                # print(f"###  {symbol=} streem_kline={kline['t']} save_kline={self.klines[symbol]['kline']['t']}")
                if kline["t"] > self.klines[symbol]["kline"]["t"]:
                    close_kline = self.klines[symbol]["kline"]
                    await self.update_cache_kline(symbol=symbol, kline=close_kline)
            self.klines[symbol]["kline"] = kline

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

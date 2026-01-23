from decimal import Decimal
import time

from base import BaseWebSocket, ColorText
from logger import get_logger

logging = get_logger(__name__)


class BybitWebSocket(BaseWebSocket):
    endpoint = {
        True: {
            True: "wss://stream-testnet.bybit.com/v5/public/linear",
            False: "wss://stream.bybit.com/v5/public/linear"
        },
        False: {
            True: "wss://stream-testnet.bybit.com/v5/public/spot",
            False: "wss://stream.bybit.com/v5/public/spot",
        }
    }

    def __init__(self, klines_cache: dict, eapi: dict, futures: bool, testnet: bool, database = None, api_version: int = 5):
        super().__init__(
            ws_url=self.endpoint[futures][testnet],
            eapi=eapi,
            klines_cache=klines_cache,
            database=database,
        )

        self.futures = futures
        self.testnet = testnet
        self.ping_interval = 14
        self.last_ping: time = time.time()
        self.created_time: time = time.time()
        self.base_interval = "1"
        self.payload_ping = {"op": "ping"}

    @staticmethod
    def replace_interval(interval: str):
        number, string = interval.split(" ")
        if string == "m":
            return number
        elif string == "h":
            return 60 * int(number)
        elif string == "d":
            return 60 * 24 * int(number)
        elif string == "w":
            return 60 * 24 * 7 * int(number)

    async def payload_subscribe_klines(self, symbol: str, interval: str) -> dict:
        _interval = self.replace_interval(interval) if interval else self.base_interval
        return {
            "op": "subscribe",
            "args": [f"kline.{_interval}.{symbol}"],
        }

    async def read_message(self, message: dict):
        if "data" in message:
            _topic, _time, _symbol = message["topic"].split(".")
            await self.check_update_kline(kline=message["data"], symbol=_symbol)


    async def check_update_kline(self, kline: dict, symbol: str):
        """
        Check if the received message a new kline
        """
        kline = kline[0]
        if kline["confirm"] is True:
            await self.update_cache_kline(symbol=symbol, kline=kline)

    @staticmethod
    async def format_klines_dict(klines: dict, utc_offset: int = 0) -> dict[int, tuple]:
        """
        A function that formats the klines data into a dictionary with
        timestamps as keys and tuples of open, high, low, close, and volume as values.
        """
        return {int(klines.get("start")) // 1000 - utc_offset * 3600: (
            Decimal(klines.get("open")),
            Decimal(klines.get("high")),
            Decimal(klines.get("low")),
            Decimal(klines.get("close")),
            Decimal(klines.get("volume"))
        )}

from decimal import Decimal
import time

from base import BaseWebSocket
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

    async def payload_subscribe_klines(self, symbol: str, interval: str) -> dict:
        return {
            "op": "subscribe",
            "args": [f"kline.{interval}.{symbol}"],
        }

    async def payload_ping(self) -> dict:
        return {
            "op": "ping"
        }

    async def check_update_kline(self, message: dict):
        """
        Check if the received message a new kline
        """
        # print(f"check_update_kline: {kline=}")
        symbol = message.get("topic").split("kline.1.")[1]
        klines = message.get("data")
        if len(klines) == 2:
            close_kline = klines[0]
            # print(f"###  {symbol=} streem_kline={close_kline['t']} save_kline={self.klines[symbol]['kline']['t']}")
            # logging.info("[work_queue] START", extra={"robots": robot_ids, "timeframe": timeframe, "minute": current_minute})
            await self.update_cache_kline(symbol=symbol, kline=close_kline)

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

import websockets
import json
from datetime import datetime
import asyncio
from websockets.legacy.client import WebSocketClientProtocol
import time
import calendar
from enum import Enum
from logger import get_logger

logging  = get_logger(__name__)


def timestamp_minutes(utc_offset: int = 0) -> int:
    """
    Calculate the timestamp in minutes with an optional UTC offset.
    Args:
        utc_offset (int): The UTC offset in hours. Default is 0.
    Returns:
        int: The calculated timestamp in minutes.
    """
    this_time = time.gmtime()
    return int(calendar.timegm(this_time) - this_time.tm_sec) + utc_offset * 3600

class ColorText(str, Enum):
    RED = "\033[31m"
    GREEN = "\033[32m"
    Yellow = "\033[33m"
    BLUE = "\033[34m",
    MAGENTA = "\033[35m",
    CYAN = "\033[36m",
    RESET = "\033[0m"  # Сброс к исходному цвету


class BaseWebSocket:
    def __init__(self, ws_url: str, eapi: dict, klines_cache: dict, database = None):
        self.ws_url = ws_url
        self.klines_cache: dict = klines_cache
        self.db = database
        self.api_versions = {1: "v1", 2: "v2", 3: "v3", 4: "v4", 5: "v5"}
        self.eapi_name = eapi.get("name")
        self.eapi_id = eapi.get("id")

        self.klines = {}
        self.symbols: list = []
        self.counter_symbol = 0
        self.counter_error = 3
        self.client: WebSocketClientProtocol | None = None
        self.client_name = int(datetime.now().timestamp())
        self.stop_ping = True
        self.running = False
        self.reconnect = True
        self.task = None

    def __str__(self):
        return f"Socket_fills={self.counter_symbol}/8 Symbols={self.symbols}"

    __repr__ = __str__

    async def on_open(self):
        """WebSocket notification"""
        text = self.print_color("CREATE socket:", ColorText.BLUE)
        logging.info(f"{text} {self.eapi_name=} {self.client_name=}")
    async def connect(self):
        """Create new WebSocket connection"""
        try:
            self.client = await websockets.connect(self.ws_url)
            await self.on_open()
            self.running = True
            self.stop_ping = False
            await self.send_ping()
        except Exception as e:
            logging.error(f"Can't create socket connection: {e}")

    async def stop(self):
        """Close WebSocket connection"""
        self.running = False
        self.stop_ping = True
        if self.client:
            await self.client.close()

        text = self.print_color("CLOSE socket:", ColorText.BLUE)
        logging.info(f"{text} {self.eapi_name=}, {self.client_name=}")

    async def update_cache_kline(self, symbol: str, kline: dict):
        """Update kline in cache and in database"""
        try:
            symbol_id = self.klines[symbol]['id']
            format_kline = await self.format_klines_dict(kline)

            # text = self.print_color("Update kline:", ColorText.GREEN)
            # logging.info(f"{text} {self.eapi_id=}, {self.eapi_name}, {symbol_id}, {symbol}, {format_kline}")

            if eapi := self.klines_cache.get(self.eapi_id):
                if eapi.get(symbol_id):
                    self.klines_cache[self.eapi_id][symbol_id].klines.update(format_kline)
                    self.klines_cache[self.eapi_id][symbol_id].last_updated = timestamp_minutes()
                    if self.db:
                        await self.db.save_klines(exchange_id=self.eapi_id, symbol_id=symbol_id, klines=format_kline)

                else:
                    self.running = False
                    await self.check_active_symbol()
            else:
                self.running = False
                await self.check_active_symbol()

        except Exception as e:
            logging.error(f"Error update cline: {e}")

    async def stream_klines(self, symbols: list, interval: str = None):
        """
        Start stream klines by interval
        """
        if not self.client:
            await self.connect()

        if self.client:
            for symbol in symbols:
                symbol_name = symbol.get("name")
                symbol_id = symbol.get("id")
                if not symbol_name in self.symbols:
                    payload = await self.payload_subscribe_klines(symbol=symbol_name, interval=interval)
                    await self.client.send(json.dumps(payload))

                    text = self.print_color("ADD symbol in stream: ", ColorText.GREEN)
                    logging.info(f"{text} {symbol=}, {self.eapi_name=} {self.client_name=}")
                    self.klines[symbol_name] = {
                        "id": symbol_id,
                        "interval": interval,
                        "name": symbol_name,
                        "kline": None
                    }
                    self.counter_symbol += 1
                    self.symbols.append(symbol_name)
                    await asyncio.sleep(0.3)

    async def streem_messages(self):
        """Receiving message in WebSocket"""
        text_error = self.print_color(f"[ MESSAGE ][ {self.eapi_name} ]", ColorText.RED)
        text_warning = self.print_color(f"[ MESSAGE ][ {self.eapi_name} ]", ColorText.MAGENTA)
        text_msg = self.print_color(f"[ MESSAGE ][ {self.eapi_name} ]", ColorText.Yellow)
        try:
            async for message in self.client:
                if message:
                    json_message = json.loads(message)
                    logging.info(f"{text_msg} {json_message=}")
                    await self.read_message(json_message)
                else:
                    logging.info(f"{text_warning} {message=}")

                await asyncio.sleep(0.2)

        except websockets.ConnectionClosed as error:
            self.running = False
            logging.error(f"{text_error} | ConnectionClosed: {error}")
        except Exception as error:
            self.running = False
            logging.error(f"{text_error} | Unexpected error: {error}")

    async def send_ping(self):
        """Send ping to server to keep the connection"""
        text = self.print_color(f"{self.eapi_name=} {self.client_name=} ERROR PING", ColorText.RED)
        try:
            if self.client:
                await self.client.send(json.dumps(self.payload_ping))

                text = self.print_color("PING:", ColorText.Yellow)
                # logging.info(f"{text} {self.eapi_name} {self.client_name=}")
        except websockets.ConnectionClosed as error:
            logging.error(f"{text} | UConnectionClosed: {error}")
        except Exception as error:
            logging.error(f"{text} | Unexpected error: {error}")

    @staticmethod
    def print_color(text: str, color: ColorText) -> str:
        return f"{color.value}{text}{ColorText.RESET.value}"

    async def check_active_symbol(self) -> list[dict]:
        """
        Get active symbols from cache and compare with current symbols in streem
        """
        new_list = []
        cache = self.klines_cache.get(self.eapi_id)

        if self.klines and cache:
            eapi_cache_symbols_id = list(self.klines_cache.get(self.eapi_id).keys())
            # logging.info(f"{eapi_cache_symbols_id=}")
            for symbol in await self.get_symbols_dict():
                symbol_name = symbol.get("name")
                symbol_id = symbol.get("id")
                if symbol_id in eapi_cache_symbols_id:
                    new_list.append({"id": symbol_id, "name": symbol_name})
        return new_list

    async def get_symbols_dict(self) -> list[dict]:
        """
        Check if the received message a new kline
        """
        if self.klines:
            return [{f"id": value.get("id"), f"name": value.get("name")} for key, value in self.klines.items()]
        return []

    async def payload_subscribe_klines(self, symbol: str, interval: str | int) -> dict:
        """needs to be reassigned in child class"""
        pass

    async def check_update_kline(self, kline: dict, symbol: str):
        """needs to be reassigned in child class"""
        pass

    @staticmethod
    async def format_klines_dict(klines: dict, utc_offset: int = 0) -> dict[int, tuple]:
        """needs to be reassigned in child class"""
        pass

    async def read_message(self, message: dict) -> dict:
        """needs to be reassigned in child class"""
        pass
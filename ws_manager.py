import time
import asyncio
import websockets
from binance_ws import BinanceWebSocket
from bybit_ws import BybitWebSocket
from logger import get_logger

logging  = get_logger(__name__)


class WebSocketManager:
    def __init__(self, klines_cache, database=None):
        self.active_eapi: dict[str: dict[str: object]] = {}
        self.klines_cache = klines_cache
        self.db = database
        self.active_tasks = []
        # self.queue = Queue()
        self.queue = asyncio.Queue()
        self.max_subscribe_on_stream = 8  # max 8 subscribe on 1 socket
        self.time_restart_sockets = 50 * 60  # 50 min

    @staticmethod
    async def periodic_task(interval: int, coro, stop_event: asyncio.Event):
        task_name = coro.__name__
        # logging.info(f"Periodic task [{task_name}] STARTED")

        while not stop_event.is_set():
            try:
                # logging.info(f"Periodic task [{task_name}] ITERATION")
                await coro()
            except asyncio.CancelledError:
                logging.info(f"Periodic task [{task_name}] CANCELLED")
                break
            except Exception as e:
                logging.exception(f"Periodic task [{task_name}] ERROR : {e}")

            await asyncio.sleep(interval)

        logging.info(f"Periodic task [{task_name}] STOPPED")

    @staticmethod
    async def match_endpoint(eapi_name: str) -> tuple:
        """return: futures=True, testnet=False"""
        if eapi_name.startswith("Binance"):
            if eapi_name == "Binance futures":
                return True, False
            elif eapi_name == "Binance futures testnet":
                return True, True
            elif eapi_name == "Binance spot":
                return False, False
            elif eapi_name == "Binance spot testnet":
                return False, True

        elif eapi_name.startswith("Bybit"):
            if eapi_name == "Bybit futures":
                return True, False
            elif eapi_name == "Bybit futures testnet":
                return True, True
            elif eapi_name == "Bybit spot":
                return False, False
            elif eapi_name == "Bybit spot testnet":
                return False, True

    async def connect_socket_stream(self, eapi: dict, symbols: list[dict]):
        eapi_name = eapi.get("name")
        if not self.active_eapi.get(eapi_name):
            client = await self.create_client(eapi=eapi)
            self.active_eapi[eapi_name] = {
                client.client_name: client
            }

        stream_symbols = await self.get_client_symbols_list_in_sockets(eapi_name)
        for symbol in symbols:
            if not symbol["name"] in stream_symbols:
                unfilled_sockets = await self.get_eapi_unfilled_sockets(eapi_name)
                if unfilled_sockets:
                    new_client = self.active_eapi[eapi_name][unfilled_sockets[0]]
                else:
                    new_client = await self.create_client(eapi=eapi)
                    self.active_eapi[eapi_name][new_client.client_name] = new_client

                await new_client.stream_klines(symbols=[symbol])

    async def get_client_symbols_list_in_sockets(self, eapi_name: str) -> list[str]:
        if eapis := self.active_eapi.get(eapi_name):
            symbols = []
            for client_name, ws_client in eapis.items():
                if ws_client.running:
                    symbols.extend(self.active_eapi[eapi_name][client_name].symbols)
            return symbols

    async def get_eapi_unfilled_sockets(self, eapi_name):
        unfilled = []
        if eapi := self.active_eapi.get(eapi_name):
            for client_name, ws_client in eapi.items():
                if ws_client.counter_symbol < self.max_subscribe_on_stream and ws_client.running:
                    unfilled.append(client_name)
        return unfilled

    async def create_client(self, eapi: dict):
        eapi_name = eapi.get("name")
        futures, test = await self.match_endpoint(eapi_name)
        if eapi_name.startswith("Binance"):
            client = BinanceWebSocket(
                eapi=eapi, futures=futures, testnet=test, klines_cache=self.klines_cache, database=self.db)
        elif eapi_name.startswith("Bybit"):
            client = BybitWebSocket(
                eapi=eapi, futures=futures, testnet=test, klines_cache=self.klines_cache, database=self.db)
        else:
            raise ValueError("[WSManager] Unknown exchange name")

        if client:
            await client.connect()
            return client
        else:
            await self.create_client(eapi)
            raise ValueError(f"[WSManager] Failed to create a socket connection: {eapi_name}")

    async def ping_loop(self):
        if self.active_eapi:
            for eapi in self.active_eapi.keys():
                ws_clients = self.active_eapi[eapi].items()
                if ws_clients:
                    for name, socket in ws_clients:
                        current_time = time.time()
                        time_difference = current_time - socket.last_ping
                        if time_difference > socket.ping_interval and socket.stop_ping == False:
                            socket.last_ping = current_time
                            try:
                                await socket.send_ping()
                            except websockets.ConnectionClosedError as e:
                                print(f"[WSManager] Connection closed while sending ping: {e}")
        #         else:
        #             pass
        #             print(f"======== Not active Sockets ========")
        # else:
        #     pass
        #     print(f"======== Not active EAPI ========")

    async def monitor_closed_sockets(self):
        if self.active_eapi:
            for eapi_name, ws_client in list(self.active_eapi.items()):
                for client_name, client in list(ws_client.items()):
                    if client.running is False:
                        eapi = {"id": client.eapi_id, "name": eapi_name}
                        symbols = await client.check_active_symbol()
                        client.symbols = []
                        await client.stop()
                        self.active_eapi[eapi_name].pop(client_name, None)

                        if symbols and client.reconnect:
                            await self.queue.put(
                                {"eapi": eapi, "symbols": symbols}
                            )

                        for task in self.active_tasks:
                            task_name = task.get_name()
                            if task_name == str(client_name):
                                if not task.done():
                                    task.cancel()
                                self.active_tasks.remove(task)
                                print(f"[WSManager] Task removed: {task_name=}")


    async def close_all_sockets(self):
        if self.active_eapi:
            for eapi_name in self.active_eapi:
                if client_ws := self.active_eapi.get(eapi_name):
                    for client_name, socket in client_ws.items():
                        socket.running = False
                        socket.reconnect = False

    async def reconnect_eapis_sockets(self):
        if self.active_eapi:
            for eapi_name in self.active_eapi:
                if ws_clients := self.active_eapi.get(eapi_name):
                    for client_name, client in ws_clients.items():
                        current_time = time.time()
                        time_difference = current_time - client.created_time
                        # print("time_difference=", time_difference)
                        if time_difference > self.time_restart_sockets and client.stop_ping == False:
                            # print("time_difference 2 =", time_difference)
                            client.running = False
                            print(f"[[ WSManager ]] Reconnect client: {client_name=} {client.eapi_name}")

    async def out_active_sockets(self):
        if self.active_eapi:
            print(f"[ WSManager ][ active_sockets ] {self.active_eapi=}")

    async def listen_to_queue(self):
        while True:
            data = await self.queue.get()
            if data:
                print(f"[WSManager] Processing data from input_queue: {data}")
                await self.connect_socket_stream(eapi=data["eapi"], symbols=data["symbols"])

            if self.active_eapi:
                for eapi_name, socket in self.active_eapi.items():
                    for socket_name, client in socket.items():
                        if client.task is None and client.running:
                            client.task = True
                            task = asyncio.create_task(coro=client.on_message(), name=str(socket_name))
                            self.active_tasks.append(task)

    async def run_streams(self, stop_event):
        asyncio.create_task(coro=self.listen_to_queue())

        asyncio.create_task(self.periodic_task(interval=4, coro=self.ping_loop, stop_event=stop_event))
        asyncio.create_task(self.periodic_task(interval=2, coro=self.monitor_closed_sockets, stop_event=stop_event))
        asyncio.create_task(self.periodic_task(interval=10, coro=self.reconnect_eapis_sockets, stop_event=stop_event))
        asyncio.create_task(self.periodic_task(interval=6, coro=self.out_active_sockets, stop_event=stop_event))

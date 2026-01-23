import asyncio
from ws_manager import WebSocketManager
from logger import get_logger

logging = get_logger(__name__)


class KlineData:
    """Cache object for storing kline data"""
    def __init__(self):
        self.klines = {}
        self.last_updated = 0


async def main():
    # _exchange_id = 9
    # _eapi_name = "Bybit futures testnet"
    # _symbol_id = 7230
    # _symbol_name = "LINKUSDT"
    # _interval = "1 m"

    _exchange_id = 9
    _eapi_name = "Binance futures testnet"
    _symbol_id = 666
    _symbol_name = "XRPUSDT"
    # _interval = "1 m"

    klines_cache = {_exchange_id: {_symbol_id: KlineData()}}

    manager = WebSocketManager(klines_cache=klines_cache)

    stop_event = asyncio.Event()

    async def add_to_queue(exchange_id, eapi_name, symbol_id, symbol_name):
        await asyncio.sleep(3)
        await manager.queue.put(
            {
                "eapi": {"id": exchange_id, "name": eapi_name},
                "symbols": [{"id": symbol_id, "name": symbol_name}],
                # "interval": _interval
            }
        )

    asyncio.create_task(
        add_to_queue(exchange_id=_exchange_id, eapi_name=_eapi_name, symbol_id=_symbol_id, symbol_name=_symbol_name)
    )
    print("create manager")
    await manager.run_streams(stop_event=stop_event)
    print("run_streams")

    # ================== STOP EVENT =================#
    try:
        await stop_event.wait()
    except KeyboardInterrupt:
        logging.info("KeyboardInterrupt received")
        stop_event.set()

if __name__ == "__main__":
    asyncio.run(main())
import asyncio
import signal

from ws_manager import WebSocketManager
from logger import get_logger

logging = get_logger(__name__)


async def main():
    manager = WebSocketManager(klines_cache={})

    stop_event = asyncio.Event()

    async def add_to_queue(exchange_id, eapi_name, symbol_id, symbol_name):
        await asyncio.sleep(3)
        await manager.queue.put(
            {
                "eapi": {"id": exchange_id, "name": eapi_name}, "symbols": [{"id": symbol_id, "name": symbol_name}],
            }
        )

    asyncio.create_task(
        add_to_queue(exchange_id=9, eapi_name="Bybit futures testnet", symbol_id=7230, symbol_name="LINKUSDT")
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
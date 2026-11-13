from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Awaitable, Callable
import websockets

from src.models import NewLaunchEvent

logger = logging.getLogger(__name__)


class PumpPortalStream:
    """
    Single persistent, auto-reconnecting WebSocket to wss://pumpportal.fun/api/data
    subscribing to `subscribeNewToken` (100% free).
    Feeds young-mint negative cache + Implicit Catalyst keyword burst detector in real time.
    """

    WS_URL = "wss://pumpportal.fun/api/data"

    def __init__(
        self,
        on_launch: Callable[[NewLaunchEvent], Awaitable[None]],
    ) -> None:
        self._on_launch = on_launch
        self._stop_event = asyncio.Event()

    def stop(self) -> None:
        self._stop_event.set()

    async def run_forever(self) -> None:
        backoff = 1.5
        while not self._stop_event.is_set():
            try:
                async with websockets.connect(
                    self.WS_URL,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                    max_queue=1024,
                ) as ws:
                    await ws.send(json.dumps({"method": "subscribeNewToken"}))
                    logger.info("Connected to PumpPortal subscribeNewToken stream")
                    backoff = 1.5

                    while not self._stop_event.is_set():
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=30.0)
                        except asyncio.TimeoutError:
                            continue

                        try:
                            msg = json.loads(raw)
                        except (TypeError, ValueError):
                            continue

                        if not isinstance(msg, dict):
                            continue
                        mint = str(msg.get("mint") or "").strip()
                        if not mint:
                            continue

                        symbol = str(msg.get("symbol") or "").strip()
                        name = str(msg.get("name") or "").strip()
                        deployer = str(msg.get("traderPublicKey") or "").strip()

                        evt = NewLaunchEvent(
                            mint=mint,
                            symbol=symbol,
                            name=name,
                            created_at_ts=time.time(),
                            deployer=deployer,
                            source="pumpportal",
                        )
                        await self._on_launch(evt)

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                logger.warning(
                    "PumpPortal WS disconnected (%s); reconnecting in %.1fs",
                    type(exc).__name__,
                    backoff,
                )
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=backoff)
                except asyncio.TimeoutError:
                    pass
                backoff = min(30.0, backoff * 1.8)

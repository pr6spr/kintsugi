from __future__ import annotations

import asyncio
from collections import OrderedDict
import json
import logging
import time
from typing import TYPE_CHECKING, Any, Awaitable, Callable
from urllib.parse import urlencode
from pydantic import SecretStr
import websockets

from src.models import LiveTradeEvent, MigrationEvent, NewLaunchEvent

if TYPE_CHECKING:
    from src.clients.pump_v3 import PumpV3Client

logger = logging.getLogger(__name__)


def _describe_ws_error(exc: BaseException) -> str:
    resp = getattr(exc, "response", None)
    status = getattr(resp, "status_code", None)
    if status is not None:
        return f"{type(exc).__name__} HTTP {status}"
    return type(exc).__name__


def _safe_float(val: Any) -> float:
    try:
        return float(val) if val is not None else 0.0
    except (TypeError, ValueError):
        return 0.0


class PumpPortalStream:
    """
    Single persistent, auto-reconnecting WebSocket to wss://pumpportal.fun/api/data
    subscribing to:
      - `subscribeNewToken` (new pump.fun launches -> CatalystDetector)
      - `subscribeMigration` (PumpSwap graduations -> MarketRegimeGovernor velocity)
      - Dynamic `subscribeTokenTrade` / `unsubscribeTokenTrade` (<= 25 active armed mints)
    With automatic zero-CU failover to `PumpV3Client.get_recent_launches()` whenever
    PumpPortal's upstream reverse proxy returns 5xx / disconnects.
    """

    WS_URL = "wss://pumpportal.fun/api/data"
    MAX_SEEN_MINTS = 4096
    MAX_TRADE_SUBS = 25

    def __init__(
        self,
        on_launch: Callable[[NewLaunchEvent], Awaitable[None]],
        pump_v3: PumpV3Client | None = None,
        fallback_poll_interval_sec: float = 8.0,
        ws_probe_interval_sec: float = 120.0,
        on_trade: Callable[[LiveTradeEvent], Awaitable[None]] | None = None,
        on_migration: Callable[[MigrationEvent], Awaitable[None]] | None = None,
        api_key: SecretStr | None = None,
    ) -> None:
        self._on_launch = on_launch
        self._on_trade = on_trade
        self._on_migration = on_migration
        self._pump_v3 = pump_v3
        self._api_key = api_key or SecretStr("")
        self._fallback_poll_sec = max(1.0, fallback_poll_interval_sec)
        self._ws_probe_sec = max(5.0, ws_probe_interval_sec)
        self._stop_event = asyncio.Event()
        self._seen_mints: OrderedDict[str, None] = OrderedDict()
        self._trade_subs: OrderedDict[str, None] = OrderedDict()
        self._cmd_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=256)
        self._ws_connected: bool = False
        self._trade_stream_supported: bool = True
        self._trade_unavail_logged: bool = False

    def _connect_url(self) -> str:
        secret = self._api_key.get_secret_value().strip()
        if not secret:
            return self.WS_URL
        return f"{self.WS_URL}?{urlencode({'api-key': secret})}"

    @property
    def ws_healthy(self) -> bool:
        return self._ws_connected

    @property
    def trade_stream_healthy(self) -> bool:
        return self._ws_connected and self._trade_stream_supported

    @property
    def active_trade_subscriptions(self) -> list[str]:
        return list(self._trade_subs.keys())

    def stop(self) -> None:
        self._stop_event.set()

    def _enqueue_cmd(self, payload: dict[str, Any]) -> None:
        if not self._ws_connected:
            return
        if (
            payload.get("method") in ("subscribeTokenTrade", "unsubscribeTokenTrade")
            and not self._trade_stream_supported
        ):
            return
        try:
            self._cmd_queue.put_nowait(payload)
        except asyncio.QueueFull:
            try:
                self._cmd_queue.get_nowait()
                self._cmd_queue.put_nowait(payload)
            except Exception:
                pass

    def subscribe_token_trades(self, mint: str) -> None:
        clean = (mint or "").strip()
        if not clean:
            return
        if clean in self._trade_subs:
            self._trade_subs.move_to_end(clean)
            return
        while len(self._trade_subs) >= self.MAX_TRADE_SUBS:
            evicted, _ = self._trade_subs.popitem(last=False)
            self._enqueue_cmd({"method": "unsubscribeTokenTrade", "keys": [evicted]})
        self._trade_subs[clean] = None
        self._enqueue_cmd({"method": "subscribeTokenTrade", "keys": [clean]})

    def unsubscribe_token_trades(self, mint: str) -> None:
        clean = (mint or "").strip()
        if not clean or clean not in self._trade_subs:
            return
        self._trade_subs.pop(clean, None)
        self._enqueue_cmd({"method": "unsubscribeTokenTrade", "keys": [clean]})

    def _mark_seen(self, mint: str) -> bool:
        """Returns True if `mint` is new, False if already emitted recently."""
        if mint in self._seen_mints:
            return False
        self._seen_mints[mint] = None
        if len(self._seen_mints) > self.MAX_SEEN_MINTS:
            self._seen_mints.popitem(last=False)
        return True

    async def _sleep_until_stop(self, seconds: float) -> bool:
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            return True
        except asyncio.TimeoutError:
            return False

    async def _handle_ws_message(self, msg: dict[str, Any], now_ts: float | None = None) -> None:
        # Detect server status/rejection frames (e.g. subscribeTokenTrade requiring a funded API key)
        raw_notice = str(msg.get("message") or msg.get("errors") or "").strip()
        if raw_notice and not msg.get("mint"):
            low_notice = raw_notice.lower()
            if "subscribetokentrade" in low_notice and (
                "api key" in low_notice or "0.02 sol" in low_notice or "only available" in low_notice
            ):
                self._trade_stream_supported = False
                if not self._trade_unavail_logged:
                    self._trade_unavail_logged = True
                    logger.info(
                        "PumpPortal subscribeTokenTrade requires a funded PUMPPORTAL_API_KEY; "
                        "falling back cleanly to standard 45s REST hold while keeping live "
                        "subscribeNewToken + subscribeMigration active"
                    )
            return

        mint = str(msg.get("mint") or "").strip()
        if not mint:
            return
        ts = now_ts if now_ts is not None else time.time()
        tx_type = str(msg.get("txType") or "").strip().lower()

        if tx_type in ("buy", "sell"):
            if self._on_trade is not None:
                evt = LiveTradeEvent(
                    mint=mint,
                    trader=str(msg.get("traderPublicKey") or "").strip(),
                    side=tx_type,
                    sol_amount=max(0.0, _safe_float(msg.get("solAmount"))),
                    token_amount=max(0.0, _safe_float(msg.get("tokenAmount"))),
                    mcap_sol=max(0.0, _safe_float(msg.get("marketCapSol"))),
                    signature=str(msg.get("signature") or "").strip(),
                    timestamp=ts,
                )
                await self._on_trade(evt)
            return

        if tx_type in ("migrate", "migration"):
            if self._on_migration is not None:
                mig = MigrationEvent(
                    mint=mint,
                    pool=str(msg.get("pool") or msg.get("bondingCurveKey") or "").strip(),
                    timestamp=ts,
                )
                await self._on_migration(mig)
            return

        # New token launch (`txType == "create"` or legacy create frame without txType)
        if tx_type not in ("", "create"):
            return
        if not self._mark_seen(mint):
            return

        symbol = str(msg.get("symbol") or "").strip()
        name = str(msg.get("name") or "").strip()
        deployer = str(msg.get("traderPublicKey") or "").strip()

        launch_evt = NewLaunchEvent(
            mint=mint,
            symbol=symbol,
            name=name,
            created_at_ts=ts,
            deployer=deployer,
            source="pumpportal",
        )
        await self._on_launch(launch_evt)

    async def _run_pump_v3_failover_window(self, window_sec: float) -> None:
        assert self._pump_v3 is not None
        deadline = time.monotonic() + window_sec
        while not self._stop_event.is_set():
            try:
                events = await self._pump_v3.get_recent_launches(limit=50)
                for evt in events:
                    if self._stop_event.is_set():
                        return
                    if self._mark_seen(evt.mint):
                        await self._on_launch(evt)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.debug("Pump v3 launch failover poll error: %s", type(exc).__name__)

            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                return
            if await self._sleep_until_stop(min(self._fallback_poll_sec, remaining)):
                return

    async def run_forever(self) -> None:
        backoff = 2.0
        in_failover = False
        last_warn_mono = 0.0
        while not self._stop_event.is_set():
            sender_task: asyncio.Task[None] | None = None
            try:
                async with websockets.connect(
                    self._connect_url(),
                    open_timeout=8,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=5,
                    max_queue=1024,
                ) as ws:
                    # Drain any stale commands queued before this connection opened
                    while not self._cmd_queue.empty():
                        try:
                            self._cmd_queue.get_nowait()
                        except asyncio.QueueEmpty:
                            break

                    await ws.send(json.dumps({"method": "subscribeNewToken"}))
                    await ws.send(json.dumps({"method": "subscribeMigration"}))
                    # Mark connected BEFORE taking the trade-sub snapshot so concurrent
                    # subscribe_token_trades() calls during `await ws.send(...)` are queued
                    # instead of silently dropped.
                    self._ws_connected = True
                    initial_keys = list(self._trade_subs.keys())
                    if initial_keys and self._trade_stream_supported:
                        await ws.send(
                            json.dumps(
                                {
                                    "method": "subscribeTokenTrade",
                                    "keys": initial_keys,
                                }
                            )
                        )

                    if in_failover:
                        logger.info(
                            "PumpPortal WS recovered; resumed live subscribeNewToken + subscribeMigration stream"
                        )
                    else:
                        logger.info(
                            "Connected to PumpPortal subscribeNewToken + subscribeMigration stream"
                        )
                    backoff = 2.0
                    in_failover = False

                    async def _drain_cmds() -> None:
                        while not self._stop_event.is_set():
                            cmd = await self._cmd_queue.get()
                            await ws.send(json.dumps(cmd))

                    sender_task = asyncio.create_task(_drain_cmds())

                    while not self._stop_event.is_set():
                        if sender_task.done():
                            exc_s = sender_task.exception()
                            if exc_s is not None:
                                raise exc_s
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
                        await self._handle_ws_message(msg)

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._ws_connected = False
                if self._stop_event.is_set():
                    break
                reason = _describe_ws_error(exc)
                if self._pump_v3 is not None:
                    if not in_failover:
                        in_failover = True
                        logger.info(
                            "PumpPortal WS unavailable (%s); failing over to Pump.fun v3 created_timestamp feed (probing WS every %.0fs)",
                            reason,
                            self._ws_probe_sec,
                        )
                    else:
                        logger.debug(
                            "PumpPortal WS probe still unavailable (%s); continuing Pump.fun v3 failover",
                            reason,
                        )
                    await self._run_pump_v3_failover_window(self._ws_probe_sec)
                    continue

                now_m = time.monotonic()
                if (now_m - last_warn_mono) >= 300.0:
                    last_warn_mono = now_m
                    logger.warning(
                        "PumpPortal WS disconnected (%s); reconnecting in %.1fs",
                        reason,
                        backoff,
                    )
                if await self._sleep_until_stop(backoff):
                    break
                backoff = min(120.0, backoff * 2.0)
            finally:
                self._ws_connected = False
                if sender_task is not None:
                    sender_task.cancel()
                    try:
                        await sender_task
                    except (asyncio.CancelledError, Exception):
                        pass

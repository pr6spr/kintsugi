from __future__ import annotations

import argparse
import asyncio
import json
import logging
from pathlib import Path
import signal
import sys
from dotenv import dotenv_values
import httpx
from pydantic import SecretStr

from src.catalyst_detector import CatalystDetector
from src.clients.birdeye import BirdeyeClient
from src.clients.jupiter import JupiterClient
from src.clients.pumpportal import PumpPortalStream
from src.clients.rpc_fallback import SolanaRpcFallback
from src.config import ScannerConfig
from src.discovery import DiscoveryEngine
from src.rate_limit import AsyncRateGate, BirdeyeCuGovernor
from src.state import StateStore
from src.telegram import TelegramNotifier
from src.watcher import RevivalWatcher

logger = logging.getLogger("kintsugi")


async def _sleep_or_stop(stop_evt: asyncio.Event, seconds: float) -> bool:
    """Returns True if stop_evt fired, False if timeout elapsed."""
    try:
        await asyncio.wait_for(stop_evt.wait(), timeout=max(0.1, seconds))
        return True
    except asyncio.TimeoutError:
        return False


async def _start_health_server(
    port: int,
    ready_evt: asyncio.Event,
    watcher: RevivalWatcher,
    birdeye: BirdeyeClient,
) -> asyncio.AbstractServer | None:
    if port <= 0:
        return None

    async def _handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            req_line = await asyncio.wait_for(reader.readline(), timeout=2.0)
            parts = req_line.decode("latin-1", errors="ignore").split()
            path = parts[1] if len(parts) >= 2 else "/"

            if path == "/ready":
                is_ready = ready_evt.is_set()
                status_code = "200 OK" if is_ready else "503 Service Unavailable"
                body = json.dumps(
                    {
                        "status": "ready" if is_ready else "starting",
                        "watching": watcher.active_count,
                        "watching_hot": watcher.hot_count(),
                        "watching_warm": watcher.warm_count(),
                        "birdeye_enabled": birdeye.enabled,
                    }
                ).encode("utf-8")
            elif path in ("/health", "/"):
                status_code = "200 OK"
                body = json.dumps(
                    {
                        "status": "ok",
                        "ready": ready_evt.is_set(),
                        "watching": watcher.active_count,
                        "watching_hot": watcher.hot_count(),
                        "watching_warm": watcher.warm_count(),
                        "birdeye_enabled": birdeye.enabled,
                    }
                ).encode("utf-8")
            else:
                status_code = "404 Not Found"
                body = b'{"status":"not_found"}'

            resp = (
                f"HTTP/1.1 {status_code}\r\n"
                "Content-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: close\r\n\r\n"
            ).encode("ascii") + body
            writer.write(resp)
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    return await asyncio.start_server(_handle, host="127.0.0.1", port=port)


async def run_scanner(cfg: ScannerConfig, dry_run: bool = False, duration_sec: float = 0.0) -> None:
    if not cfg.has_jupiter():
        logger.error("JUPITER_API_KEY is empty in .env; cannot start scanner.")
        sys.exit(1)

    store = StateStore(cfg.db_path)
    await store.open()

    cu_governor = BirdeyeCuGovernor(
        store=store,
        daily_total_cap=cfg.birdeye_daily_cu_budget,
        screener_cap=cfg.birdeye_screener_daily_cu,
        turbo_cap=cfg.birdeye_turbo_daily_cu,
        txs_cap=cfg.birdeye_txs_daily_cu,
    )

    shared_http = httpx.AsyncClient(
        timeout=12.0,
        limits=httpx.Limits(max_connections=30, max_keepalive_connections=15),
    )

    jup_gate = AsyncRateGate(cfg.jupiter_concurrency, cfg.jupiter_max_rps)
    be_gate = AsyncRateGate(cfg.birdeye_concurrency, cfg.birdeye_max_rps)
    rpc_gate = AsyncRateGate(max_concurrency=4, max_rps=8.0)

    jupiter = JupiterClient(cfg.jupiter_api_key, jup_gate, http_client=shared_http)
    birdeye = BirdeyeClient(cfg.birdeye_api_key, be_gate, cu_governor, http_client=shared_http)
    rpc_fallback = SolanaRpcFallback(cfg.alchemy_rpc_url, rpc_gate, http_client=shared_http)
    notifier = TelegramNotifier(
        cfg.telegram_bot_token,
        cfg.telegram_chat_id,
        summary_chat_id=cfg.telegram_summary_chat_id,
        hopper_bot_username=cfg.hopper_bot_username,
        prewarm_url=cfg.raijin_prewarm_url,
        prewarm_token=cfg.raijin_prewarm_token,
        dry_run=dry_run,
        http_client=shared_http,
    )

    discovery_ref: list[DiscoveryEngine] = []

    async def _on_keyword_burst(keyword: str, count: int) -> None:
        if discovery_ref:
            await discovery_ref[0].handle_proactive_keyword_burst(keyword, count)

    catalyst = CatalystDetector(cfg, store, on_keyword_burst=_on_keyword_burst)
    await catalyst.hydrate_from_store()

    watcher = RevivalWatcher(
        config=cfg,
        store=store,
        jupiter=jupiter,
        birdeye=birdeye,
        rpc_fallback=rpc_fallback,
        catalyst_detector=catalyst,
        on_alert=notifier.send_revival_alert,
        dex_http_client=shared_http,
    )
    await watcher.hydrate_from_store()

    discovery = DiscoveryEngine(
        config=cfg,
        store=store,
        jupiter=jupiter,
        birdeye=birdeye,
        catalyst=catalyst,
        watcher=watcher,
        http_client=shared_http,
    )
    discovery_ref.append(discovery)

    pump_stream = PumpPortalStream(on_launch=lambda evt: _ingest_launch_discard(catalyst, evt))

    ready_evt = asyncio.Event()
    stop_evt = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_evt.set)
        except NotImplementedError:
            pass

    health_server = await _start_health_server(
        0 if dry_run else cfg.health_port, ready_evt, watcher, birdeye
    )

    logger.info(
        "Starting Kintsugi v6.0 Accumulation Scanner | dry_run=%s | revival=%s | stealth=%s (hold=%.0fs) | coiled=%s (mc<=$%.0f, hold=%.0fs) | min_age=%.0fm | watch_ttl=%.0fh | summary_brief=%s | db=%s | birdeye=%s | health_port=%s",
        dry_run,
        cfg.revival_mode,
        cfg.stealth_mode,
        cfg.stealth_confirm_hold_seconds,
        cfg.coiled_mode,
        cfg.coiled_max_mcap_graduated_usd,
        cfg.sniper_confirm_hold_seconds,
        cfg.min_token_age_minutes,
        cfg.watch_ttl_seconds / 3600.0,
        "enabled" if notifier.summary_enabled else "disabled",
        cfg.db_path,
        "enabled" if birdeye.enabled else "waiting_for_key (auto-hotloads .env)",
        "off" if dry_run else cfg.health_port,
    )

    async def _jupiter_recent_loop() -> None:
        while not stop_evt.is_set():
            try:
                launches = await jupiter.get_recent_launches()
                for evt in launches:
                    await catalyst.ingest_launch(evt)
                ready_evt.set()
            except Exception as exc:
                logger.warning("Jupiter /recent loop error: %s", type(exc).__name__)
            if await _sleep_or_stop(stop_evt, cfg.jupiter_recent_interval_sec):
                break

    async def _birdeye_screener_loop() -> None:
        env_path = Path(".env")
        while not stop_evt.is_set():
            if not birdeye.enabled and env_path.is_file():
                try:
                    raw_key = (dotenv_values(env_path).get("BIRDEYE_API_KEY") or "").strip()
                    if raw_key:
                        birdeye.update_api_key(SecretStr(raw_key))
                        logger.info("Detected BIRDEYE_API_KEY in .env; hot-activated Birdeye Lite client!")
                except Exception:
                    pass

            if birdeye.enabled:
                try:
                    await discovery.run_birdeye_sweep_once()
                except Exception as exc:
                    logger.warning("Birdeye sweep error: %s", type(exc).__name__)
                use_turbo = (
                    cfg.revival_mode
                    and catalyst.is_turbo_active()
                    and await birdeye.can_turbo_sweep()
                )
                if use_turbo:
                    interval = cfg.birdeye_turbo_interval_sec
                else:
                    interval = await birdeye.next_cruise_interval_sec(
                        cfg.birdeye_cruise_interval_sec
                    )
            else:
                interval = 30.0  # Check .env every 30s until key is added

            waited = 0.0
            while waited < interval and not stop_evt.is_set():
                step = min(5.0, interval - waited)
                if await _sleep_or_stop(stop_evt, step):
                    return
                waited += step
                if (
                    birdeye.enabled
                    and cfg.revival_mode
                    and catalyst.is_turbo_active()
                    and waited >= cfg.birdeye_turbo_interval_sec
                    and await birdeye.can_turbo_sweep()
                ):
                    break

    async def _aux_discovery_loop() -> None:
        while not stop_evt.is_set():
            try:
                await discovery.run_aux_zero_cu_sweep_once()
                ready_evt.set()
            except Exception as exc:
                logger.warning("Aux discovery error: %s", type(exc).__name__)
            if await _sleep_or_stop(stop_evt, cfg.aux_discovery_interval_sec):
                break

    async def _watcher_poll_loop() -> None:
        while not stop_evt.is_set():
            try:
                await watcher.poll_once()
            except Exception as exc:
                logger.warning("Watcher poll error: %s", type(exc).__name__)
            if await _sleep_or_stop(stop_evt, cfg.watch_poll_interval_sec):
                break

    async def _telemetry_and_prune_loop() -> None:
        while not stop_evt.is_set():
            if await _sleep_or_stop(stop_evt, 60.0):
                break
            try:
                await watcher.flush_to_store()
                await store.prune_expired()
                cu_snap = await cu_governor.snapshot()
                active_kws = list(catalyst.active_keywords().keys())
                logger.info(
                    "HEARTBEAT | watching=%d (hot=%d warm=%d) | active_catalysts=%s | birdeye_cu_today=%d/%d (scr=%d turbo=%d txs=%d)",
                    watcher.active_count,
                    watcher.hot_count(),
                    watcher.warm_count(),
                    active_kws or "none",
                    cu_snap["total"],
                    cu_snap["cap"],
                    cu_snap["screener"],
                    cu_snap["turbo"],
                    cu_snap["txs"],
                )
            except Exception as exc:
                logger.warning("Telemetry error: %s", type(exc).__name__)

    tasks = [
        asyncio.create_task(pump_stream.run_forever(), name="pumpportal_ws"),
        asyncio.create_task(_jupiter_recent_loop(), name="jupiter_recent"),
        asyncio.create_task(_birdeye_screener_loop(), name="birdeye_screener"),
        asyncio.create_task(_aux_discovery_loop(), name="aux_discovery"),
        asyncio.create_task(_watcher_poll_loop(), name="watcher_poll"),
        asyncio.create_task(_telemetry_and_prune_loop(), name="telemetry"),
    ]

    try:
        if duration_sec > 0:
            await _sleep_or_stop(stop_evt, duration_sec)
            stop_evt.set()
        else:
            await stop_evt.wait()
    finally:
        pump_stream.stop()
        if health_server is not None:
            health_server.close()
            await health_server.wait_closed()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await watcher.flush_to_store()
        await shared_http.aclose()
        await store.close()
        logger.info("Scanner stopped cleanly.")


async def _ingest_launch_discard(catalyst: CatalystDetector, evt) -> None:
    await catalyst.ingest_launch(evt)


def main() -> None:
    parser = argparse.ArgumentParser(description="Kintsugi — Solana Sub-$20k Revival & Catalyst Scanner")
    parser.add_argument("--dry-run", action="store_true", help="Log alerts without sending Telegram messages")
    parser.add_argument("--duration-sec", type=float, default=0.0, help="Stop automatically after N seconds (0 = run forever)")
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    args = parser.parse_args()

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("websockets").setLevel(logging.WARNING)

    cfg = ScannerConfig.from_env()
    asyncio.run(run_scanner(cfg, dry_run=args.dry_run, duration_sec=args.duration_sec))


if __name__ == "__main__":
    main()

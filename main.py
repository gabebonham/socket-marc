"""
mt5SocketBridge.py
------------------
Socket bridge between two MetaTrader 5 instances.

Architecture:
    [MT5 Sender (MQL5)] ---> [Python Bridge Server] ---> [MT5 Receiver (MQL5)]

    - The bridge listens on LISTEN_HOST:LISTEN_PORT for incoming orders from MT5 Sender.
    - For every valid order received, it forwards the raw message to MT5 Receiver
      at FORWARD_HOST:FORWARD_PORT.
    - A lightweight TCP keep-alive mechanism is used on both sockets.

Order message format (plain text, pipe-separated):
    ACTION|SYMBOL|VOLUME|PRICE|SL|TP|MAGIC|COMMENT
    Example:
        BUY|EURUSD|0.10|1.08500|1.08000|1.09000|12345|CopyTrade

Acknowledgement (sent back to Sender):
    OK|<original_message>   on success
    ERROR|<reason>           on failure

Usage:
    python mt5SocketBridge.py

Configuration is done via the constants below or via environment variables:
    MT5_LISTEN_HOST, MT5_LISTEN_PORT, MT5_FORWARD_HOST, MT5_FORWARD_PORT
"""

import os
import json
import logging
import socket
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

LISTEN_HOST: str  = os.getenv("MT5_LISTEN_HOST",   "0.0.0.0")
LISTEN_PORT: int  = int(os.getenv("MT5_LISTEN_PORT",  "5555"))
FORWARD_HOST: str = os.getenv("MT5_FORWARD_HOST",  "127.0.0.1")
FORWARD_PORT: int = int(os.getenv("MT5_FORWARD_PORT", "5556"))

SOCKET_TIMEOUT_SEC: float  = 10.0   # seconds to wait for recv/send
RECONNECT_DELAY_SEC: float = 3.0    # delay before reconnecting forwarder
BUFFER_SIZE: int           = 4096   # bytes per recv call
ENCODING: str              = "utf-8"
MESSAGE_DELIMITER: str     = "\n"   # every message ends with newline
MAX_LOG_HISTORY: int       = 500    # in-memory log lines kept for dashboard

# Expected fields in an order message
ORDER_FIELDS = ("action", "symbol", "volume", "price", "sl", "tp", "magic", "comment")

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("mt5Bridge")

# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class OrderMessage:
    """Represents a parsed trading order."""
    action:  str
    symbol:  str
    volume:  float
    price:   float
    sl:      float
    tp:      float
    magic:   int
    comment: str
    raw:     str = field(default="", repr=False)

    # ------------------------------------------------------------------
    @staticmethod
    def fromRaw(raw: str) -> "OrderMessage":
        """
        Parse a pipe-separated raw string into an OrderMessage.
        Raises ValueError on malformed input.
        """
        parts = [p.strip() for p in raw.strip().split("|")]
        if len(parts) != len(ORDER_FIELDS):
            raise ValueError(
                f"Expected {len(ORDER_FIELDS)} fields, got {len(parts)}: '{raw}'"
            )
        return OrderMessage(
            action  = parts[0].upper(),
            symbol  = parts[1].upper(),
            volume  = float(parts[2]),
            price   = float(parts[3]),
            sl      = float(parts[4]),
            tp      = float(parts[5]),
            magic   = int(parts[6]),
            comment = parts[7],
            raw     = raw.strip(),
        )

    def validate(self) -> None:
        """Basic semantic validation. Raises ValueError on problems."""
        validActions = {"BUY", "SELL", "BUY_LIMIT", "SELL_LIMIT",
                        "BUY_STOP", "SELL_STOP", "CLOSE"}
        if self.action not in validActions:
            raise ValueError(f"Unknown action '{self.action}'")
        if self.volume <= 0:
            raise ValueError(f"Volume must be positive, got {self.volume}")
        if self.price < 0:
            raise ValueError(f"Price cannot be negative, got {self.price}")


# ---------------------------------------------------------------------------
# Statistics
# ---------------------------------------------------------------------------

class BridgeStats:
    """Thread-safe counters for monitoring."""

    def __init__(self) -> None:
        self._lock             = threading.Lock()
        self.ordersReceived:  int = 0
        self.ordersForwarded: int = 0
        self.ordersFailed:    int = 0
        self.startTime: datetime  = datetime.utcnow()

    def recordReceived(self)  -> None:
        with self._lock: self.ordersReceived  += 1

    def recordForwarded(self) -> None:
        with self._lock: self.ordersForwarded += 1

    def recordFailed(self)    -> None:
        with self._lock: self.ordersFailed    += 1

    def snapshot(self) -> dict:
        with self._lock:
            uptime = (datetime.utcnow() - self.startTime).total_seconds()
            return {
                "uptimeSeconds":    round(uptime, 1),
                "ordersReceived":   self.ordersReceived,
                "ordersForwarded":  self.ordersForwarded,
                "ordersFailed":     self.ordersFailed,
            }


# ---------------------------------------------------------------------------
# Forwarder — persistent outbound connection to the Receiver MT5
# ---------------------------------------------------------------------------

class OrderForwarder:
    """
    Maintains a persistent TCP connection to the Receiver MT5 instance.
    Auto-reconnects on failure.
    """

    def __init__(self, host: str, port: int, stats: BridgeStats) -> None:
        self._host   = host
        self._port   = port
        self._stats  = stats
        self._sock: Optional[socket.socket] = None
        self._lock   = threading.Lock()
        self._stopEv = threading.Event()

        # Start background reconnect loop
        self._keepAliveThread = threading.Thread(
            target=self._keepAliveLoop,
            name="forwarderKeepAlive",
            daemon=True,
        )
        self._keepAliveThread.start()

    # ------------------------------------------------------------------
    def _connect(self) -> bool:
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(SOCKET_TIMEOUT_SEC)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.connect((self._host, self._port))
            self._sock = sock
            logger.info(f"Forwarder connected to Receiver at {self._host}:{self._port}")
            return True
        except OSError as exc:
            logger.warning(f"Forwarder cannot connect to {self._host}:{self._port} — {exc}")
            self._sock = None
            return False

    def _disconnect(self) -> None:
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    def _keepAliveLoop(self) -> None:
        while not self._stopEv.is_set():
            with self._lock:
                connected = self._sock is not None
            if not connected:
                with self._lock:
                    self._connect()
            time.sleep(RECONNECT_DELAY_SEC)

    # ------------------------------------------------------------------
    def forward(self, raw: str) -> bool:
        """
        Send a raw order string to the Receiver.
        Returns True on success, False otherwise.
        """
        message = raw.strip() + MESSAGE_DELIMITER
        encoded = message.encode(ENCODING)

        with self._lock:
            if not self._sock:
                logger.error("Forwarder has no connection — dropping order.")
                self._stats.recordFailed()
                return False
            try:
                self._sock.sendall(encoded)
                logger.info(f"Forwarded  → {raw}")
                self._stats.recordForwarded()
                return True
            except OSError as exc:
                logger.error(f"Forwarder send error: {exc}")
                self._disconnect()
                self._stats.recordFailed()
                return False

    def stop(self) -> None:
        self._stopEv.set()
        with self._lock:
            self._disconnect()


# ---------------------------------------------------------------------------
# Client handler — one thread per Sender connection
# ---------------------------------------------------------------------------

class SenderHandler:
    """Handles a single incoming connection from a Sender MT5 instance."""

    def __init__(
        self,
        conn:      socket.socket,
        addr:      tuple,
        forwarder: OrderForwarder,
        stats:     BridgeStats,
    ) -> None:
        self._conn      = conn
        self._addr      = addr
        self._forwarder = forwarder
        self._stats     = stats

    # ------------------------------------------------------------------
    def handle(self) -> None:
        logger.info(f"Sender connected from {self._addr}")
        self._conn.settimeout(SOCKET_TIMEOUT_SEC)
        buffer = ""

        try:
            while True:
                try:
                    chunk = self._conn.recv(BUFFER_SIZE)
                except socket.timeout:
                    continue

                if not chunk:
                    logger.info(f"Sender {self._addr} disconnected.")
                    break

                buffer += chunk.decode(ENCODING, errors="replace")

                # Process all complete messages in the buffer
                while MESSAGE_DELIMITER in buffer:
                    line, buffer = buffer.split(MESSAGE_DELIMITER, 1)
                    line = line.strip()
                    if line:
                        self._processLine(line)

        except OSError as exc:
            logger.warning(f"Sender {self._addr} error: {exc}")
        finally:
            try:
                self._conn.close()
            except OSError:
                pass

    # ------------------------------------------------------------------
    def _processLine(self, raw: str) -> None:
        """Parse, validate and forward one order line."""
        self._stats.recordReceived()
        logger.info(f"Received   ← {raw}")

        try:
            order = OrderMessage.fromRaw(raw)
            order.validate()
        except ValueError as exc:
            errMsg = f"ERROR|{exc}"
            logger.warning(f"Invalid order: {exc}")
            self._sendAck(errMsg)
            self._stats.recordFailed()
            return

        success = self._forwarder.forward(raw)
        ack = f"OK|{raw}" if success else f"ERROR|forward_failed"
        self._sendAck(ack)

    def _sendAck(self, message: str) -> None:
        try:
            self._conn.sendall((message + MESSAGE_DELIMITER).encode(ENCODING))
        except OSError:
            pass  # sender may have closed already


# ---------------------------------------------------------------------------
# Bridge Server — listens for Sender connections
# ---------------------------------------------------------------------------

class BridgeServer:
    """
    Main TCP server that accepts Sender connections and spawns handler threads.
    """

    def __init__(
        self,
        listenHost:  str,
        listenPort:  int,
        forwarder:   OrderForwarder,
        stats:       BridgeStats,
    ) -> None:
        self._host      = listenHost
        self._port      = listenPort
        self._forwarder = forwarder
        self._stats     = stats
        self._stopEv    = threading.Event()

    # ------------------------------------------------------------------
    def run(self) -> None:
        serverSock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        serverSock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        serverSock.bind((self._host, self._port))
        serverSock.listen(10)
        serverSock.settimeout(1.0)

        logger.info(
            f"Bridge listening on {self._host}:{self._port}  "
            f"| Forwarding to {self._forwarder._host}:{self._forwarder._port}"
        )

        while not self._stopEv.is_set():
            try:
                conn, addr = serverSock.accept()
            except socket.timeout:
                continue
            except OSError:
                break

            handler = SenderHandler(conn, addr, self._forwarder, self._stats)
            thread  = threading.Thread(
                target=handler.handle,
                name=f"sender-{addr}",
                daemon=True,
            )
            thread.start()

        serverSock.close()
        logger.info("Bridge server stopped.")

    def stop(self) -> None:
        self._stopEv.set()


# ---------------------------------------------------------------------------
# Stats reporter — prints a summary every 30 seconds
# ---------------------------------------------------------------------------

class StatsReporter:
    def __init__(self, stats: BridgeStats, intervalSec: float = 30.0) -> None:
        self._stats       = stats
        self._intervalSec = intervalSec
        self._stopEv      = threading.Event()
        self._thread      = threading.Thread(
            target=self._loop, name="statsReporter", daemon=True
        )

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stopEv.set()

    def _loop(self) -> None:
        while not self._stopEv.wait(self._intervalSec):
            snap = self._stats.snapshot()
            logger.info(
                f"[STATS] uptime={snap['uptimeSeconds']}s  "
                f"received={snap['ordersReceived']}  "
                f"forwarded={snap['ordersForwarded']}  "
                f"failed={snap['ordersFailed']}"
            )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    logger.info("=" * 60)
    logger.info("  MT5 Socket Bridge")
    logger.info(f"  Listen   : {LISTEN_HOST}:{LISTEN_PORT}")
    logger.info(f"  Forward  : {FORWARD_HOST}:{FORWARD_PORT}")
    logger.info("=" * 60)

    stats     = BridgeStats()
    forwarder = OrderForwarder(FORWARD_HOST, FORWARD_PORT, stats)
    server    = BridgeServer(LISTEN_HOST, LISTEN_PORT, forwarder, stats)
    reporter  = StatsReporter(stats)

    reporter.start()

    try:
        server.run()       # blocks until KeyboardInterrupt
    except KeyboardInterrupt:
        logger.info("Shutdown requested — stopping bridge…")
    finally:
        server.stop()
        forwarder.stop()
        reporter.stop()
        logger.info("Bridge stopped. Goodbye.")


if __name__ == "__main__":
    main()
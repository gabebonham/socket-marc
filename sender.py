"""
sender.py
---------
Simulates the MT5 Sender instance.
Connects to the Python bridge and sends orders interactively or in batch mode.

Modes:
    interactive  — prompt to type orders manually (default)
    batch        — sends a predefined list of orders automatically

Usage:
    python sender.py
    python sender.py --mode batch
"""

import os
import sys
import socket
import logging
import time
import argparse

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BRIDGE_HOST: str    = os.getenv("BRIDGE_HOST",    "127.0.0.1")
BRIDGE_PORT: int    = int(os.getenv("BRIDGE_PORT", "5555"))
SOCKET_TIMEOUT: float = 5.0
ENCODING:  str      = "utf-8"
DELIMITER: str      = "\n"

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("sender")

# ---------------------------------------------------------------------------
# Batch orders — edit freely
# ---------------------------------------------------------------------------

BATCH_ORDERS = [
    "BUY|EURUSD|0.10|1.08500|1.08000|1.09000|12345|BatchTest",
    "SELL|GBPUSD|0.05|1.27000|1.27500|1.26500|12345|BatchTest",
    "BUY_LIMIT|USDJPY|0.20|149.500|149.000|150.500|12345|BatchTest",
    "SELL_STOP|AUDUSD|0.10|0.63000|0.63500|0.62000|12345|BatchTest",
    "INVALID_MESSAGE",                          # intentional error test
    "BUY|BTCUSD|0.01|65000.00|64000.00|67000.00|99999|CryptoTest",
]

BATCH_DELAY_SEC: float = 0.5   # delay between batch orders

# ---------------------------------------------------------------------------
# Socket helpers
# ---------------------------------------------------------------------------

def connectToBridge() -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(SOCKET_TIMEOUT)
    sock.connect((BRIDGE_HOST, BRIDGE_PORT))
    logger.info(f"Connected to bridge at {BRIDGE_HOST}:{BRIDGE_PORT}")
    return sock


def sendOrder(sock: socket.socket, order: str) -> str:
    """Send one order and return the ACK string."""
    message = order.strip() + DELIMITER
    sock.sendall(message.encode(ENCODING))
    logger.info(f"Sent  → {order}")

    # Read ACK
    ack = ""
    try:
        while DELIMITER not in ack:
            chunk = sock.recv(1024).decode(ENCODING, errors="replace")
            if not chunk:
                break
            ack += chunk
    except socket.timeout:
        logger.warning("Timeout waiting for ACK.")
        return ""

    ack = ack.strip()
    if ack.startswith("OK"):
        logger.info(f"ACK   ← {ack}")
    else:
        logger.error(f"ACK   ← {ack}")
    return ack


# ---------------------------------------------------------------------------
# Modes
# ---------------------------------------------------------------------------

def runInteractive(sock: socket.socket) -> None:
    print("\n" + "=" * 60)
    print("  Interactive Sender")
    print("  Format: ACTION|SYMBOL|VOLUME|PRICE|SL|TP|MAGIC|COMMENT")
    print("  Example: BUY|EURUSD|0.10|1.08500|1.08000|1.09000|12345|Test")
    print("  Type 'quit' or press Ctrl+C to exit.")
    print("=" * 60 + "\n")

    while True:
        try:
            order = input("Order> ").strip()
        except (KeyboardInterrupt, EOFError):
            print()
            break

        if not order:
            continue
        if order.lower() in ("quit", "exit", "q"):
            break

        sendOrder(sock, order)


def runBatch(sock: socket.socket) -> None:
    print("\n" + "=" * 60)
    print(f"  Batch Sender — {len(BATCH_ORDERS)} orders")
    print("=" * 60 + "\n")

    for order in BATCH_ORDERS:
        sendOrder(sock, order)
        time.sleep(BATCH_DELAY_SEC)

    print("\nBatch complete.")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parseArgs() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="MT5 Bridge Sender")
    parser.add_argument(
        "--mode",
        choices=["interactive", "batch"],
        default="interactive",
        help="Run mode (default: interactive)",
    )
    return parser.parse_args()


def main() -> None:
    args = parseArgs()

    logger.info(f"Sender starting in '{args.mode}' mode")
    logger.info(f"Target bridge: {BRIDGE_HOST}:{BRIDGE_PORT}")

    try:
        sock = connectToBridge()
    except OSError as exc:
        logger.error(f"Cannot connect to bridge: {exc}")
        logger.error("Make sure mt5SocketBridge.py is running first.")
        sys.exit(1)

    try:
        if args.mode == "batch":
            runBatch(sock)
        else:
            runInteractive(sock)
    finally:
        sock.close()
        logger.info("Sender disconnected.")


if __name__ == "__main__":
    main()
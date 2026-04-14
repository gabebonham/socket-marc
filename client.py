"""
receiver.py
-----------
Simulates the MT5 Receiver instance.
Listens on RECEIVER_HOST:RECEIVER_PORT, accepts connections from the Python bridge,
receives forwarded orders, prints them, and sends back an ACK.

Usage:
    python receiver.py
"""

import os
import socket
import logging
import threading

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

RECEIVER_HOST: str = os.getenv("RECEIVER_HOST", "0.0.0.0")
RECEIVER_PORT: int = int(os.getenv("RECEIVER_PORT", "5556"))
BUFFER_SIZE:   int = 4096
ENCODING:      str = "utf-8"
DELIMITER:     str = "\n"

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("receiver")

# ---------------------------------------------------------------------------
# Connection handler
# ---------------------------------------------------------------------------

def handleConnection(conn: socket.socket, addr: tuple) -> None:
    logger.info(f"Bridge connected from {addr}")
    buffer = ""

    try:
        while True:
            chunk = conn.recv(BUFFER_SIZE)
            if not chunk:
                logger.info(f"Bridge {addr} disconnected.")
                break

            buffer += chunk.decode(ENCODING, errors="replace")

            while DELIMITER in buffer:
                line, buffer = buffer.split(DELIMITER, 1)
                line = line.strip()
                if not line:
                    continue

                logger.info(f"Order received  ← {line}")
                processOrder(line)

                ack = f"OK|{line}{DELIMITER}"
                conn.sendall(ack.encode(ENCODING))
                logger.info(f"ACK sent        → OK|{line}")

    except OSError as exc:
        logger.warning(f"Connection error: {exc}")
    finally:
        conn.close()


def processOrder(raw: str) -> None:
    """
    Parse and print the order fields.
    In a real MT5 scenario this would call OrderSend().
    """
    parts = raw.split("|")
    if len(parts) != 8:
        logger.error(f"Malformed order (expected 8 fields): {raw}")
        return

    action, symbol, volume, price, sl, tp, magic, comment = parts
    logger.info(
        f"  ACTION={action}  SYMBOL={symbol}  VOLUME={volume}  PRICE={price}"
        f"  SL={sl}  TP={tp}  MAGIC={magic}  COMMENT={comment}"
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    serverSock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    serverSock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    serverSock.bind((RECEIVER_HOST, RECEIVER_PORT))
    serverSock.listen(5)
    serverSock.settimeout(1.0)

    logger.info(f"Receiver listening on {RECEIVER_HOST}:{RECEIVER_PORT}")
    logger.info("Waiting for bridge connection… (Ctrl+C to stop)")

    try:
        while True:
            try:
                conn, addr = serverSock.accept()
            except socket.timeout:
                continue
            thread = threading.Thread(
                target=handleConnection,
                args=(conn, addr),
                daemon=True,
            )
            thread.start()
    except KeyboardInterrupt:
        logger.info("Receiver stopped.")
    finally:
        serverSock.close()


if __name__ == "__main__":
    main()
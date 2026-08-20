#!/usr/bin/env python3
"""Raw-Ethernet ITCH-wire traffic generator, companion to bench_dpdk_rx.cpp.

Sends the same wire format itch_wire.h encodes/decodes (see encode_add/
encode_delete there), framed directly in Ethernet (no IP/UDP), tagged with
EtherType 0x88b5 - the same constant bench_dpdk_rx.cpp filters on.

Run on a SEPARATE machine on the same L2 segment as the box under test
(same switch/router), not on the box under test itself: that box's target
NIC is bound to vfio-pci, owned by DPDK, invisible to its own kernel
network stack - nothing on that box can send out through it anymore.

No third-party dependencies: raw AF_PACKET socket, stdlib only. Needs
root (raw sockets) and a Linux sender.

Usage:
  sudo python3 tools/itch_traffic_gen.py --iface eth0 \\
      --dst-mac 58:11:22:bb:fc:8e --duration 5 --msgs-per-frame 32
"""

import argparse
import socket
import struct
import sys
import time

ETHERTYPE = 0x88B5
K_STOCK_DIRECTORY = ord("R")
K_ADD = ord("A")
K_DELETE = ord("D")


def mac_str_to_bytes(mac: str) -> bytes:
    return bytes(int(b, 16) for b in mac.split(":"))


def iface_mac(iface: str) -> bytes:
    with open(f"/sys/class/net/{iface}/address") as f:
        return mac_str_to_bytes(f.read().strip())


def encode_stock_directory(locate: int, symbol: bytes) -> bytes:
    assert len(symbol) == 4
    return struct.pack("!BH", K_STOCK_DIRECTORY, locate) + symbol


def encode_add(locate: int, trader: bytes, side: int, price: int, size: int) -> bytes:
    assert len(trader) == 4
    return (
        struct.pack("!B", K_ADD)
        + struct.pack("!H", locate)
        + trader
        + struct.pack("!B", side)
        + struct.pack("!H", price)
        + struct.pack("!I", size)
    )


def build_frame(dst: bytes, src: bytes, payload: bytes) -> bytes:
    return dst + src + struct.pack("!H", ETHERTYPE) + payload


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--iface", required=True, help="sender's own outbound interface")
    ap.add_argument("--dst-mac", required=True, help="target NIC's MAC (box under test)")
    ap.add_argument("--duration", type=float, default=5.0, help="seconds to send")
    ap.add_argument("--msgs-per-frame", type=int, default=32,
                     help="Add messages packed per Ethernet frame (14 bytes each; "
                          "keep msgs*14+14 under your MTU, 1500 by default)")
    args = ap.parse_args()

    dst = mac_str_to_bytes(args.dst_mac)
    src = iface_mac(args.iface)

    s = socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(ETHERTYPE))
    s.bind((args.iface, 0))

    symbol = b"TEST"
    trader = b"TRDR"
    locate = 0

    # Directory frame once, so the receiver's locate table is seeded before
    # any Add arrives - same ordering assumption bench_ingest_rx.cpp's
    # handshake makes, just over raw Ethernet instead of loopback UDP.
    s.send(build_frame(dst, src, encode_stock_directory(locate, symbol)))
    time.sleep(0.05)

    msgs = args.msgs_per_frame
    frame_template = [encode_add(locate, trader, i % 2, 100 + (i % 500), 100) for i in range(msgs)]
    payload = b"".join(frame_template)
    frame = build_frame(dst, src, payload)

    sent_frames = 0
    t_end = time.monotonic() + args.duration
    while time.monotonic() < t_end:
        s.send(frame)
        sent_frames += 1

    print(f"sent {sent_frames} frames, {sent_frames * msgs} orders, "
          f"{msgs} msgs/frame, EtherType 0x{ETHERTYPE:04x}, dst {args.dst_mac}",
          file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())

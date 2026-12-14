from __future__ import annotations

import json
import secrets
import struct
import time
import zlib
from dataclasses import dataclass, field
from typing import Any, Optional

FRAME_MAGIC = b"RN"
HEADER_STRUCT = struct.Struct(">2sBIHHHB")  # 14 bytes
CRC_STRUCT = struct.Struct(">I")  # 4 bytes
FRAME_OVERHEAD = HEADER_STRUCT.size + CRC_STRUCT.size  # 18 bytes

PKT_EVENT = 1
PKT_ACK = 2
PKT_HEARTBEAT = 3
FLAG_COMPRESSED = 0x01


def encode_compact_payload(payload_dict: dict[str, Any]) -> tuple[bytes, int]:
    """Serialize to compact JSON and zlib-compress when beneficial."""
    raw = json.dumps(payload_dict, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    compressed = zlib.compress(raw, level=6)
    if len(compressed) < len(raw):
        return compressed, FLAG_COMPRESSED
    return raw, 0


def decode_compact_payload(data: bytes, flags: int) -> dict[str, Any]:
    raw = zlib.decompress(data) if (flags & FLAG_COMPRESSED) else data
    return json.loads(raw.decode("utf-8"))


def fragment_packet(
    pkt_type: int,
    payload_dict: dict[str, Any],
    mtu: int = 64,
    msg_id: Optional[int] = None,
) -> list[bytes]:
    """Fragment a RescueNet packet into CRC32-protected BLE GATT frames respecting MTU."""
    if mtu <= FRAME_OVERHEAD:
        raise ValueError(f"BLE MTU ({mtu}) must exceed frame overhead ({FRAME_OVERHEAD})")

    body, flags = encode_compact_payload(payload_dict)
    max_chunk = mtu - FRAME_OVERHEAD
    chunks = [body[i : i + max_chunk] for i in range(0, len(body), max_chunk)] or [b""]
    total_frags = len(chunks)
    if total_frags > 65535:
        raise ValueError("Packet too large for BLE framing")

    transfer_id = msg_id if msg_id is not None else secrets.randbits(32)
    frames: list[bytes] = []
    for idx, chunk in enumerate(chunks):
        header = HEADER_STRUCT.pack(
            FRAME_MAGIC,
            pkt_type,
            transfer_id,
            idx,
            total_frags,
            len(chunk),
            flags,
        )
        frame_no_crc = header + chunk
        crc = zlib.crc32(frame_no_crc) & 0xFFFFFFFF
        frames.append(frame_no_crc + CRC_STRUCT.pack(crc))
    return frames


def parse_frame(frame: bytes) -> Optional[tuple[int, int, int, int, int, bytes]]:
    """Validate magic, length, and CRC32. Returns (pkt_type, msg_id, idx, total, flags, chunk)."""
    if len(frame) < FRAME_OVERHEAD:
        return None
    body_part = frame[:-4]
    (expected_crc,) = CRC_STRUCT.unpack(frame[-4:])
    actual_crc = zlib.crc32(body_part) & 0xFFFFFFFF
    if actual_crc != expected_crc:
        return None

    magic, pkt_type, msg_id, idx, total, plen, flags = HEADER_STRUCT.unpack(
        body_part[: HEADER_STRUCT.size]
    )
    if magic != FRAME_MAGIC or total == 0 or idx >= total:
        return None
    chunk = body_part[HEADER_STRUCT.size :]
    if len(chunk) != plen:
        return None
    return pkt_type, msg_id, idx, total, flags, chunk


@dataclass
class _ReassemblyEntry:
    pkt_type: int
    total_frags: int
    flags: int
    created_at: float = field(default_factory=time.monotonic)
    chunks: dict[int, bytes] = field(default_factory=dict)


class BLEFrameReassembler:
    """Reassembles out-of-order BLE GATT fragments with CRC verification and transfer timeouts."""

    def __init__(self, timeout_sec: float = 30.0) -> None:
        self.timeout_sec = timeout_sec
        self._buffers: dict[tuple[str, int], _ReassemblyEntry] = {}

    def purge_expired(self) -> int:
        now = time.monotonic()
        expired_keys = [
            key
            for key, entry in self._buffers.items()
            if (now - entry.created_at) > self.timeout_sec
        ]
        for key in expired_keys:
            del self._buffers[key]
        return len(expired_keys)

    def feed_frame(self, sender_key: str, frame: bytes) -> Optional[tuple[int, dict[str, Any], int]]:
        """Process one BLE frame. Returns (pkt_type, decoded_dict, total_bytes) when complete."""
        self.purge_expired()
        parsed = parse_frame(frame)
        if parsed is None:
            return None
        pkt_type, msg_id, idx, total, flags, chunk = parsed
        key = (sender_key, msg_id)

        entry = self._buffers.get(key)
        if entry is None:
            entry = _ReassemblyEntry(pkt_type=pkt_type, total_frags=total, flags=flags)
            self._buffers[key] = entry

        entry.chunks[idx] = chunk
        if len(entry.chunks) < entry.total_frags:
            return None

        # Complete! Reassemble in index order
        del self._buffers[key]
        ordered = b"".join(entry.chunks[i] for i in range(entry.total_frags))
        try:
            decoded = decode_compact_payload(ordered, entry.flags)
            total_wire_bytes = len(ordered) + (entry.total_frags * FRAME_OVERHEAD)
            return entry.pkt_type, decoded, total_wire_bytes
        except Exception:
            return None

#!/usr/bin/env python3
"""Generate compact binary UCA collation weight table from Unicode DUCET.

Reads the system Unicode Collation Element Table (allkeys.txt, published by
Unicode, Inc. under the Unicode License) and packs it into a compact,
deterministic little-endian binary blob at src/collation/uca_ducet.bin.

Binary format (all integers little-endian):
  Header (32 bytes):
    magic:             [u8; 8] = b"ROOUCA01"
    single_1ce_count:  u32     (sorted (cp: u32, ce: u32) pairs)
    single_multi_count:u32     (sorted (cp: u32, offset_len: u32) pairs)
    multi_ce_count:    u32     (flat u32 CE pool)
    contraction_count: u32     (sorted contraction records)
    contr_cp_count:    u32     (flat u32 codepoint sequences for contractions)
    contr_ce_count:    u32     (flat u32 CE pool for contractions)
  Sections (immediately following header):
    1. ascii_ce:       [u32; 128]  (fast-path CEs for U+0000..=U+007F)
    2. single_1ce:     [(u32, u32); single_1ce_count]  (cp, packed_ce)
    3. single_multi:   [(u32, u32); single_multi_count] (cp, (offset << 8) | len)
    4. multi_ces:      [u32; multi_ce_count]
    5. contractions:   [(u32, u32, u32); contraction_count]
                       (first_cp, (cp_off << 8) | cp_len, (ce_off << 8) | ce_len)
    6. contr_cps:      [u32; contr_cp_count]  (remaining codepoints after first_cp)
    7. contr_ces:      [u32; contr_ce_count]

Packed CE (u32):
  bits 16..32 : primary   (u16, 0..=0xFFFF)
  bits  6..16 : secondary (u16, 0..=0x03FF)
  bits  0.. 6 : tertiary  (u8,  0..=0x003F)
"""

import os
import re
import struct
import sys

ALLKEYS_CANDIDATES = [
    "/usr/share/perl/5.38.2/Unicode/Collate/allkeys.txt",
    "/usr/share/perl/5.36.0/Unicode/Collate/allkeys.txt",
    "/usr/share/perl5/Unicode/Collate/allkeys.txt",
]

CE_RE = re.compile(r"\[[.*]([0-9A-Fa-f]{4})\.([0-9A-Fa-f]{4})\.([0-9A-Fa-f]{4})\]")


def pack_ce(p: int, s: int, t: int) -> int:
    assert 0 <= p <= 0xFFFF, f"primary out of range: {p:#x}"
    assert 0 <= s <= 0x03FF, f"secondary out of range: {s:#x}"
    assert 0 <= t <= 0x003F, f"tertiary out of range: {t:#x}"
    return (p << 16) | (s << 6) | t


def find_allkeys() -> str:
    if len(sys.argv) > 1:
        return sys.argv[1]
    for path in ALLKEYS_CANDIDATES:
        if os.path.exists(path):
            return path
    raise FileNotFoundError("Could not locate Unicode Collate allkeys.txt")


def main() -> None:
    src_path = find_allkeys()
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    out_path = os.path.join(repo_root, "src", "collation", "uca_ducet.bin")
    os.makedirs(os.path.dirname(out_path), exist_ok=True)

    ascii_ce = [0] * 128
    single_1ce = []
    single_multi = []
    multi_ces = []
    contractions_raw = []

    with open(src_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.split("#", 1)[0].strip()
            if not line or line.startswith("@") or ";" not in line:
                continue
            lhs, rhs = line.split(";", 1)
            cps = [int(tok, 16) for tok in lhs.split()]
            ces = [
                pack_ce(int(p, 16), int(s, 16), int(t, 16))
                for p, s, t in CE_RE.findall(rhs)
            ]
            if not cps or not ces:
                continue

            if len(cps) == 1:
                cp = cps[0]
                if cp < 128:
                    assert len(ces) == 1, f"ASCII cp {cp:#x} has multiple CEs"
                    ascii_ce[cp] = ces[0]
                if len(ces) == 1:
                    single_1ce.append((cp, ces[0]))
                else:
                    assert len(ces) < 256
                    off = len(multi_ces)
                    multi_ces.extend(ces)
                    single_multi.append((cp, (off << 8) | len(ces)))
            else:
                contractions_raw.append((cps, ces))

    single_1ce.sort(key=lambda x: x[0])
    single_multi.sort(key=lambda x: x[0])
    # Sort contractions by (first_cp, -len(cps), rest_cps) so longest match comes first
    contractions_raw.sort(key=lambda x: (x[0][0], -len(x[0]), x[0][1:]))

    contractions = []
    contr_cps = []
    contr_ces = []
    for cps, ces in contractions_raw:
        rest = cps[1:]
        assert len(rest) < 256 and len(ces) < 256
        cp_off = len(contr_cps)
        contr_cps.extend(rest)
        ce_off = len(contr_ces)
        contr_ces.extend(ces)
        contractions.append(
            (cps[0], (cp_off << 8) | len(rest), (ce_off << 8) | len(ces))
        )

    buf = bytearray()
    buf.extend(
        struct.pack(
            "<8s6I",
            b"ROOUCA01",
            len(single_1ce),
            len(single_multi),
            len(multi_ces),
            len(contractions),
            len(contr_cps),
            len(contr_ces),
        )
    )
    for ce in ascii_ce:
        buf.extend(struct.pack("<I", ce))
    for cp, ce in single_1ce:
        buf.extend(struct.pack("<II", cp, ce))
    for cp, off_len in single_multi:
        buf.extend(struct.pack("<II", cp, off_len))
    for ce in multi_ces:
        buf.extend(struct.pack("<I", ce))
    for first_cp, cp_ref, ce_ref in contractions:
        buf.extend(struct.pack("<III", first_cp, cp_ref, ce_ref))
    for cp in contr_cps:
        buf.extend(struct.pack("<I", cp))
    for ce in contr_ces:
        buf.extend(struct.pack("<I", ce))

    with open(out_path, "wb") as f:
        f.write(buf)

    print(
        f"Wrote {out_path} ({len(buf):,} bytes): "
        f"1ce={len(single_1ce)}, multi={len(single_multi)} ({len(multi_ces)} CEs), "
        f"contractions={len(contractions)}"
    )


if __name__ == "__main__":
    main()

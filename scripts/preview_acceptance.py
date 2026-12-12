#!/usr/bin/env python3
"""Build the acceptance-style resource fork and verify preview budgets.

This script is the executable specification check for the preview feature:

* builds a small-directory ``.rsrc`` containing
  - one valid ``'dcmp'`` ID 0 resource with ~6 MiB compressed / ~12 MiB
    decoded data: a handful of stored prefix literals, one multi-MiB
    difference-encoded 16-bit integer sequence with varying deltas, and a
    suffix of backreferences to the prefix literals;
  - one tail-corrupted ``'dcmp'`` ID 0 resource;
* runs rsrcfork.preview preparation and checks the artifact is <= 8 MiB;
* spawns a FRESH Python process per probe (scripts/preview_probe.py) with
  counting streams and asserts every <= 4 KiB window matches the full decode
  and that the two streams hand the library at most 256 KiB total;
* checks that the corrupted resource is refused in a fresh process even for a
  prefix range, while the valid sibling (and same-process recovery) works.

Run:  python3 scripts/preview_acceptance.py [output_dir]
"""

import json
import struct
import subprocess
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

import rsrcfork  # noqa: E402
from rsrcfork import preview as pv  # noqa: E402
from rsrcfork.compress import common as cc  # noqa: E402

PREV_TYPE = b"PREV"
PREV_ID = 0
CORP_TYPE = b"CORP"
CORP_ID = 0

MIB = 1024 * 1024
BUDGET_BYTES = 256 * 1024
ARTIFACT_LIMIT = 8 * MIB
WINDOW = 4096

# Number of 16-bit differences in the giant sequence: exactly 6 MiB of
# compressed difference bytes and 2 + 2*N decoded bytes (~12 MiB).
BIG_DIFF_COUNT = 6 * MIB

HEADER_STRUCT = struct.Struct(">IIII112s128s")
DATA_HEADER_STRUCT = struct.Struct(">I")
MAP_HEADER_STRUCT = struct.Struct(">16x4x2xHHH")
TYPE_LIST_HEADER_STRUCT = struct.Struct(">H")
TYPE_ENTRY_STRUCT = struct.Struct(">4sHH")
REF_STRUCT = struct.Struct(">hHI4x")
COMPRESSED_HEADER_STRUCT = struct.Struct(">4sHHI6s")
TYPE8_REMAINDER_STRUCT = struct.Struct(">BBhH")


def write_varint(value: int) -> bytes:
	"""Encode an integer with the dcmp0 variable-length integer format."""
	if value == 0xFF or value == 0xFFFFFFFFFFFFFFFF:
		raise ValueError("unexpected")
	if -128 <= value <= 127 and value not in (-1,):
		# Note: -1 encodes as 0xff which is the extended marker, so callers
		# must not use a bare -1 in a one-byte varint position.
		return bytes([value & 0xFF])
	if -(1 << 31) <= value <= (1 << 31) - 1:
		return b"\xff" + int(value).to_bytes(4, "big", signed=True)
	raise ValueError(f"varint out of range: {value}")


def build_big_dcmp0() -> tuple[bytes, dict]:
	"""Return (raw resource data, layout metadata) for the big valid resource."""

	body = bytearray()

	# --- Prefix: 64 stored literals (even lengths, distinctive content) ----
	# Indices 0..39 are addressable by the 1-byte backref form (tags 0x23..0x4a);
	# indices 40..63 require the 2-byte form (bias 0x28) and index 50 is also
	# exercised through the 3-byte form.
	prefix_literals: list[bytes] = []
	prefix_dec = 0
	for i in range(64):
		length = 2 * (1 + (i % 15))  # 2 .. 30 bytes, always even
		lit = bytes([0x40 + (i & 0x3f), 0x80 + (i % 64)]) * (length // 2)
		lit = lit[:length]
		prefix_literals.append(lit)
		count_div2 = length // 2
		if count_div2 <= 15:
			body.append(0x10 | count_div2)  # tag 0x11..0x1f: length in low nibble, store
		else:
			body.append(0x10)               # tag 0x10: length in following byte
			body.append(count_div2)
		body.extend(lit)
		prefix_dec += length

	# --- Giant kind 0x04 difference-encoded 16-bit sequence ----------------
	seq_start_dec = prefix_dec
	body.extend(b"\xfe\x04")
	body.extend(write_varint(0))  # initial value 0
	body.extend(write_varint(BIG_DIFF_COUNT))

	# Deterministic varying signed-byte deltas (LCG), including large swings
	# and 16-bit wraparound.  Emit the raw diff bytes directly.
	seed = 0x12345678
	diff_bytes = bytearray(BIG_DIFF_COUNT)
	for i in range(BIG_DIFF_COUNT):
		seed = (seed * 1103515245 + 12345) & 0xFFFFFFFF
		raw = (seed >> 16) & 0xFF
		diff_bytes[i] = raw  # decoder interprets this byte as signed int8
	body.extend(diff_bytes)
	seq_output = 2 + 2 * BIG_DIFF_COUNT
	boundary_dec = seq_start_dec + seq_output

	# --- Suffix: backreferences to the prefix literals ---------------------
	suffix_start_comp = len(body)
	ref_count = 4000
	for i in range(ref_count):
		idx = i % 64
		if idx < 0x28:
			# 1-byte form: tag = 0x23 + index (addresses list indices 0..39)
			body.append(0x23 + idx)
		else:
			# 2-byte form for indices 40..63: table_index = 0x28 + value
			value = idx - 0x28
			body.append(0x20)
			body.append(value)
		# The reference output length equals the referenced literal length.
	# Add a handful of 3-byte-form references to high indices explicitly.
	for idx in (40, 47, 50, 63):
		body.append(0x22)
		body.extend((idx - 0x28).to_bytes(2, "big", signed=False))

	body.append(0xFF)  # end marker

	suffix_dec = sum(len(prefix_literals[i % 64]) for i in range(ref_count))
	suffix_dec += sum(len(prefix_literals[idx]) for idx in (40, 47, 50, 63))
	total_dec = prefix_dec + seq_output + suffix_dec

	remainder = TYPE8_REMAINDER_STRUCT.pack(18, 3, 0, 0)  # frac, expansion, dcmp id 0, reserved
	header = COMPRESSED_HEADER_STRUCT.pack(
		cc.COMPRESSED_SIGNATURE, 0x0012, cc.COMPRESSED_TYPE_8, total_dec, remainder
	)
	raw = header + bytes(body)

	meta = {
		"prefix_dec": prefix_dec,
		"seq_start_dec": seq_start_dec,
		"boundary_dec": boundary_dec,
		"total_dec": total_dec,
		"big_diff_count": BIG_DIFF_COUNT,
		"raw_len": len(raw),
		"compressed_body_len": len(body),
	}
	return raw, meta


def build_corrupt_dcmp0() -> bytes:
	"""A dcmp0 resource whose tail (difference data + end marker) is cut off."""

	body = bytearray()
	# One stored literal so the stream has valid state before the bad part.
	lit = b"CORP"  # length 4 -> count_div2=2, tag 0x12
	body.append(0x12)
	body.extend(lit)

	# Kind 0x04 sequence claiming 300,000 differences.
	body.extend(b"\xfe\x04")
	body.extend(write_varint(0x1000))
	body.extend(write_varint(300_000))
	# Provide only 123 bytes of the 300,000 diff bytes, then stop (truncated).
	body.extend(bytes((i * 37) & 0xFF for i in range(123)))
	# No end marker: the decoder hits EOF while reading diff bytes.

	total_declared = len(lit) + 2 + 2 * 300_000
	remainder = TYPE8_REMAINDER_STRUCT.pack(18, 3, 0, 0)
	header = COMPRESSED_HEADER_STRUCT.pack(
		cc.COMPRESSED_SIGNATURE, 0x0012, cc.COMPRESSED_TYPE_8, total_declared, remainder
	)
	return header + bytes(body)


def write_rsrc(path: Path, resources: list[tuple[bytes, int, int, bytes]]) -> None:
	"""Write a minimal but spec-valid .rsrc resource file."""

	data_offset = HEADER_STRUCT.size  # 256
	data_section = bytearray()
	data_entries: list[tuple[bytes, int, int]] = []  # type, id, data offset in data section
	for rtype, rid, attrs, raw in resources:
		off = len(data_section)
		data_section.extend(DATA_HEADER_STRUCT.pack(len(raw)))
		data_section.extend(raw)
		data_entries.append((rtype, rid, off))

	map_offset = data_offset + len(data_section)

	# Group references by type, preserving first-seen type order.
	type_order: list[bytes] = []
	by_type: dict[bytes, list[tuple[int, int]]] = {}
	for rtype, rid, off in data_entries:
		if rtype not in by_type:
			by_type[rtype] = []
			type_order.append(rtype)
		# Reference name offset is 0xffff (no name); attributes live in the
		# top byte of the packed attributes+data-offset word.
		attrs = rsrcfork.ResourceAttrs.resCompressed.value
		by_type[rtype].append((rid, (attrs << 24) | (off & 0xFFFFFF)))

	map_header_size = MAP_HEADER_STRUCT.size  # 28
	type_list = bytearray()
	type_list.extend(TYPE_LIST_HEADER_STRUCT.pack(len(type_order) - 1))

	# Type entry table (fixed 8 bytes per type); reflist offsets are patched in
	# after the reference-list layout is known.
	type_entry_table = bytearray()
	for rtype in type_order:
		type_entry_table.extend(TYPE_ENTRY_STRUCT.pack(rtype, len(by_type[rtype]) - 1, 0))

	reflist_base = 2 + len(type_entry_table)  # offset from type-list start
	ref_blob = bytearray()
	reflist_offsets: dict[bytes, int] = {}
	cursor = reflist_base
	for rtype in type_order:
		reflist_offsets[rtype] = cursor
		for rid, attr_data in by_type[rtype]:
			# The trailing 4x in STRUCT_RESOURCE_REFERENCE is the in-memory
			# handle field, written as zero padding by the struct itself.
			ref_blob.extend(REF_STRUCT.pack(rid, 0xFFFF, attr_data))
		cursor += 12 * len(by_type[rtype])

	patched_type_entries = bytearray()
	for rtype in type_order:
		patched_type_entries.extend(
			TYPE_ENTRY_STRUCT.pack(rtype, len(by_type[rtype]) - 1, reflist_offsets[rtype])
		)
	type_list.extend(patched_type_entries)
	type_list.extend(ref_blob)

	# Empty name list immediately follows the type/reference lists.
	name_list_offset_in_map = map_header_size + len(type_list)
	map_header = MAP_HEADER_STRUCT.pack(
		0,  # resource file attributes
		map_header_size,  # type list offset relative to map start
		name_list_offset_in_map,  # name list offset relative to map start
	)
	map_blob = map_header + bytes(type_list)

	header = HEADER_STRUCT.pack(
		data_offset,
		map_offset,
		len(data_section),
		len(map_blob),
		b"\x00" * 112,
		b"\x00" * 128,
	)
	with open(path, "wb") as f:
		f.write(header)
		f.write(data_section)
		f.write(map_blob)


def run_probe(mode: str, args: list[str]) -> dict:
	cmd = [sys.executable, str(REPO_ROOT / "scripts" / "preview_probe.py"), mode] + args
	proc = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
	for line in proc.stdout.splitlines():
		if line.startswith("RESULT "):
			return json.loads(line[len("RESULT "):])
	print("PROBE STDOUT:", proc.stdout)
	print("PROBE STDERR:", proc.stderr)
	raise RuntimeError(f"probe {mode} failed with exit code {proc.returncode}")


def main() -> int:
	out_dir = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(tempfile.mkdtemp(prefix="rsrcfork-preview-acceptance-"))
	out_dir.mkdir(parents=True, exist_ok=True)
	rsrc_path = out_dir / "acceptance.rsrc"
	prep_path = out_dir / "acceptance.prep"
	expected_path = out_dir / "big.expected"

	big_raw, meta = build_big_dcmp0()
	corp_raw = build_corrupt_dcmp0()
	attrs = rsrcfork.ResourceAttrs.resCompressed.value
	write_rsrc(rsrc_path, [
		(PREV_TYPE, PREV_ID, attrs, big_raw),
		(CORP_TYPE, CORP_ID, attrs, corp_raw),
	])

	# Reference full decode of the big resource for byte-exact comparison.
	expected_big = rsrcfork.compress.decompress(big_raw)
	assert len(expected_big) == meta["total_dec"], (len(expected_big), meta["total_dec"])
	expected_path.write_bytes(expected_big)

	print(f"output dir: {out_dir}")
	print(f"rsrc size: {rsrc_path.stat().st_size} bytes")
	print(f"big raw compressed: {meta['raw_len']} ({meta['raw_len'] / MIB:.2f} MiB); "
		  f"declared/actual decoded: {meta['total_dec']} ({meta['total_dec'] / MIB:.2f} MiB)")
	print(f"layout: prefix={meta['prefix_dec']}, seq_start={meta['seq_start_dec']}, "
		  f"boundary={meta['boundary_dec']}")

	# Preparation (in-process) and artifact size check.
	prep = pv.prepare_preview(
		str(rsrc_path),
		[(PREV_TYPE, PREV_ID), (CORP_TYPE, CORP_ID)],
		artifact_path=str(prep_path),
	)
	for info in prep.infos():
		print("PREP:", info)
	art_size = prep_path.stat().st_size
	print(f"artifact size: {art_size} bytes ({art_size / MIB:.3f} MiB), limit {ARTIFACT_LIMIT}")
	assert art_size <= ARTIFACT_LIMIT, "artifact exceeds 8 MiB"
	big_info = prep.status((PREV_TYPE, PREV_ID))
	corp_info = prep.status((CORP_TYPE, CORP_ID))
	assert big_info.queryable and big_info.length == meta["total_dec"]
	assert not corp_info.queryable and corp_info.error_category == pv.ERROR_TRUNCATED, corp_info

	# Probe windows: middle-late sequence, late sequence, cross-boundary.
	p = meta["prefix_dec"]
	b = meta["boundary_dec"]
	n = meta["big_diff_count"]
	windows = {
		"seq-mid": (p + 2 + 2 * (n // 2) - WINDOW // 2, p + 2 + 2 * (n // 2) + WINDOW // 2),
		"seq-late": (p + 2 + 2 * (n - 200_000) - WINDOW // 2, p + 2 + 2 * (n - 200_000) + WINDOW // 2),
		"cross-boundary": (b - WINDOW // 2, b + WINDOW // 2),
		"seq-early": (p + 2 + 2 * 100_000 - WINDOW // 2, p + 2 + 2 * 100_000 + WINDOW // 2),
	}
	failures = 0
	for name, (start, end) in windows.items():
		assert 0 <= start < end <= meta["total_dec"], (name, start, end)
		res = run_probe("range", [
			str(rsrc_path), str(prep_path), str(expected_path),
			PREV_TYPE.hex(), str(PREV_ID), str(start), str(end),
		])
		total = res.get("total_bytes", 10**9)
		ok = res.get("match") and total <= BUDGET_BYTES
		print(f"PROBE {name:16s} [{start},{end}) match={res.get('match')} "
			  f"rsrc={res.get('rsrc_bytes')} prep={res.get('prep_bytes')} total={total} "
			  f"budget={'OK' if total <= BUDGET_BYTES else 'EXCEEDED'} -> {'PASS' if ok else 'FAIL'}")
		if not ok:
			failures += 1
			print("   ", json.dumps(res, sort_keys=True)[:500])

	# Fresh process must refuse the corrupted resource even for a prefix range.
	bad_res = run_probe("bad", [
		str(rsrc_path), str(prep_path), CORP_TYPE.hex(), str(CORP_ID), "0", "4096",
	])
	print("BAD PROBE:", json.dumps(bad_res, sort_keys=True)[:400])
	if not (bad_res.get("mode") == "bad" and bad_res.get("category") == "truncated"
			and CORP_TYPE.hex() in json.dumps(bad_res)):
		failures += 1

	# Same process: bad error then valid window succeeds within budget.
	ws, we = windows["cross-boundary"]
	sib = run_probe("sibling", [
		str(rsrc_path), str(prep_path),
		CORP_TYPE.hex(), str(CORP_ID),
		PREV_TYPE.hex(), str(PREV_ID),
		str(expected_path), str(ws), str(we),
	])
	print("SIBLING PROBE:", json.dumps(sib, sort_keys=True)[:500])
	if not (sib.get("bad", {}).get("raised") and sib.get("good", {}).get("match")
			and sib.get("good_total_bytes", 10**9) <= BUDGET_BYTES):
		failures += 1

	if failures:
		print(f"ACCEPTANCE FAILED: {failures} check(s)")
		return 1
	print("ACCEPTANCE PASSED")
	return 0


if __name__ == "__main__":
	sys.exit(main())

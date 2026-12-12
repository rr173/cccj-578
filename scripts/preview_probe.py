#!/usr/bin/env python3
"""Subprocess driver for rsrcfork preview acceptance checks.

This script is run in a *fresh* Python process by scripts/preview_acceptance.py.
It wraps the two input files in counting streams (only bytes returned to the
library through ``read`` are counted), opens a PreviewReader, performs one
range query, and prints a single JSON result line.

Modes:
  range   : read one [start, end) window of a key and compare with an
            expected full-decode file; report stream byte counts.
  bad     : attempt to read any range of a resource whose preparation failed;
            report the persisted error.
  sibling : read the bad resource (must fail), then read a valid resource
            window in the same process (must succeed).
"""

import json
import sys
import traceback
from pathlib import Path

SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(SRC))

from rsrcfork import preview as pv  # noqa: E402


class CountingStream(object):
	"""Seekable binary stream wrapper that counts bytes handed to callers."""

	def __init__(self, path: str) -> None:
		self._f = open(path, "rb")
		self.bytes_read = 0
		self.read_calls = 0

	def read(self, size: int = -1) -> bytes:
		data = self._f.read(size)
		self.read_calls += 1
		self.bytes_read += len(data)
		return data

	def seek(self, offset: int, whence: int = 0) -> int:
		return self._f.seek(offset, whence)

	def tell(self) -> int:
		return self._f.tell()

	def seekable(self) -> bool:
		return True

	def readable(self) -> bool:
		return True

	def close(self) -> None:
		self._f.close()


def key_from_hex(type_hex: str, id_str: str) -> pv.ResourceKey:
	return pv.ResourceKey(bytes.fromhex(type_hex), int(id_str))


def run_range(argv: list) -> int:
	rsrc_path, prep_path, expected_path, type_hex, id_str, start_s, end_s = argv
	key = key_from_hex(type_hex, id_str)
	start, end = int(start_s), int(end_s)
	expected = Path(expected_path).read_bytes()

	rsrc_c = CountingStream(rsrc_path)
	prep_c = CountingStream(prep_path)
	try:
		reader = pv.PreviewReader(rsrc_c, prep_c)
		got = reader.read_range(key, start, end)
		expected_slice = expected[start:end]
		result = {
			"mode": "range",
			"key": [key.type.hex(), key.id],
			"range": [start, end],
			"match": got == expected_slice,
			"got_len": len(got),
			"expected_len": len(expected_slice),
			"rsrc_bytes": rsrc_c.bytes_read,
			"prep_bytes": prep_c.bytes_read,
			"total_bytes": rsrc_c.bytes_read + prep_c.bytes_read,
			"rsrc_read_calls": rsrc_c.read_calls,
			"prep_read_calls": prep_c.read_calls,
		}
	except Exception as e:  # noqa: BLE001 - report any failure as JSON
		result = {
			"mode": "range",
			"error": f"{type(e).__name__}: {e}",
			"traceback": traceback.format_exc(),
			"rsrc_bytes": rsrc_c.bytes_read,
			"prep_bytes": prep_c.bytes_read,
			"total_bytes": rsrc_c.bytes_read + prep_c.bytes_read,
		}
	finally:
		rsrc_c.close()
		prep_c.close()
	print("RESULT " + json.dumps(result, sort_keys=True))
	return 0 if result.get("match") else 2


def run_bad(argv: list) -> int:
	rsrc_path, prep_path, type_hex, id_str, start_s, end_s = argv
	key = key_from_hex(type_hex, id_str)
	start, end = int(start_s), int(end_s)
	rsrc_c = CountingStream(rsrc_path)
	prep_c = CountingStream(prep_path)
	try:
		reader = pv.PreviewReader(rsrc_c, prep_c)
		try:
			data = reader.read_range(key, start, end)
			result = {"mode": "bad", "unexpected_data_len": len(data), "total_bytes": rsrc_c.bytes_read + prep_c.bytes_read}
		except pv.ResourcePreviewError as e:
			result = {
				"mode": "bad",
				"error_type": type(e).__name__,
				"category": e.category_name,
				"message": str(e),
				"names_key": [e.key.type.hex(), e.key.id],
				"total_bytes": rsrc_c.bytes_read + prep_c.bytes_read,
			}
		except Exception as e:  # noqa: BLE001
			result = {"mode": "bad", "unexpected_error": f"{type(e).__name__}: {e}"}
	finally:
		rsrc_c.close()
		prep_c.close()
	print("RESULT " + json.dumps(result, sort_keys=True))
	return 0


def run_sibling(argv: list) -> int:
	rsrc_path, prep_path, bad_type, bad_id, good_type, good_id, expected_path, start_s, end_s = argv
	bad_key = key_from_hex(bad_type, bad_id)
	good_key = key_from_hex(good_type, good_id)
	start, end = int(start_s), int(end_s)
	expected = Path(expected_path).read_bytes()

	rsrc_c = CountingStream(rsrc_path)
	prep_c = CountingStream(prep_path)
	try:
		reader = pv.PreviewReader(rsrc_c, prep_c)
		bad_result = {}
		try:
			reader.read_range(bad_key, 0, min(4096, end))
			bad_result = {"raised": False}
		except pv.ResourcePreviewError as e:
			bad_result = {"raised": True, "category": e.category_name, "message": str(e)}
		good_bytes_before = (rsrc_c.bytes_read, prep_c.bytes_read)
		try:
			got = reader.read_range(good_key, start, end)
			good_result = {"match": got == expected[start:end], "len": len(got)}
		except Exception as e:  # noqa: BLE001
			good_result = {"match": False, "error": f"{type(e).__name__}: {e}"}
		good_counts = (rsrc_c.bytes_read - good_bytes_before[0], prep_c.bytes_read - good_bytes_before[1])
		result = {
			"mode": "sibling",
			"bad": bad_result,
			"good": good_result,
			"good_rsrc_bytes": good_counts[0],
			"good_prep_bytes": good_counts[1],
			"good_total_bytes": good_counts[0] + good_counts[1],
		}
	finally:
		rsrc_c.close()
		prep_c.close()
	print("RESULT " + json.dumps(result, sort_keys=True))
	return 0


def main() -> int:
	if len(sys.argv) < 2:
		print("usage: preview_probe.py {range|bad|sibling} ...", file=sys.stderr)
		return 2
	mode = sys.argv[1]
	args = sys.argv[2:]
	if mode == "range":
		return run_range(args)
	if mode == "bad":
		return run_bad(args)
	if mode == "sibling":
		return run_sibling(args)
	print(f"unknown mode {mode!r}", file=sys.stderr)
	return 2


if __name__ == "__main__":
	sys.exit(main())

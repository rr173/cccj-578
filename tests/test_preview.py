"""Tests for rsrcfork.preview: preparation artifacts and bounded range reads."""

import io
import os
import pathlib
import struct
import subprocess
import sys
import tempfile
import typing
import unittest

import rsrcfork
from rsrcfork import preview as pv
from rsrcfork.compress import common as cc
from rsrcfork.compress import dcmp0 as dcmp0mod

DATA_DIR = pathlib.Path(__file__).parent / "data"
COMPRESSED_FINDER = DATA_DIR / "compress" / "compressed" / "Finder.rsrc"
COMPRESSED_SYSTEM = DATA_DIR / "compress" / "compressed" / "System.rsrc"

MIB = 1024 * 1024


# ---------------------------------------------------------------------------
# Minimal resource-file writer and dcmp0 bytecode builders for test fixtures.
# ---------------------------------------------------------------------------

_HDR = struct.Struct(">IIII112s128s")
_DATA_HDR = struct.Struct(">I")
_MAP_HDR = struct.Struct(">16x4x2xHHH")
_TYPE_LIST_HDR = struct.Struct(">H")
_TYPE_ENTRY = struct.Struct(">4sHH")
_REF = struct.Struct(">hHI4x")
_COMP_HDR = struct.Struct(">4sHHI6s")
_TYPE8_REM = struct.Struct(">BBhH")


def varint(value: int) -> bytes:
	if -128 <= value <= 127 and value != -1:
		return bytes([value & 0xFF])
	return b"\xff" + int(value).to_bytes(4, "big", signed=True)


def make_compressed_dcmp0(body: bytes, declared_length: typing.Optional[int] = None) -> bytes:
	"""Wrap a dcmp0 body (bytes after the 18-byte header) in a type-8 header."""
	if declared_length is None:
		info = cc.CompressedType8HeaderInfo(0x12, cc.COMPRESSED_TYPE_8, 0, 0, 0, 0)
		inner = b"".join(dcmp0mod.decompress_stream_inner(info, io.BytesIO(body)))
		declared_length = len(inner)
	rem = _TYPE8_REM.pack(18, 3, 0, 0)
	hdr = _COMP_HDR.pack(cc.COMPRESSED_SIGNATURE, 0x0012, cc.COMPRESSED_TYPE_8, declared_length, rem)
	return hdr + body


def write_rsrc_file(path: pathlib.Path, resources: typing.Sequence[typing.Tuple[bytes, int, int, bytes]]) -> None:
	"""Write a small valid .rsrc containing the given (type, id, attr byte, raw)."""
	data_offset = _HDR.size
	data = bytearray()
	entries = []
	for rtype, rid, attrs, raw in resources:
		off = len(data)
		data.extend(_DATA_HDR.pack(len(raw)))
		data.extend(raw)
		entries.append((rtype, rid, attrs, off))

	map_offset = data_offset + len(data)
	types: typing.List[bytes] = []
	by_type: typing.Dict[bytes, typing.List[typing.Tuple[int, int]]] = {}
	for rtype, rid, attrs, off in entries:
		by_type.setdefault(rtype, [])
		if rtype not in types:
			types.append(rtype)
		by_type[rtype].append((rid, (attrs << 24) | (off & 0xFFFFFF)))

	map_header_size = _MAP_HDR.size
	type_list = bytearray(_TYPE_LIST_HDR.pack(len(types) - 1))
	type_table = bytearray()
	for rtype in types:
		type_table.extend(_TYPE_ENTRY.pack(rtype, len(by_type[rtype]) - 1, 0))
	ref_base = 2 + len(type_table)
	refs = bytearray()
	offsets: typing.Dict[bytes, int] = {}
	cursor = ref_base
	for rtype in types:
		offsets[rtype] = cursor
		for rid, attr_data in by_type[rtype]:
			refs.extend(_REF.pack(rid, 0xFFFF, attr_data))
		cursor += 12 * len(by_type[rtype])
	for rtype in types:
		type_list.extend(_TYPE_ENTRY.pack(rtype, len(by_type[rtype]) - 1, offsets[rtype]))
	type_list.extend(refs)
	name_off = map_header_size + len(type_list)
	map_blob = _MAP_HDR.pack(0, map_header_size, name_off) + bytes(type_list)
	header = _HDR.pack(data_offset, map_offset, len(data), len(map_blob), b"\0" * 112, b"\0" * 128)
	path.write_bytes(header + bytes(data) + map_blob)


def valid_small_body() -> bytes:
	"""A dcmp0 body exercising literals, diff sequences, and all ref forms."""
	body = bytearray()
	# Two stored 4-byte literals: indices 0 and 1 (tag 0x12: count_div2=2).
	body += b"\x12AAAA"
	body += b"\x12BBBB"
	# A non-stored literal (tag 0x04 -> length 8).
	body += b"\x04" + b"unstore!"
	# Kind 0x04 diff16 sequence: initial 0x0100, three differences.
	body += b"\xfe\x04" + varint(0x0100) + varint(3)
	body += bytes([0x01, 0x02, 0xFE])  # +1, +2, -2 -> 0x0101, 0x0103, 0x0101
	# 1-byte backref to literal 0 (tag 0x23).
	body += b"\x23"
	# Fixed table reference (code 0x4b -> TABLE[0] = b"\x00\x00").
	body += b"\x4b"
	# 2-byte backref cannot address index < 0x28; add 40 more stored literals
	# so index 0x28 exists, then reference it with tag 0x20/next 0x00.
	for i in range(40):
		body += b"\x12" + bytes([0x30 + (i % 10), 0x40 + (i % 10), 0x50, 0x60])
	body += b"\x20\x00"  # table_index = 0x28 -> the first of the 40 new literals (index 2)
	# 3-byte backref to index 0x29 (the second new literal).
	body += b"\x22" + (0x29 - 0x28).to_bytes(2, "big")
	# Repeat 1 byte three times (kind 0x02): value 0x5a, count varint 2 -> +1 = 3.
	body += b"\xfe\x02" + varint(0x5A) + varint(2)
	body += b"\xff"
	return bytes(body)


def truncated_body() -> bytes:
	body = bytearray()
	body += b"\x12CORP"  # one stored literal
	body += b"\xfe\x04" + varint(0x1000) + varint(100_000)
	body += bytes((i * 37) & 0xFF for i in range(50))  # far fewer than 100k diffs
	# no end marker -> EOF while reading diff bytes
	return bytes(body)


def illegal_ref_body() -> bytes:
	# Backreference to literal index 0 before any literal was stored.
	return b"\x23\xff"


def length_mismatch_raw() -> bytes:
	body = valid_small_body()
	# Correct body, but lie about the declared length by +16 (even delta).
	return make_compressed_dcmp0(body, declared_length=len(b"".join(
		dcmp0mod.decompress_stream_inner(
			cc.CompressedType8HeaderInfo(0x12, cc.COMPRESSED_TYPE_8, 0, 0, 0, 0),
			io.BytesIO(body),
		)
	)) + 16)


class PreviewRealSampleTests(unittest.TestCase):
	@classmethod
	def setUpClass(cls) -> None:
		if not COMPRESSED_FINDER.exists():
			raise unittest.SkipTest(f"test data missing: {COMPRESSED_FINDER}")
		cls.tmp = tempfile.TemporaryDirectory(prefix="rsrcfork-preview-test-")
		cls.tmpdir = pathlib.Path(cls.tmp.name)
		cls.rsrc_path = COMPRESSED_FINDER
		with rsrcfork.ResourceFile.open(str(cls.rsrc_path), fork="data") as rf:
			cls.expected_code0 = rf[b"CODE"][0].data
			cls.expected_size_minus1 = rf[b"SIZE"][-1].data
		cls.prep_path = cls.tmpdir / "finder-code0.prep"
		cls.prep = pv.prepare_preview(
			str(cls.rsrc_path), [(b"CODE", 0), (b"SIZE", -1)],
			artifact_path=str(cls.prep_path),
		)

	@classmethod
	def tearDownClass(cls) -> None:
		cls.tmp.cleanup()

	def test_preparation_reports_status_and_artifact_size(self) -> None:
		info = self.prep.status((b"CODE", 0))
		self.assertTrue(info.queryable)
		self.assertEqual(info.length, 17904)
		self.assertEqual(info.kind_name, "dcmp0")
		# SIZE id -1 is an uncompressed resource in this sample.
		size_info = self.prep.status((b"SIZE", -1))
		self.assertTrue(size_info.queryable)
		self.assertEqual(size_info.kind, pv.KIND_RAW)
		self.assertLess(self.prep_path.stat().st_size, 256 * 1024)

	def test_last_32_bytes_motivating_case(self) -> None:
		# The issue's motivating example: the last 32 bytes of CODE id 0.
		with pv.PreviewReader.open(self.rsrc_path, self.prep_path) as reader:
			got = reader.read_range(b"CODE", 0, 17904 - 32, 17904)
		self.assertEqual(got, self.expected_code0[-32:])

	def test_random_ranges_match_full_decode(self) -> None:
		import random
		rng = random.Random(42)
		with open(self.rsrc_path, "rb") as rf_s, open(self.prep_path, "rb") as pf_s:
			reader = pv.PreviewReader(rf_s, pf_s)
			for _ in range(120):
				start = rng.randint(0, 17904)
				end = rng.randint(start, min(17904, start + rng.choice([1, 2, 3, 32, 4096, 50000])))
				with self.subTest(start=start, end=end):
					self.assertEqual(reader.read_range((b"CODE", 0), start, end),
					                 self.expected_code0[start:end])

	def test_all_boundary_aligned_ranges(self) -> None:
		with pv.PreviewReader.open(self.rsrc_path, self.prep_path) as reader:
			for pos in range(0, 17905, 17):
				self.assertEqual(reader.read_range((b"CODE", 0), pos, min(pos + 4096, 17904)),
				                 self.expected_code0[pos:min(pos + 4096, 17904)])

	def test_expanded_argument_forms_and_loaded_preparation(self) -> None:
		loaded = pv.PreviewPreparation.load(self.prep_path)
		# 4-argument form (type, id, start, end) via loaded preparation.
		got = loaded.read_range(str(self.rsrc_path), b"CODE", 0, 100, 200)
		self.assertEqual(got, self.expected_code0[100:200])
		# One-shot module function with path arguments.
		got2 = pv.read_preview_range(str(self.rsrc_path), str(self.prep_path), (b"CODE", 0), 10, 42)
		self.assertEqual(got2, self.expected_code0[10:42])
		# Keyword + length form through a reader over streams.
		with open(self.rsrc_path, "rb") as rf_s, open(self.prep_path, "rb") as pf_s:
			reader = pv.PreviewReader(rf_s, pf_s)
			got3 = reader.read_range(resource_type=b"CODE", resource_id=0, offset=5, length=64)
			self.assertEqual(got3, self.expected_code0[5:69])
			# end defaults to full length; empty range is allowed.
			self.assertEqual(reader.read_range((b"CODE", 0), 17904, 17904), b"")
			self.assertEqual(reader.read_range((b"CODE", 0), 0, 0), b"")

	def test_signed_negative_id_raw_resource(self) -> None:
		expected_size = self.expected_size_minus1
		with pv.PreviewReader.open(self.rsrc_path, self.prep_path) as reader:
			got = reader.read_range((b"SIZE", -1), 0, len(expected_size))
		self.assertEqual(got, expected_size)

	def test_invalid_ranges_raise_clear_errors(self) -> None:
		with pv.PreviewReader.open(self.rsrc_path, self.prep_path) as reader:
			for args in [((b"CODE", 0), -1, 1), ((b"CODE", 0), 0, 17905),
			             ((b"CODE", 0), 100, 50), ((b"CODE", 0), 10, 10**9)]:
				with self.subTest(args=args):
					with self.assertRaises(pv.PreviewRangeError):
						reader.read_range(*args)
			with self.assertRaises(pv.PreviewResourceNotFoundError):
				reader.read_range((b"NOPE", 0), 0, 1)

	def test_malformed_key(self) -> None:
		with self.assertRaises(pv.ResourceKeyError):
			pv.ResourceKey(b"ABC", 0)
		with self.assertRaises(pv.ResourceKeyError):
			pv.ResourceKey(b"CODE", 40000)


class CraftedFixtureTests(unittest.TestCase):
	def setUp(self) -> None:
		self.tmp = tempfile.TemporaryDirectory(prefix="rsrcfork-preview-crafted-")
		self.d = pathlib.Path(self.tmp.name)

	def tearDown(self) -> None:
		self.tmp.cleanup()

	def _prepare(self, resources, keys):
		rsrc = self.d / "crafted.rsrc"
		art = self.d / "crafted.prep"
		write_rsrc_file(rsrc, resources)
		prep = pv.prepare_preview(str(rsrc), keys, artifact_path=str(art))
		return rsrc, art, prep

	def test_valid_dcmp0_bytecode_all_constructs(self) -> None:
		raw = make_compressed_dcmp0(valid_small_body())
		rsrc, art, prep = self._prepare([(b"VW  ", 7, rsrcfork.ResourceAttrs.resCompressed.value, raw)],
		                                [(b"VW  ", 7)])
		info = prep.status((b"VW  ", 7))
		self.assertTrue(info.queryable, info)
		with rsrcfork.ResourceFile.open(str(rsrc), fork="data") as rf:
			expected = rf[b"VW  "][7].data
		with pv.PreviewReader.open(rsrc, art) as reader:
			# Compare every byte via many overlapping windows and the full range.
			self.assertEqual(reader.read_range((b"VW  ", 7), 0, len(expected)), expected)
			for s in range(0, len(expected), 3):
				e = min(len(expected), s + 17)
				self.assertEqual(reader.read_range(b"VW  ", 7, s, e), expected[s:e])

	def test_truncation_recorded_and_persistent(self) -> None:
		big_raw = make_compressed_dcmp0(valid_small_body())
		bad_raw = make_compressed_dcmp0(truncated_body(), declared_length=600_006)
		rsrc, art, prep = self._prepare(
			[(b"GOOD", 0, rsrcfork.ResourceAttrs.resCompressed.value, big_raw),
			 (b"BAD!", 0, rsrcfork.ResourceAttrs.resCompressed.value, bad_raw)],
			[(b"GOOD", 0), (b"BAD!", 0)],
		)
		bad_info = prep.status((b"BAD!", 0))
		self.assertFalse(bad_info.queryable)
		self.assertEqual(bad_info.error_category, pv.ERROR_TRUNCATED)
		self.assertEqual(bad_info.error_category_name, "truncated")
		self.assertIn("truncated", bad_info.error_message.lower())
		self.assertIn("BAD!", str(bad_info))

		# Reopen the artifact in a brand-new reader (as a new process would).
		with pv.PreviewReader.open(rsrc, art) as reader:
			# A range entirely before the corruption point is still refused.
			with self.assertRaises(pv.ResourcePreviewError) as cm:
				reader.read_range((b"BAD!", 0), 0, 32)
			err = cm.exception
			self.assertEqual(err.key, pv.ResourceKey(b"BAD!", 0))
			self.assertEqual(err.category, "truncated")
			self.assertEqual(err.category_code, pv.ERROR_TRUNCATED)
			self.assertIn("BAD!", str(err))
			# The valid sibling remains queryable in the same process after error.
			with rsrcfork.ResourceFile.open(str(rsrc), fork="data") as rf:
				expected_good = rf[b"GOOD"][0].data
			got = reader.read_range((b"GOOD", 0), 10, 80)
			self.assertEqual(got, expected_good[10:80])
			# And the bad resource keeps failing on another call.
			with self.assertRaises(pv.ResourcePreviewError):
				reader.read_range(b"BAD!", 0, 100, 200)

		# Loaded preparation reports the persisted failure too.
		loaded = pv.PreviewPreparation.load(art)
		self.assertFalse(loaded.status((b"BAD!", 0)).queryable)
		with self.assertRaises(pv.ResourcePreviewError):
			loaded.read_range(str(rsrc), (b"BAD!", 0), 0, 10)

	def test_illegal_backreference_recorded(self) -> None:
		# The body is intentionally invalid, so supply the declared length
		# instead of asking the reference decoder to measure it.
		raw = make_compressed_dcmp0(illegal_ref_body(), declared_length=4)
		rsrc, art, prep = self._prepare(
			[(b"REF!", 1, rsrcfork.ResourceAttrs.resCompressed.value, raw)],
			[(b"REF!", 1)],
		)
		info = prep.status((b"REF!", 1))
		self.assertFalse(info.queryable)
		self.assertEqual(info.error_category, pv.ERROR_ILLEGAL_BACKREFERENCE, info.error_message)
		self.assertIn("index 0", info.error_message)
		with pv.PreviewReader.open(rsrc, art) as reader:
			with self.assertRaises(pv.ResourcePreviewError) as cm:
				reader.read_range((b"REF!", 1), 0, 4)
			self.assertEqual(cm.exception.category, "illegal_backreference")
			self.assertIn("REF!", str(cm.exception))

	def test_length_mismatch_recorded(self) -> None:
		raw = length_mismatch_raw()
		rsrc, art, prep = self._prepare(
			[(b"LEN!", 2, rsrcfork.ResourceAttrs.resCompressed.value, raw)],
			[(b"LEN!", 2)],
		)
		info = prep.status((b"LEN!", 2))
		self.assertFalse(info.queryable)
		self.assertEqual(info.error_category, pv.ERROR_LENGTH_MISMATCH, info.error_message)
		self.assertIn("does not match", info.error_message)
		with pv.PreviewReader.open(rsrc, art) as reader:
			with self.assertRaises(pv.ResourcePreviewError) as cm:
				reader.read_range((b"LEN!", 2), 0, 4)
			self.assertEqual(cm.exception.category, "length_mismatch")

	def test_nonexistent_resource_in_fork(self) -> None:
		raw = make_compressed_dcmp0(valid_small_body())
		rsrc, art, prep = self._prepare(
			[(b"ONLY", 0, rsrcfork.ResourceAttrs.resCompressed.value, raw)],
			[(b"ONLY", 0), (b"GONE", 99)],
		)
		missing = prep.status((b"GONE", 99))
		self.assertFalse(missing.queryable)
		self.assertEqual(missing.error_category, pv.ERROR_NOT_FOUND)
		with pv.PreviewReader.open(rsrc, art) as reader:
			with self.assertRaises(pv.ResourcePreviewError) as cm:
				reader.read_range((b"GONE", 99), 0, 10)
			self.assertEqual(cm.exception.category, "not_found")
			with self.assertRaises(pv.PreviewResourceNotFoundError):
				reader.read_range((b"NOPE", 0), 0, 1)

	def test_uncompressed_resource_direct_range(self) -> None:
		payload = bytes(range(256)) * 4
		rsrc, art, prep = self._prepare(
			[(b"TEXT", 128, 0, payload)],
			[(b"TEXT", 128)],
		)
		info = prep.status((b"TEXT", 128))
		self.assertTrue(info.queryable)
		self.assertEqual(info.kind, pv.KIND_RAW)
		self.assertEqual(info.length, len(payload))
		with pv.PreviewReader.open(rsrc, art) as reader:
			self.assertEqual(reader.read_range((b"TEXT", 128), 100, 200), payload[100:200])
			self.assertEqual(reader.read_range(b"TEXT", 128, 0, 1024), payload[:1024])

	def test_unsupported_dcmp2_header(self) -> None:
		# A type-9 / dcmp ID 2 header is outside this preview iteration.
		rem = struct.Struct(">h4s").pack(2, b"\x00\x00\x00\x00")
		raw = _COMP_HDR.pack(cc.COMPRESSED_SIGNATURE, 0x0012, cc.COMPRESSED_TYPE_9, 16, rem) + b"\x00" * 8
		rsrc, art, prep = self._prepare(
			[(b"SYS ", 0, rsrcfork.ResourceAttrs.resCompressed.value, raw)],
			[(b"SYS ", 0)],
		)
		info = prep.status((b"SYS ", 0))
		self.assertFalse(info.queryable)
		self.assertEqual(info.error_category, pv.ERROR_UNSUPPORTED)
		with pv.PreviewReader.open(rsrc, art) as reader:
			with self.assertRaises(pv.ResourcePreviewError) as cm:
				reader.read_range((b"SYS ", 0), 0, 1)
			self.assertEqual(cm.exception.category, "unsupported")

	def test_stream_based_two_streams(self) -> None:
		raw = make_compressed_dcmp0(valid_small_body())
		rsrc = self.d / "s.rsrc"
		write_rsrc_file(rsrc, [(b"STRM", 0, rsrcfork.ResourceAttrs.resCompressed.value, raw)])
		prep = pv.prepare_preview(str(rsrc), [(b"STRM", 0)])
		art_bytes = prep.to_bytes()
		with rsrcfork.ResourceFile.open(str(rsrc), fork="data") as rf:
			expected = rf[b"STRM"][0].data
		with open(rsrc, "rb") as rf_s, io.BytesIO(art_bytes) as pf_s:
			reader = pv.PreviewReader(rf_s, pf_s)
			self.assertEqual(reader.read_range((b"STRM", 0), 0, len(expected)), expected)

	def test_artifact_is_read_only_input(self) -> None:
		raw = make_compressed_dcmp0(valid_small_body())
		rsrc = self.d / "ro.rsrc"
		art = self.d / "ro.prep"
		write_rsrc_file(rsrc, [(b"RO  ", 0, rsrcfork.ResourceAttrs.resCompressed.value, raw)])
		rsrc_before = rsrc.read_bytes()
		prep = pv.prepare_preview(str(rsrc), [(b"RO  ", 0)], artifact_path=str(art))
		art_before = art.read_bytes()
		with pv.PreviewReader.open(rsrc, art) as reader:
			reader.read_range((b"RO  ", 0), 0, 10)
		self.assertEqual(rsrc.read_bytes(), rsrc_before)
		self.assertEqual(art.read_bytes(), art_before)


class SystemDcmp2UnsupportedTests(unittest.TestCase):
	def test_real_dcmp2_resource_is_reported_unsupported(self) -> None:
		if not COMPRESSED_SYSTEM.exists():
			self.skipTest(f"test data missing: {COMPRESSED_SYSTEM}")
		target = None
		with rsrcfork.ResourceFile.open(str(COMPRESSED_SYSTEM), fork="data") as rf:
			for t in rf:
				for rid, res in rf[t].items():
					if res.attributes & rsrcfork.ResourceAttrs.resCompressed:
						ci = res.compressed_info
						if ci is not None and ci.dcmp_id == 2:
							target = (t, rid)
							break
				if target:
					break
		self.assertIsNotNone(target)
		prep = pv.prepare_preview(str(COMPRESSED_SYSTEM), [target])
		info = prep.status(target)
		self.assertFalse(info.queryable)
		self.assertEqual(info.error_category, pv.ERROR_UNSUPPORTED)


@unittest.skipUnless(os.environ.get("RSRCFORK_PREVIEW_ACCEPTANCE") == "1",
                     "set RSRCFORK_PREVIEW_ACCEPTANCE=1 to run the 6 MiB budget acceptance script")
class LargeAcceptanceScriptTests(unittest.TestCase):
	def test_acceptance_script_passes(self) -> None:
		script = pathlib.Path(__file__).resolve().parent.parent / "scripts" / "preview_acceptance.py"
		with tempfile.TemporaryDirectory(prefix="rsrcfork-preview-large-") as tmp:
			proc = subprocess.run(
				[sys.executable, str(script), tmp],
				capture_output=True, text=True, timeout=600,
				env={**os.environ, "PYTHONPATH": str(pathlib.Path(__file__).resolve().parent.parent / "src")},
			)
			self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
			self.assertIn("ACCEPTANCE PASSED", proc.stdout)
			for line in proc.stdout.splitlines():
				if line.startswith("PROBE "):
					self.assertIn("-> PASS", line, line)
					m = line.split("total=")[1].split()[0]
					self.assertLessEqual(int(m), 256 * 1024, line)


if __name__ == "__main__":
	unittest.main()

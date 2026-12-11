import io
import os
import struct
import sys
import tempfile
import unittest

import rsrcfork
from rsrcfork import recovery

# Test data generation helpers. These are intentionally independent of the recovery
# implementation, so the recovery tests exercise the real resource file format.

def make_dcmp2_payload(decompressed):
	"""Encode data as a 'dcmp' (2) tagged payload containing only literals."""

	if len(decompressed) % 2 != 0:
		body, trailer = decompressed[:-1], decompressed[-1:]
	else:
		body, trailer = decompressed, b""

	data = bytearray()
	i = 0
	while i < len(body):
		data.append(0x00)
		for _ in range(8):
			if i >= len(body):
				break
			data.extend(body[i:i + 2])
			i += 2
	data.extend(trailer)
	return bytes(data)


def make_dcmp2_resource(decompressed, *, decompressed_length=None):
	if decompressed_length is None:
		decompressed_length = len(decompressed)
	header = b"\xa8\x9fer" + struct.pack(">HHI", 0x12, 0x0901, decompressed_length) + struct.pack(">h", 2) + b"\x00\x00\x00\x02"
	return header + make_dcmp2_payload(decompressed)


def make_dcmp0_repeat_resource(length, value, *, decompressed_length=None):
	"""Encode a run of one repeated byte as a 'dcmp' (0) repeat code."""

	if decompressed_length is None:
		decompressed_length = length
	header = b"\xa8\x9fer" + struct.pack(">HHI", 0x12, 0x0801, decompressed_length) + struct.pack(">BBhH", 0x04, 0x00, 0, 0)
	data = bytearray([0xFE, 0x02, value])
	count_m1 = length - 1
	if count_m1 < 0x80:
		data.append(count_m1)
	elif count_m1 < 0x4000:
		data.append(0xC0 | (count_m1 >> 8))
		data.append(count_m1 & 0xFF)
	else:
		data.append(0xFF)
		data.extend(struct.pack(">i", count_m1))
	data.append(0xFF)
	return header + bytes(data)


def write_resource_file(path, resources, *, file_attributes=0):
	"""Write a plain resource file.

	resources: list of (type, id, name, attributes, data) tuples.
	"""

	type_resources = {}
	for resource_type, resource_id, name, attributes, data in resources:
		type_resources.setdefault(resource_type, []).append((resource_id, name, (attributes.value if hasattr(attributes, "value") else int(attributes)), data))

	type_count = len(type_resources)
	type_list_parts = [struct.pack(">H", (type_count - 1) if type_count else 0xFFFF)]
	reference_list_offset = 2 + 8 * type_count
	for resource_type, entries in type_resources.items():
		type_list_parts.append(struct.pack(">4sHH", resource_type, len(entries) - 1, reference_list_offset))
		reference_list_offset += 12 * len(entries)
	type_list = b"".join(type_list_parts)

	name_offsets = {}
	name_parts = []
	for type_entries in type_resources.values():
		for resource_id, name, attributes, data in type_entries:
			if name is not None and name not in name_offsets:
				name_offsets[name] = sum(len(part) for part in name_parts)
				name_parts.append(bytes([len(name)]) + name)
	name_list = b"".join(name_parts)

	map_header_size = 28
	name_list_offset = map_header_size + len(type_list) + 12 * len(resources)

	data_parts = []
	offsets = {}
	offset = 0
	for resource_type, entries in type_resources.items():
		for resource_id, name, attributes, data in entries:
			offsets[(resource_type, resource_id)] = offset
			data_parts.append(struct.pack(">I", len(data)) + data)
			offset += 4 + len(data)
	data_section = b"".join(data_parts)

	reference_parts = []
	for resource_type, entries in type_resources.items():
		for resource_id, name, attributes, data in entries:
			name_offset = 0xFFFF if name is None else name_offsets[name]
			reference_parts.append(struct.pack(">hHI4x", resource_id, name_offset, ((attributes & 0xFF) << 24) | offsets[(resource_type, resource_id)]))
	reference_list = b"".join(reference_parts)

	map_section = struct.pack(">16x4x2xHHH", file_attributes, map_header_size, name_list_offset) + type_list + reference_list + name_list

	map_offset = 256 + len(data_section)
	header = struct.pack(">IIII112s128s", 256, map_offset, len(data_section), len(map_section), b"", b"")

	with open(path, "wb") as f:
		f.write(header)
		f.write(data_section)
		f.write(map_section)


def read_resource_file_raw(path):
	"""Read a resource file independently of the rsrcfork library.

	Returns a dict mapping (type, id) to (name, attributes, data).
	"""

	with open(path, "rb") as f:
		contents = f.read()

	data_offset, map_offset, data_length, map_length = struct.unpack(">IIII", contents[:16])
	file_attributes, type_list_offset, name_list_offset = struct.unpack(">16x4x2xHHH", contents[map_offset:map_offset + 28])

	type_count = (struct.unpack(">H", contents[map_offset + type_list_offset:map_offset + type_list_offset + 2])[0] + 1) % 0x10000
	result = {}
	for type_index in range(type_count):
		entry_offset = map_offset + type_list_offset + 2 + 8 * type_index
		resource_type, count_m1, reference_offset = struct.unpack(">4sHH", contents[entry_offset:entry_offset + 8])
		count = (count_m1 + 1) % 0x10000
		for reference_index in range(count):
			ref_offset = map_offset + type_list_offset + reference_offset + 12 * reference_index
			resource_id, name_offset, attrs_and_offset = struct.unpack(">hHI", contents[ref_offset:ref_offset + 8])
			attributes = attrs_and_offset >> 24
			resource_data_offset = attrs_and_offset & 0xFFFFFF
			length = struct.unpack(">I", contents[data_offset + resource_data_offset:data_offset + resource_data_offset + 4])[0]
			data = contents[data_offset + resource_data_offset + 4:data_offset + resource_data_offset + 4 + length]
			if name_offset == 0xFFFF:
				name = None
			else:
				name_pos = map_offset + name_list_offset + name_offset
				name_length = contents[name_pos]
				name = contents[name_pos + 1:name_pos + 1 + name_length]
			result[(resource_type, resource_id)] = (name, attributes, data)
	return result


class RecoveryTestBase(unittest.TestCase):
	def setUp(self):
		self._tempdir = tempfile.TemporaryDirectory()
		self.addCleanup(self._tempdir.cleanup)
		self.dir = self._tempdir.name

	def path(self, name):
		return os.path.join(self.dir, name)


class RecoveryBasicTests(RecoveryTestBase):
	def test_basic_group_from_first_backup(self):
		image = b"image data" * 20
		colors = b"color table" * 10
		other = b"other resource"

		primary = self.path("primary.rsrc")
		write_resource_file(primary, [
			(b"img ", 128, b"the image", rsrcfork.ResourceAttrs.resPurgeable, image),
			(b"clut", 128, None, 0, colors),
			(b"TEXT", 128, b"other", rsrcfork.ResourceAttrs.resLocked, other),
		])

		out = self.path("out.rsrc")
		result = recovery.recover([primary], {
			"image": [("img ", 128), ("clut", 128)],
		}, out)

		self.assertTrue(result.recovered)
		self.assertEqual(len(result.groups), 1)
		group = result.groups[0]
		self.assertEqual(group.name, "image")
		self.assertTrue(group.recovered)
		self.assertEqual((group.backup, group.backup_index), (primary, 0))
		self.assertEqual(group.byte_count, len(image) + len(colors))
		self.assertEqual(result.errors, ())

		raw = read_resource_file_raw(out)
		self.assertEqual(raw[(b"img ", 128)][0], b"the image")
		self.assertEqual(raw[(b"img ", 128)][1], rsrcfork.ResourceAttrs.resPurgeable.value)
		self.assertEqual(raw[(b"img ", 128)][2], image)
		self.assertEqual(raw[(b"clut", 128)][0], None)
		self.assertEqual(raw[(b"clut", 128)][2], colors)
		# Only resources from the recovered group are included.
		self.assertNotIn((b"TEXT", 128), raw)

		# The output is a standard resource file readable by rsrcfork.
		with rsrcfork.open(out, fork="data") as rf:
			self.assertEqual(rf[b"img "][128].data, image)
			self.assertEqual(rf[b"img "][128].name, b"the image")
			self.assertEqual(rf[b"clut"][128].data, colors)
			self.assertEqual(rf[b"clut"][128].name, None)

	def test_groups_from_different_backups(self):
		image = b"image" * 50
		colors = b"colors" * 50
		text = b"text" * 50

		primary = self.path("primary.rsrc")
		write_resource_file(primary, [
			(b"img ", 1, b"img", 0, image),
			(b"clut", 1, b"clut", 0, colors),
		])
		secondary = self.path("secondary.rsrc")
		write_resource_file(secondary, [
			(b"img ", 1, b"img", 0, image),
			(b"clut", 1, b"clut", 0, colors),
			(b"TEXT", 1, b"text", 0, text),
		])

		out = self.path("out.rsrc")
		result = recovery.recover([primary, secondary], [
			("image", [("img ", 1), ("clut", 1)]),
			("text", [("TEXT", 1)]),
		], out)

		self.assertTrue(result.recovered)
		self.assertEqual(result.group("image").backup_index, 0)
		self.assertEqual(result.group("text").backup_index, 1)
		# The text group failed in the primary backup, which is recorded.
		self.assertEqual(len(result.group("text").failures), 1)
		self.assertEqual(result.group("text").failures[0].kind, recovery.RecoveryFailure.MISSING)
		self.assertEqual(result.group("text").failures[0].backup, primary)

		# All errors are exposed at the top level too.
		self.assertEqual(len(result.errors), 1)
		self.assertEqual(result.errors[0].group, "text")
		self.assertEqual(result.errors[0].resource, recovery.ResourceKey(b"TEXT", 1))

		raw = read_resource_file_raw(out)
		self.assertEqual(raw[(b"img ", 1)][2], image)
		self.assertEqual(raw[(b"clut", 1)][2], colors)
		self.assertEqual(raw[(b"TEXT", 1)][2], text)

	def test_missing_group_omitted(self):
		present = b"present"
		primary = self.path("primary.rsrc")
		write_resource_file(primary, [(b"img ", 1, b"img", 0, present)])

		out = self.path("out.rsrc")
		result = recovery.recover([primary], [
			("present", [("img ", 1)]),
			("absent", [("img ", 2)]),
		], out)

		self.assertFalse(result.recovered)
		self.assertEqual([group.recovered for group in result.groups], [True, False])
		self.assertFalse(result.ok)
		self.assertEqual(len(result.failed_groups), 1)
		self.assertEqual(len(result.recovered_groups), 1)

		failure = result.group("absent").failures[0]
		self.assertEqual(failure.kind, recovery.RecoveryFailure.MISSING)
		self.assertEqual(failure.backup, primary)
		self.assertEqual(failure.group, "absent")
		self.assertEqual(failure.resource, recovery.ResourceKey(b"img ", 2))

		raw = read_resource_file_raw(out)
		self.assertIn((b"img ", 1), raw)
		self.assertNotIn((b"img ", 2), raw)

	def test_all_groups_missing_output_is_valid_empty_file(self):
		primary = self.path("primary.rsrc")
		write_resource_file(primary, [])
		out = self.path("out.rsrc")

		result = recovery.recover([primary], [("nothing", [("img ", 1)])], out)
		self.assertFalse(result.recovered)
		raw = read_resource_file_raw(out)
		self.assertEqual(raw, {})

		with rsrcfork.open(out, fork="data") as rf:
			self.assertEqual(list(rf), [])

	def test_groups_from_sequence_and_mapping_members(self):
		data = b"x" * 16
		backup = self.path("backup.rsrc")
		write_resource_file(backup, [(b"abcd", -5, b"name", 0, data)])
		out = self.path("out.rsrc")

		result = recovery.recover([backup], [
			("group", [{"type": "abcd", "id": -5}]),
		], out)
		self.assertTrue(result.recovered)
		self.assertEqual(read_resource_file_raw(out)[(b"abcd", -5)][2], data)

	def test_overlapping_groups_rejected(self):
		backup = self.path("backup.rsrc")
		write_resource_file(backup, [(b"img ", 1, None, 0, b"x")])
		out = self.path("out.rsrc")

		with self.assertRaises(recovery.RecoverError):
			recovery.recover([backup], [
				("first", [("img ", 1)]),
				("second", [("img ", 1)]),
			], out)


class RecoveryCorruptionTests(RecoveryTestBase):
	def make_member(self, compressed_data):
		backup = self.path("backup.rsrc")
		write_resource_file(backup, [(b"CODE", 0, b"code", rsrcfork.ResourceAttrs.resCompressed, compressed_data)])
		return backup

	def test_truncated_compressed_header(self):
		good = make_dcmp2_resource(b"Hello, world!" * 10)
		bad = self.make_member(good[:10])
		good_path = self.path("good.rsrc")
		write_resource_file(good_path, [(b"CODE", 0, b"code", rsrcfork.ResourceAttrs.resCompressed, good)])

		out = self.path("out.rsrc")
		result = recovery.recover([bad, good_path], [("code", [("CODE", 0)])], out)

		self.assertTrue(result.recovered)
		self.assertEqual(result.group("code").backup_index, 1)
		errors = result.decode_errors
		self.assertEqual(len(errors), 1)
		self.assertEqual(errors[0].kind, recovery.RecoveryFailure.COMPRESSED_HEADER)
		self.assertEqual(errors[0].backup, bad)
		self.assertEqual(errors[0].group, "code")
		self.assertEqual(errors[0].resource, recovery.ResourceKey(b"CODE", 0))
		self.assertEqual(read_resource_file_raw(out)[(b"CODE", 0)][2], b"Hello, world!" * 10)

	def test_truncated_compressed_data(self):
		# A 'dcmp' (0) stream that ends in the middle of a code: the decompressor cannot read
		# the code's remaining bytes, so the resource is reported as truncated.
		good = make_dcmp0_repeat_resource(0x1000, ord("Z"))
		bad = self.make_member(good[:19])
		good_path = self.path("good.rsrc")
		write_resource_file(good_path, [(b"CODE", 0, b"code", rsrcfork.ResourceAttrs.resCompressed, good)])

		out = self.path("out.rsrc")
		result = recovery.recover([bad, good_path], [("code", [("CODE", 0)])], out)
		self.assertTrue(result.recovered)
		self.assertEqual(len(result.errors), 1)
		self.assertEqual(result.errors[0].kind, recovery.RecoveryFailure.TRUNCATED)
		self.assertEqual(result.errors[0].backup, bad)
		self.assertEqual(read_resource_file_raw(out)[(b"CODE", 0)][2], b"Z" * 0x1000)

	def test_decompressed_length_mismatch(self):
		data = b"Hello, world!" * 10
		good = make_dcmp2_resource(data)
		bad = self.make_member(make_dcmp2_resource(data, decompressed_length=len(data) + 1))
		good_path = self.path("good.rsrc")
		write_resource_file(good_path, [(b"CODE", 0, b"code", rsrcfork.ResourceAttrs.resCompressed, good)])

		out = self.path("out.rsrc")
		result = recovery.recover([bad, good_path], [("code", [("CODE", 0)])], out)
		self.assertTrue(result.recovered)
		self.assertEqual(len(result.errors), 1)
		self.assertEqual(result.errors[0].kind, recovery.RecoveryFailure.LENGTH_MISMATCH)
		self.assertEqual(result.errors[0].backup, bad)
		self.assertEqual(read_resource_file_raw(out)[(b"CODE", 0)][2], data)

	def test_all_backups_corrupt_group_absent(self):
		data = b"Hello, world!" * 10
		good = make_dcmp2_resource(data)
		bad = self.make_member(make_dcmp2_resource(data, decompressed_length=len(data) + 1))

		out = self.path("out.rsrc")
		result = recovery.recover([bad], [("code", [("CODE", 0)])], out)
		self.assertFalse(result.recovered)
		self.assertFalse(result.group("code").recovered)
		self.assertEqual(result.group("code").failures[0].kind, recovery.RecoveryFailure.LENGTH_MISMATCH)
		self.assertEqual(read_resource_file_raw(out), {})

	def test_unreadable_backup_does_not_abort_request(self):
		broken = self.path("broken.rsrc")
		with open(broken, "wb") as f:
			f.write(b"this is not a resource file")
		good = self.path("good.rsrc")
		write_resource_file(good, [(b"img ", 1, None, 0, b"x" * 10)])

		out = self.path("out.rsrc")
		result = recovery.recover([broken, good], [("img", [("img ", 1)])], out)
		self.assertTrue(result.recovered)
		self.assertEqual(result.errors[0].kind, recovery.RecoveryFailure.BACKUP_OPEN)
		self.assertEqual(result.errors[0].backup, broken)
		self.assertEqual(read_resource_file_raw(out)[(b"img ", 1)][2], b"x" * 10)

	def test_process_still_usable_after_failures(self):
		data = b"abc" * 100
		bad = self.make_member(make_dcmp2_resource(data, decompressed_length=len(data) + 1))
		good = self.path("good.rsrc")
		write_resource_file(good, [(b"CODE", 0, b"code", rsrcfork.ResourceAttrs.resCompressed, make_dcmp2_resource(data))])

		out = self.path("out.rsrc")
		first = recovery.recover([bad], [("code", [("CODE", 0)])], out)
		self.assertFalse(first.recovered)

		# A subsequent normal request in the same process must still work.
		second = recovery.recover([good], [("code", [("CODE", 0)])], out)
		self.assertTrue(second.recovered)
		self.assertEqual(read_resource_file_raw(out)[(b"CODE", 0)][2], data)

	def test_compression_flag_removed(self):
		data = b"compressed payload" * 10
		backup = self.path("backup.rsrc")
		write_resource_file(backup, [(
			b"CODE", 0, b"code",
			rsrcfork.ResourceAttrs.resCompressed | rsrcfork.ResourceAttrs.resPreload,
			make_dcmp2_resource(data),
		)])
		out = self.path("out.rsrc")
		result = recovery.recover([backup], [("code", [("CODE", 0)])], out)
		self.assertTrue(result.recovered)

		name, attributes, out_data = read_resource_file_raw(out)[(b"CODE", 0)]
		self.assertEqual(name, b"code")
		self.assertEqual(attributes, rsrcfork.ResourceAttrs.resPreload.value)
		self.assertEqual(out_data, data)

		with rsrcfork.open(out, fork="data") as rf:
			res = rf[b"CODE"][0]
			self.assertEqual(res.data, data)
			self.assertEqual(res.data_raw, data)
			self.assertIsNone(res.compressed_info)
			self.assertEqual(res.attributes, rsrcfork.ResourceAttrs.resPreload)

	def test_large_expanding_compressed_member(self):
		data = b"Z" * (12 * 1024 * 1024)
		primary = self.path("primary.rsrc")
		# Declared length is wrong, but only detectable after the full output is produced.
		write_resource_file(primary, [(
			b"big ", 1, b"big", rsrcfork.ResourceAttrs.resCompressed,
			make_dcmp0_repeat_resource(len(data), ord("Z"), decompressed_length=len(data) - 1024 * 1024),
		)])
		secondary = self.path("secondary.rsrc")
		write_resource_file(secondary, [(
			b"sml ", 1, b"small", 0, b"small member",
		), (
			b"big ", 1, b"big", rsrcfork.ResourceAttrs.resCompressed,
			make_dcmp0_repeat_resource(len(data), ord("Z")),
		)])

		out = self.path("out.rsrc")
		result = recovery.recover([primary, secondary], [
			("big", [("big ", 1)]),
			("small", [("sml ", 1)]),
		], out)

		self.assertTrue(result.recovered)
		self.assertEqual(result.group("big").backup_index, 1)
		self.assertEqual(result.errors[0].kind, recovery.RecoveryFailure.LENGTH_MISMATCH)
		raw = read_resource_file_raw(out)
		self.assertEqual(raw[(b"big ", 1)][2], data)
		self.assertEqual(raw[(b"sml ", 1)][2], b"small member")


if __name__ == "__main__":
	unittest.main()


class RecoveryMemoryTests(RecoveryTestBase):
	"""Check that the recovery process does not hold large resource data in memory."""

	def test_large_compressed_member_streamed_without_large_allocations(self):
		import tracemalloc

		data = b"Z" * (12 * 1024 * 1024)
		backup = self.path("backup.rsrc")
		write_resource_file(backup, [(
			b"big ", 1, b"big", rsrcfork.ResourceAttrs.resCompressed,
			make_dcmp0_repeat_resource(len(data), ord("Z")),
		)])
		out = self.path("out.rsrc")

		# Resource data is copied in small chunks, so the Python-level peak allocation should be
		# tiny compared to the 12 MiB output.
		tracemalloc.start()
		try:
			result = recovery.recover([backup], [("big", [("big ", 1)])], out)
			_, peak = tracemalloc.get_traced_memory()
		finally:
			tracemalloc.stop()

		self.assertTrue(result.recovered)
		self.assertLess(peak, 2 * 1024 * 1024)
		self.assertEqual(read_resource_file_raw(out)[(b"big ", 1)][2], data)

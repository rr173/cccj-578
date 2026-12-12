#!/usr/bin/env python3
"""Acceptance check for :mod:`rsrcfork.workspace`.

Builds a workspace from a synthetic resource file with four permanent 1 MiB
incompressible resources and one churning 1 MiB resource.  It then:

* commits 64 transactions that each replace the churning resource and update a
  small sibling resource,
* registers eight snapshots at different commit points (all before the last
  commit),
* starts an export of an old snapshot to a deliberately slow seekable
  destination while other work commits the final edit and compacts,
* verifies the old export still completes correctly,
* checks that the workspace, excluding the source and exported files, stays
  within 18 MiB after compaction,
* reopens the workspace and verifies that the current state and all eight
  snapshots still export byte-correct content.

Run: python3 scripts/workspace_acceptance.py [output_dir]
"""

import io
import os
import struct
import sys
import threading
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

import rsrcfork  # noqa: E402
from rsrcfork import workspace  # noqa: E402

MIB = 1024 * 1024
BUDGET_BYTES = 18 * MIB
COMMITS = 64
SNAPSHOT_POINTS = [0, 8, 16, 24, 32, 40, 48, 56]
LAST_COMMIT = COMMITS  # The final commit happens after every snapshot point.

_HEADER = struct.Struct(">IIII112s128s")
_DATA_HEADER = struct.Struct(">I")
_MAP_HEADER = struct.Struct(">16x4x2xHHH")
_TYPE_LIST_HEADER = struct.Struct(">H")
_TYPE_ENTRY = struct.Struct(">4sHH")
_REFERENCE = struct.Struct(">hHI4x")


def make_inexpressible_data(length: int, seed: int) -> bytes:
	"""Deterministic pseudo-random bytes that do not compress."""

	out = bytearray(length)
	x = seed & 0xFFFFFFFF
	for offset in range(0, length, 4):
		x = (x * 1664525 + 1013904223) & 0xFFFFFFFF
		out[offset:offset + 4] = x.to_bytes(4, "little")
	return bytes(out[:length])


def write_rsrc(path: Path, resources) -> None:
	"""Write a minimal standard .rsrc from (type, id, name, attrs, data) tuples."""

	data_section = bytearray()
	entries = []
	for resource_type, resource_id, name, attributes, data in resources:
		offset = len(data_section)
		data_section.extend(_DATA_HEADER.pack(len(data)) + data)
		entries.append((resource_type, resource_id, name, attributes, offset))

	by_type = {}
	for entry in entries:
		by_type.setdefault(entry[0], []).append(entry)
	type_order = list(by_type)

	map_offset = _HEADER.size + len(data_section)
	type_list = bytearray()
	if type_order:
		type_list.extend(_TYPE_LIST_HEADER.pack(len(type_order) - 1))
	else:
		type_list.extend(_TYPE_LIST_HEADER.pack(0xFFFF))

	table = bytearray()
	for resource_type in type_order:
		table.extend(_TYPE_ENTRY.pack(resource_type, len(by_type[resource_type]) - 1, 0))
	reference_base = _TYPE_LIST_HEADER.size + len(table)
	reference_lists = bytearray()
	offsets = {}
	cursor = reference_base
	for resource_type in type_order:
		offsets[resource_type] = cursor
		for resource_type2, resource_id, name, attributes, offset in by_type[resource_type]:
			reference_lists.extend(_REFERENCE.pack(resource_id, 0xFFFF, (attributes << 24) | (offset & 0xFFFFFF)))
		cursor += _REFERENCE.size * len(by_type[resource_type])
	for resource_type in type_order:
		type_list.extend(_TYPE_ENTRY.pack(resource_type, len(by_type[resource_type]) - 1, offsets[resource_type]))
	type_list.extend(reference_lists)

	name_list_offset = _MAP_HEADER.size + len(type_list)
	map_blob = _MAP_HEADER.pack(0, _MAP_HEADER.size, name_list_offset) + bytes(type_list)
	header = _HEADER.pack(_HEADER.size, map_offset, len(data_section), len(map_blob), b"\0" * 112, b"\0" * 128)
	path.write_bytes(header + bytes(data_section) + map_blob)


def directory_size(root: Path) -> int:
	return sum(os.path.getsize(os.path.join(dirpath, name)) for dirpath, _dirs, names in os.walk(root) for name in names)


def assert_export(exported_bytes, expected) -> None:
	"""Check that an exported byte string is a standard .rsrc with the expected data."""

	rf = rsrcfork.ResourceFile(io.BytesIO(bytes(exported_bytes)))
	try:
		for (resource_type, resource_id), data in expected.items():
			if resource_type not in rf or resource_id not in rf[resource_type]:
				raise AssertionError(f"exported file is missing {resource_type!r} ({resource_id})")
			if rf[resource_type][resource_id].data != data:
				raise AssertionError(f"exported data for {resource_type!r} ({resource_id}) does not match")
	finally:
		rf.close()


class SlowSeekableStream(io.RawIOBase):
	"""Seekable destination that stalls once after its first write."""

	def __init__(self) -> None:
		super().__init__()
		self._data = bytearray()
		self._pos = 0
		self.started = threading.Event()
		self.release = threading.Event()

	def writable(self) -> bool:
		return True

	def seekable(self) -> bool:
		return True

	def tell(self) -> int:
		return self._pos

	def seek(self, offset: int, whence: int = 0) -> int:
		if whence == 0:
			self._pos = offset
		elif whence == 1:
			self._pos += offset
		else:
			self._pos = len(self._data) + offset
		return self._pos

	def write(self, b: bytes) -> int:
		b = bytes(b)
		end = self._pos + len(b)
		if end > len(self._data):
			self._data.extend(b"\0" * (end - len(self._data)))
		self._data[self._pos:end] = b
		self._pos = end
		if not self.started.is_set():
			self.started.set()
			self.release.wait(30)
		return len(b)

	def to_bytes(self) -> bytes:
		return bytes(self._data)


def main() -> int:
	out_dir = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(tempfile.mkdtemp(prefix="rsrcfork-workspace-acceptance-"))
	out_dir.mkdir(parents=True, exist_ok=True)
	source = out_dir / "source.rsrc"
	wsdir = out_dir / "workspace"

	permanent = [make_inexpressible_data(MIB, 1000 + i) for i in range(4)]
	churn_values = [make_inexpressible_data(MIB, 3000 + n) for n in range(COMMITS + 1)]
	small_values = [("small-%d" % n).encode() for n in range(COMMITS + 1)]

	resources = [
		(b"PERM", i + 1, b"perm-%d" % i, rsrcfork.ResourceAttrs.resPreload.value, permanent[i])
		for i in range(4)
	]
	resources.append((b"CHRN", 1, b"churn", 0, churn_values[0]))
	resources.append((b"SMAL", 1, b"small", rsrcfork.ResourceAttrs.resLocked.value, small_values[0]))
	write_rsrc(source, resources)

	ws = workspace.create_workspace(wsdir, source)
	os.unlink(source)

	expected_snapshot = {}
	for n in range(COMMITS + 1):
		txn = ws.transaction()
		txn.replace((b"CHRN", 1), churn_values[n])
		txn.replace((b"SMAL", 1), small_values[n], name=b"small", attributes=rsrcfork.ResourceAttrs.resLocked)
		result = txn.commit()
		if n in SNAPSHOT_POINTS:
			name = "snap-%02d" % n
			ws.snapshot(name, state=result.state_id)
			expected_snapshot[name] = {
				(b"PERM", i + 1): permanent[i] for i in range(4)
			}
			expected_snapshot[name][(b"CHRN", 1)] = churn_values[n]
			expected_snapshot[name][(b"SMAL", 1)] = small_values[n]

	expected_current = {(b"PERM", i + 1): permanent[i] for i in range(4)}
	expected_current[(b"CHRN", 1)] = churn_values[LAST_COMMIT]
	expected_current[(b"SMAL", 1)] = small_values[LAST_COMMIT]

	oldest_snapshot = "snap-%02d" % SNAPSHOT_POINTS[0]
	slow = SlowSeekableStream()
	export_result = {}

	def run_old_export() -> None:
		# A separate workspace handle simulates another process.
		other = workspace.open_workspace(wsdir)
		other.export_snapshot(oldest_snapshot, slow)
		export_result["data"] = slow.to_bytes()

	thread = threading.Thread(target=run_old_export)
	thread.start()
	if not slow.started.wait(30):
		raise RuntimeError("slow export did not start")
	start = time.monotonic()
	ws.commit(set={(b"CHRN", 1): churn_values[LAST_COMMIT], (b"SMAL", 1): small_values[LAST_COMMIT]})
	compaction = ws.compact()
	elapsed = time.monotonic() - start
	print("final edit and compaction completed in %.2f s: %r" % (elapsed, compaction))

	slow.release.set()
	thread.join(60)
	if thread.is_alive():
		raise RuntimeError("slow export did not finish")
	assert_export(export_result["data"], expected_snapshot[oldest_snapshot])
	print("old snapshot export completed correctly (%d bytes)" % len(export_result["data"]))

	workspace_size = directory_size(wsdir)
	print("workspace size: %d bytes (%.2f MiB), limit %d bytes" % (workspace_size, workspace_size / MIB, BUDGET_BYTES))
	if workspace_size > BUDGET_BYTES:
		print("WORKSPACE ACCEPTANCE FAILED: workspace exceeds the 18 MiB budget")
		return 1

	reopened = workspace.open_workspace(wsdir)
	if sorted(reopened.list_snapshots()) != sorted(expected_snapshot):
		raise AssertionError("snapshots were lost after reopening: %r" % (reopened.list_snapshots(),))
	exported_path = out_dir / "current.rsrc"
	reopened.export(exported_path)
	with rsrcfork.open(exported_path, fork="data") as exported_file:
		for (resource_type, resource_id), data in expected_current.items():
			if exported_file[resource_type][resource_id].data != data:
				raise AssertionError(f"current export mismatch for {resource_type!r} ({resource_id})")
	os.unlink(exported_path)
	assert_export(reopened.export_bytes(), expected_current)
	print("current state export is correct")
	for name, expected in expected_snapshot.items():
		buf = io.BytesIO()
		reopened.export_snapshot(name, buf)
		assert_export(buf.getvalue(), expected)
	print("all %d snapshot exports are correct after reopening" % len(expected_snapshot))
	print("WORKSPACE ACCEPTANCE PASSED")
	return 0


if __name__ == "__main__":
	import tempfile
	sys.exit(main())

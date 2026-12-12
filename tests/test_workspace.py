"""Tests for rsrcfork.workspace: revision workspaces, snapshots and compaction."""

import io
import os
import pathlib
import shutil
import tempfile
import threading
import unittest

import rsrcfork
from rsrcfork import workspace

DATA_DIR = pathlib.Path(__file__).parent / "data"
TESTFILE_RSRC_FILE = DATA_DIR / "testfile.rsrc"


def read_export(path_or_stream):
	"""Parse an exported .rsrc with the regular rsrcfork reader."""

	if isinstance(path_or_stream, (str, os.PathLike)):
		return rsrcfork.open(path_or_stream, fork="data")
	return rsrcfork.ResourceFile(io.BytesIO(path_or_stream))


def _picklable_writer(args):
	"""Module-level worker so multiprocessing can pickle it."""

	path, tag = args
	other = workspace.open_workspace(path)
	sequences = []
	for n in range(10):
		value = ("%s-%d" % (tag, n)).encode()
		result = other.commit(set={(b"PAIR", 1): value, (b"PAIR", 2): value})
		sequences.append(result.sequence)
	return sequences


class WorkspaceTestBase(unittest.TestCase):
	def setUp(self):
		self._tempdir = tempfile.TemporaryDirectory()
		self.addCleanup(self._tempdir.cleanup)
		self.dir = self._tempdir.name

	def path(self, name):
		return os.path.join(self.dir, name)

	def make_workspace(self, name="ws"):
		return workspace.create_workspace(self.path(name), TESTFILE_RSRC_FILE)


class WorkspaceBasicsTests(WorkspaceTestBase):
	def test_create_reads_original(self):
		ws = self.make_workspace()
		with rsrcfork.open(TESTFILE_RSRC_FILE, fork="data") as src:
			for resource_type in src:
				for resource_id, resource in src[resource_type].items():
					self.assertEqual(ws.current.data((resource_type, resource_id)), resource.data)
					self.assertEqual(ws.current.get_resource((resource_type, resource_id)).name, resource.name)
					self.assertEqual(
						ws.current.get_resource((resource_type, resource_id)).attributes,
						resource.attributes,
					)
		resource = ws.current.get_resource((b"STR ", 128))
		self.assertEqual(len(resource.data), 39)

	def test_workspace_survives_source_removal(self):
		source = self.path("source.rsrc")
		shutil.copy(TESTFILE_RSRC_FILE, source)
		ws = workspace.create_workspace(self.path("ws"), source)
		os.unlink(source)  # The source may be moved away after initialization.
		reopened = workspace.open_workspace(self.path("ws"))
		self.assertEqual(reopened.current.data((b"STR ", 128)), ws.current.data((b"STR ", 128)))

	def test_reopen_from_directory_only(self):
		self.make_workspace()
		reopened = workspace.open_workspace(self.path("ws"))
		self.assertEqual(len(reopened.current.keys()), 4)
		with self.assertRaises(workspace.WorkspaceNotFoundError):
			workspace.open_workspace(self.path("does-not-exist"))

	def test_create_refuses_existing_workspace(self):
		self.make_workspace()
		with self.assertRaises(workspace.WorkspaceExistsError):
			workspace.create_workspace(self.path("ws"), TESTFILE_RSRC_FILE)

	def test_create_replaces_workspace_when_asked(self):
		ws = self.make_workspace()
		ws.commit(set={(b"STR ", 128): b"replacement"})
		ws = workspace.create_workspace(self.path("ws"), TESTFILE_RSRC_FILE, replace=True)
		with rsrcfork.open(TESTFILE_RSRC_FILE, fork="data") as src:
			self.assertEqual(ws.current.data((b"STR ", 128)), src[b"STR "][128].data)


class WorkspaceTransactionTests(WorkspaceTestBase):
	def test_add_replace_delete_atomically(self):
		ws = self.make_workspace()
		txn = ws.transaction()
		txn.replace((b"STR ", 128), b"edited", name=b"edited name", attributes=rsrcfork.ResourceAttrs.resPurgeable)
		txn.add((b"NEW ", 1), b"added")
		txn.delete((b"STR ", 131))
		result = txn.commit()
		self.assertEqual(result.added, [workspace.ResourceKey(b"NEW ", 1)])
		self.assertIn(workspace.ResourceKey(b"STR ", 131), result.deleted)

		state = ws.current
		# Unchanged resources keep their data, names and attributes.
		with rsrcfork.open(TESTFILE_RSRC_FILE, fork="data") as src:
			self.assertEqual(state.data((b"STR ", 129)), src[b"STR "][129].data)
			self.assertEqual(state.get_resource((b"STR ", 130)).name, src[b"STR "][130].name)
			self.assertEqual(state.get_resource((b"STR ", 130)).attributes, src[b"STR "][130].attributes)
		self.assertEqual(state.data((b"STR ", 128)), b"edited")
		self.assertEqual(state.get_resource((b"STR ", 128)).name, b"edited name")
		self.assertEqual(state.data((b"NEW ", 1)), b"added")
		self.assertNotIn(workspace.ResourceKey(b"STR ", 131), state.keys())

	def test_failed_transaction_changes_nothing(self):
		ws = self.make_workspace()
		before = ws.current_state_id
		with self.assertRaises(workspace.ResourceExistsError):
			ws.commit(add={(b"STR ", 128): b"duplicate"})
		with self.assertRaises(workspace.ResourceNotFoundError):
			ws.commit(delete={(b"NOPE", 1): None})
		with self.assertRaises(workspace.ResourceNotFoundError):
			ws.commit(replace={(b"NOPE", 1): b"value"})
		self.assertEqual(ws.current_state_id, before)

	def test_transaction_context_manager(self):
		ws = self.make_workspace()
		with ws.transaction() as txn:
			txn.set((b"STR ", 128), b"in context")
		self.assertEqual(ws.current.data((b"STR ", 128)), b"in context")
		with self.assertRaises(RuntimeError):
			with ws.transaction() as txn:
				txn.set((b"STR ", 128), b"aborted")
				raise RuntimeError
		self.assertEqual(ws.current.data((b"STR ", 128)), b"in context")

	def test_export_preserves_header_metadata(self):
		ws = self.make_workspace()
		buf = io.BytesIO()
		ws.export(buf)
		with rsrcfork.open(TESTFILE_RSRC_FILE, fork="data") as source:
			with rsrcfork.ResourceFile(io.BytesIO(buf.getvalue())) as exported:
				self.assertEqual(exported.header_system_data, source.header_system_data)
				self.assertEqual(exported.header_application_data, source.header_application_data)
				self.assertEqual(exported.file_attributes, source.file_attributes)

	def test_bulk_and_flexible_call_forms(self):
		ws = self.make_workspace()
		txn = ws.transaction()
		txn.set_many({
			(b"STR ", 128): b"one",
			(b"STR ", 129): (b"two", b"name", 0x10),
		})
		txn.set(b"STR2", 5, b"three")
		txn.add(key=(b"STR2", 6), data=b"four", name=b"four name")
		txn.commit()
		self.assertEqual(ws.current.data(b"STR ", 128), b"one")
		self.assertEqual(ws.current.get_resource(b"STR ", 129).name, b"name")
		self.assertEqual(ws.current.data(b"STR2", 5), b"three")
		self.assertEqual(ws.current.get_resource(type=b"STR2", id=6).data, b"four")

	def test_invalid_keys_and_names_rejected(self):
		ws = self.make_workspace()
		for bad_id in (-0x8001, 0x8000):
			with self.assertRaises(workspace.TransactionError):
				ws.commit(set={(b"STR ", bad_id): b"value"})
		with self.assertRaises(workspace.TransactionError):
			ws.commit(set={(b"STR ", 1): (b"value", b"n" * 256, 0)})

	def test_export_result_is_standard_rsrc(self):
		ws = self.make_workspace()
		ws.commit(set={(b"STR ", 128): (b"exported", b"name", rsrcfork.ResourceAttrs.resPreload)})
		buf = io.BytesIO()
		ws.export(buf)
		with read_export(buf.getvalue()) as exported:
			self.assertEqual(exported[b"STR "][128].data, b"exported")
			self.assertEqual(exported[b"STR "][128].name, b"name")
			self.assertEqual(exported[b"STR "][128].attributes, rsrcfork.ResourceAttrs.resPreload)
			self.assertEqual(len(list(exported)), len(ws.current))

	def test_empty_state_exports(self):
		ws = self.make_workspace()
		txn = ws.transaction()
		for key in ws.current.keys():
			txn.delete(key)
		txn.commit()
		buf = io.BytesIO()
		ws.export(buf)
		self.assertEqual(len(read_export(buf.getvalue())), 0)


class WorkspaceConcurrencyTests(WorkspaceTestBase):
	def test_writers_serialize_consistent_order(self):
		ws = self.make_workspace()
		ws.commit(set={(b"PAIR", 1): b"0", (b"PAIR", 2): b"0"})

		import multiprocessing

		with multiprocessing.Pool(2) as pool:
			results = pool.map(_picklable_writer, [(self.path("ws"), "a"), (self.path("ws"), "b")])
		all_sequences = sorted(sequence for sequences in results for sequence in sequences)
		# Successful commits received distinct, strictly increasing sequence numbers.
		self.assertEqual(len(all_sequences), len(set(all_sequences)))
		# The setup commit above also consumed a sequence number.
		self.assertEqual(all_sequences, list(range(2, len(all_sequences) + 2)))
		state = ws.current
		self.assertEqual(state.data((b"PAIR", 1)), state.data((b"PAIR", 2)))


class WorkspaceRecoveryTests(WorkspaceTestBase):
	def test_repair_restores_current_from_snapshot(self):
		ws = self.make_workspace()
		ws.commit(set={(b"STR ", 128): b"snapshot value"})
		ws.snapshot("good")
		ws.commit(set={(b"STR ", 128): b"broken value"})
		# Damage the current state file externally (interrupted writes cannot
		# do this, but a truncated disk can).
		with open(ws._state_path(ws.current_state_id), "r+b") as f:
			f.truncate(10)
		with self.assertRaises(workspace.WorkspaceCorruptionError):
			ws.current.data((b"STR ", 128))
		actions = ws.repair()
		self.assertTrue(actions)
		self.assertEqual(ws.current.data((b"STR ", 128)), b"snapshot value")
		self.assertEqual(ws.list_snapshots(), ["good"])

	def test_interrupted_commit_keeps_previous_state(self):
		ws = self.make_workspace()
		ws.commit(set={(b"STR ", 128): b"committed"})
		ws.snapshot("before")
		before = ws.current_state_id
		# Simulate a killed writer: a leftover temp file but no new manifest.
		with open(os.path.join(self.path("ws"), ".manifest.json.tmp-1234-dead"), "wb") as f:
			f.write(b"{ partial")
		reopened = workspace.open_workspace(self.path("ws"))
		self.assertEqual(reopened.current_state_id, before)
		self.assertEqual(reopened.current.data((b"STR ", 128)), b"committed")
		self.assertEqual(reopened.list_snapshots(), ["before"])
		reopened.compact()
		self.assertEqual(reopened.current.data((b"STR ", 128)), b"committed")


class WorkspaceSnapshotTests(WorkspaceTestBase):
	def test_snapshot_is_isolated_from_later_edits(self):
		ws = self.make_workspace()
		ws.commit(set={(b"STR ", 128): b"version 1"})
		snapshot = ws.snapshot("v1")
		ws.commit(set={(b"STR ", 128): b"version 2"})
		self.assertEqual(ws.current.data((b"STR ", 128)), b"version 2")
		self.assertEqual(snapshot.state.data((b"STR ", 128)), b"version 1")

	def test_snapshot_survives_reopen(self):
		ws = self.make_workspace()
		ws.commit(set={(b"STR ", 128): b"v1"})
		ws.snapshot("release")
		reopened = workspace.open_workspace(self.path("ws"))
		self.assertEqual(reopened.list_snapshots(), ["release"])
		self.assertEqual(reopened.get_snapshot("release").state.data((b"STR ", 128)), b"v1")

	def test_release_snapshot(self):
		ws = self.make_workspace()
		ws.snapshot("gone")
		self.assertEqual(ws.list_snapshots(), ["gone"])
		ws.release_snapshot("gone")
		self.assertEqual(ws.list_snapshots(), [])
		with self.assertRaises(workspace.SnapshotNotFoundError):
			ws.get_snapshot("gone")

	def test_duplicate_snapshot_rejected(self):
		ws = self.make_workspace()
		ws.snapshot("dup")
		with self.assertRaises(workspace.SnapshotExistsError):
			ws.snapshot("dup")

	def test_snapshot_export(self):
		ws = self.make_workspace()
		ws.commit(set={(b"STR ", 128): b"snapshot value"})
		ws.snapshot("v")
		ws.commit(set={(b"STR ", 128): b"current value"})
		buf = io.BytesIO()
		ws.export_snapshot("v", buf)
		with read_export(buf.getvalue()) as exported:
			self.assertEqual(exported[b"STR "][128].data, b"snapshot value")
		buf = io.BytesIO()
		ws.export(buf)
		with read_export(buf.getvalue()) as exported:
			self.assertEqual(exported[b"STR "][128].data, b"current value")

	def test_export_started_before_later_edits_is_stable(self):
		ws = self.make_workspace()
		ws.commit(set={(b"STR ", 128): b"old value"})
		ws.snapshot("old")

		dest = SlowDestination()
		result = {}

		def run_export():
			ws.export_snapshot("old", dest)
			result["data"] = dest.bytes()

		thread = threading.Thread(target=run_export)
		thread.start()
		self.assertTrue(dest.started.wait(10))
		ws.commit(set={(b"STR ", 128): b"new value"})
		dest.release.set()
		thread.join(30)
		self.assertFalse(thread.is_alive())
		with read_export(result["data"]) as exported:
			self.assertEqual(exported[b"STR "][128].data, b"old value")


class SlowDestination(io.RawIOBase):
	"""A seekable destination that stalls once after its first write.

	Used to prove that a commit can complete while an export's destination
	stream is still being written, and that the export keeps using the state
	selected when it started.
	"""

	def __init__(self):
		super().__init__()
		self._data = bytearray()
		self._pos = 0
		self.started = threading.Event()
		self.release = threading.Event()

	def writable(self):
		return True

	def seekable(self):
		return True

	def tell(self):
		return self._pos

	def seek(self, offset, whence=0):
		if whence == 0:
			self._pos = offset
		elif whence == 1:
			self._pos += offset
		else:
			self._pos = len(self._data) + offset
		return self._pos

	def write(self, b):
		b = bytes(b)
		end = self._pos + len(b)
		if end > len(self._data):
			self._data.extend(b"\0" * (end - len(self._data)))
		self._data[self._pos:end] = b
		self._pos = end
		if not self.started.is_set():
			self.started.set()
			self.release.wait(10)
		return len(b)

	def bytes(self):
		return bytes(self._data)


if __name__ == "__main__":
	unittest.main()

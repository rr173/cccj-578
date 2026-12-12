"""Local revision workspaces for resource files.

A revision workspace is a self-contained on-disk directory that holds a
mutable, versioned copy of a resource file. It is initialized from an existing,
valid, uncompressed ``.rsrc`` file; afterwards the original file is no longer
needed, and any process can reopen the workspace using only its directory.

The workspace supports:

* transactional edits (add, replace or delete any number of resources in one
  atomic commit, leaving all other resources, names and attributes untouched),
* named snapshots of committed states that can be registered or released,
* exporting the current state or any retained snapshot to a caller-provided
  seekable binary stream as a standard ``.rsrc`` file,
* compaction (garbage collection) that reclaims disk space used by superseded
  resource data, unreferenced states and released snapshots.

All persistent data is content-addressed and published with atomic file
replacement, so a process killed at any point leaves the workspace either at a
fully committed state or at the previously committed state. Writers are
serialized with an exclusive file lock, so successful transactions from
different processes take effect in one consistent order, and readers never
observe a partially applied transaction.

Exports stream directly from immutable blob files and never hold the writer
lock while writing to the destination. A short-lived lease records the blobs
needed by an in-progress export, so compaction can run, and reclaim every other
unreferenced blob, while a slow destination stream is still being written.
"""

import collections
import collections.abc
import hashlib
import io
import json
import os
import struct
import time
import typing
import uuid

from . import api
from .preview import ResourceKey, ResourceKeyError, coerce_key

try:
	import fcntl
except ImportError:  # pragma: no cover - Windows
	fcntl = None  # type: ignore[assignment]

try:
	import msvcrt
except ImportError:  # pragma: no cover - non-Windows
	msvcrt = None  # type: ignore[assignment]


__all__ = [
	"WorkspaceError",
	"WorkspaceFormatError",
	"WorkspaceNotFoundError",
	"WorkspaceExistsError",
	"WorkspaceCorruptionError",
	"TransactionError",
	"ResourceNotFoundError",
	"ResourceExistsError",
	"SnapshotError",
	"SnapshotNotFoundError",
	"SnapshotExistsError",
	"WorkspaceConflictError",
	"ResourceSpec",
	"Resource",
	"WorkspaceResource",
	"WorkspaceState",
	"Transaction",
	"CommitResult",
	"Snapshot",
	"CompactionResult",
	"Workspace",
	"RevisionWorkspace",
	"create",
	"create_workspace",
	"init_workspace",
	"initialize",
	"initialize_workspace",
	"init",
	"new_workspace",
	"open_workspace",
	"open_revision_workspace",
	"reopen_workspace",
	"workspace_exists",
	"open_workspace_directory",
	"load_workspace",
	"load",
	"is_workspace",
	"DEFAULT_LEASE_SECONDS",
]

# Name of the workspace manifest file. The manifest is the only file whose
# replacement changes what is committed; all other files are immutable once
# they are referenced from it.
_MANIFEST_NAME = "manifest.json"
_STATES_DIR = "states"
_BLOBS_DIR = "blobs"
_LEASES_DIR = "leases"
_LOCK_NAME = "lock"

WORKSPACE_FORMAT = 1
STATE_FORMAT = 1

# A lease is considered abandoned (and its blobs reclaimable) once it is older
# than this many seconds. Exports refresh their lease at the start of each
# resource copy and at least once a minute, and compaction only trusts leases
# that are this fresh, so this only needs to cover the maximum disk write
# latency of one resource on a slow destination.
DEFAULT_LEASE_SECONDS = 24 * 60 * 60

_FILE_HEADER_SIZE = api.STRUCT_RESOURCE_HEADER.size
_MAP_HEADER_SIZE = api.STRUCT_RESOURCE_MAP_HEADER.size
_REFERENCE_SIZE = api.STRUCT_RESOURCE_REFERENCE.size
_TYPE_ENTRY_SIZE = api.STRUCT_RESOURCE_TYPE.size
_TYPE_LIST_HEADER_SIZE = api.STRUCT_RESOURCE_TYPE_LIST_HEADER.size

_MAX_DATA_OFFSET = (1 << 24) - 1
_MAX_16 = 0xffff
_MIN_RESOURCE_ID = -0x8000
_MAX_RESOURCE_ID = 0x7fff
_MAX_NAME_LENGTH = 255
_COPY_CHUNK_SIZE = 64 * 1024


class WorkspaceError(Exception):
	"""Base class for all workspace-related errors."""


class WorkspaceFormatError(WorkspaceError):
	"""The workspace (or its manifest/state files) is malformed."""


class WorkspaceNotFoundError(WorkspaceError, FileNotFoundError):
	"""The requested workspace directory does not exist or is not initialized."""


class WorkspaceExistsError(WorkspaceError):
	"""A workspace already exists at the given location."""


class WorkspaceCorruptionError(WorkspaceError):
	"""Persistent workspace data is missing or does not match its content hash."""


class TransactionError(WorkspaceError):
	"""A transaction is invalid and was not committed."""


class ResourceNotFoundError(TransactionError, KeyError):
	"""A resource referenced by a transaction or lookup does not exist."""

	def __str__(self) -> str:
		return str(self.args[0]) if self.args else "resource not found"


class ResourceExistsError(TransactionError):
	"""A resource that should be added already exists."""


class SnapshotError(WorkspaceError):
	"""Base class for snapshot errors."""


class SnapshotNotFoundError(SnapshotError, KeyError):
	"""The requested snapshot does not exist (or was released)."""

	def __str__(self) -> str:
		return str(self.args[0]) if self.args else "snapshot not found"


class SnapshotExistsError(SnapshotError):
	"""A snapshot with the given name already exists."""


class WorkspaceConflictError(WorkspaceError):
	"""An optimistic concurrency check failed."""


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _sha256_bytes(data: bytes) -> str:
	return hashlib.sha256(data).hexdigest()


def _canonical_json(value: typing.Any) -> bytes:
	"""Serialize persistent JSON deterministically.

	Sorting object keys (but not list elements) makes state hashes independent
	of the process that wrote them, while preserving the resource order.
	"""

	return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")


def _fsync_dir(path: str) -> None:
	"""Best-effort fsync of a directory, so renames survive a machine crash."""

	try:
		fd = os.open(path, os.O_RDONLY)
	except OSError:
		return
	try:
		os.fsync(fd)
	except OSError:
		pass
	finally:
		os.close(fd)


def _atomic_write(path: str, data: bytes) -> None:
	"""Write bytes to path atomically (temp file, fsync, rename)."""

	directory = os.path.dirname(path)
	base = os.path.basename(path)
	tmp = os.path.join(directory, f".{base}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
	try:
		with open(tmp, "wb") as f:
			f.write(data)
			f.flush()
			os.fsync(f.fileno())
		os.replace(tmp, path)
	except BaseException:
		try:
			os.unlink(tmp)
		except OSError:
			pass
		raise
	_fsync_dir(directory)


def _write_blob_file(path: str, data: bytes) -> None:
	"""Write an immutable blob file atomically."""

	directory = os.path.dirname(path)
	tmp = os.path.join(directory, f".{os.path.basename(path)}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
	try:
		with open(tmp, "wb") as f:
			f.write(data)
			f.flush()
			os.fsync(f.fileno())
		os.replace(tmp, path)
	except BaseException:
		try:
			os.unlink(tmp)
		except OSError:
			pass
		raise
	_fsync_dir(directory)


def _coerce_name(name: typing.Any) -> typing.Optional[bytes]:
	if name is None:
		return None
	if isinstance(name, str):
		try:
			name = name.encode("macroman")
		except UnicodeEncodeError:
			name = name.encode("ascii")
	if not isinstance(name, (bytes, bytearray)):
		raise TransactionError(f"Resource name must be bytes, str or None, got {name!r}")
	name = bytes(name)
	if len(name) > _MAX_NAME_LENGTH:
		raise TransactionError(f"Resource name is too long ({len(name)} bytes, maximum is {_MAX_NAME_LENGTH})")
	return name


def _coerce_data(data: typing.Any) -> bytes:
	if isinstance(data, (bytes, bytearray, memoryview)):
		return bytes(data)
	if hasattr(data, "read") and not isinstance(data, (str, bytes, bytearray)):
		return bytes(data.read())  # type: ignore[union-attr]
	raise TransactionError(f"Resource data must be bytes-like, got {type(data).__name__}")


def _coerce_attributes(attributes: typing.Any) -> int:
	if attributes is None:
		return 0
	if isinstance(attributes, bool):
		raise TransactionError(f"Resource attributes must be an integer or ResourceAttrs, got {attributes!r}")
	if hasattr(attributes, "value") and not isinstance(attributes, int):
		attributes = attributes.value
	if not isinstance(attributes, int):
		raise TransactionError(f"Resource attributes must be an integer or ResourceAttrs, got {attributes!r}")
	value = int(attributes)
	if value < 0 or value > 0xff:
		raise TransactionError(f"Resource attributes must fit in one byte, got {value}")
	# New resource values are always uncompressed bytes. The resCompressed flag
	# is meaningless for stored (already decompressed) data and is dropped, so
	# callers can pass an imported resource's attribute set unchanged.
	return value & ~api.ResourceAttrs.resCompressed.value


def _coerce_key(key: typing.Any) -> ResourceKey:
	try:
		return coerce_key(key)
	except ResourceKeyError as e:
		raise TransactionError(str(e)) from e


def _is_key_like(value: typing.Any) -> bool:
	if isinstance(value, ResourceKey):
		return True
	if isinstance(value, (tuple, list)) and len(value) == 2:
		type_value, id_value = value
		return (
			isinstance(type_value, (bytes, bytearray, str))
			and isinstance(id_value, int)
			and not isinstance(id_value, bool)
		)
	return False


def _coerce_key_like(value: typing.Any) -> ResourceKey:
	if isinstance(value, ResourceKey):
		return _coerce_key(value)
	if isinstance(value, (tuple, list)) and len(value) == 2:
		return _coerce_key((value[0], value[1]))
	return _coerce_key(value)


# ---------------------------------------------------------------------------
# Resource model
# ---------------------------------------------------------------------------


class ResourceSpec(object):
	"""A resource value that can be stored in a workspace.

	The value of a resource is its uncompressed data together with an optional
	name and attributes. Type and ID are supplied separately (they identify the
	resource within a transaction or state).
	"""

	__slots__ = ("data", "name", "attributes")

	data: bytes
	name: typing.Optional[bytes]
	attributes: int

	def __init__(self, data: typing.Any, name: typing.Any = None, attributes: typing.Any = 0) -> None:
		self.data = _coerce_data(data)
		self.name = _coerce_name(name)
		self.attributes = _coerce_attributes(attributes)

	def __repr__(self) -> str:
		length = len(self.data)
		name_repr = repr(self.name) if self.name is not None else "None"
		return f"<{type(self).__qualname__} {length} bytes, name {name_repr}, attributes 0x{self.attributes:02x}>"

	def __eq__(self, other: object) -> bool:
		if not isinstance(other, ResourceSpec):
			return NotImplemented
		return (self.data, self.name, self.attributes) == (other.data, other.name, other.attributes)

	def __hash__(self) -> int:
		return hash((self.data, self.name, self.attributes))


def _parse_lookup_key(args: typing.Tuple[typing.Any, ...], kwargs: typing.MutableMapping[str, typing.Any]) -> ResourceKey:
	kwargs = dict(kwargs)
	key_kw = kwargs.pop("key", None)
	type_kw = kwargs.pop("type", kwargs.pop("resource_type", None))
	id_kw = kwargs.pop("id", kwargs.pop("resource_id", None))
	if kwargs:
		raise TransactionError(f"Unexpected keyword arguments: {sorted(kwargs)}")
	if key_kw is not None:
		return _coerce_key_like(key_kw)
	if type_kw is not None and id_kw is not None:
		return _coerce_key_like((type_kw, id_kw))
	if len(args) == 2 and not _is_key_like(args[0]):
		return _coerce_key_like((args[0], args[1]))
	if len(args) == 1:
		return _coerce_key_like(args[0])
	raise TransactionError("A resource key (type and signed ID) is required")


def _parse_keyed_value(
	args: typing.Tuple[typing.Any, ...],
	kwargs: typing.MutableMapping[str, typing.Any],
	require_value: bool = True,
) -> typing.Tuple[ResourceKey, typing.Optional[ResourceSpec]]:
	"""Parse the flexible mutation call forms of a :class:`Transaction`.

	Accepted forms::

	    (key, value)
	    (key, data, name, attributes)
	    (type, id, value)
	    (type, id, data, name, attributes)
	    key=..., value=...  /  key=..., data=..., name=..., attributes=...

	``key`` and ``type`` may be :class:`ResourceKey`, a ``(type, id)`` pair, a
	4-byte type object or, for ``type``, a string. Returns ``(key, spec)``;
	``spec`` is None when ``require_value`` is false.
	"""

	kwargs = dict(kwargs)
	type_kw = kwargs.pop("type", kwargs.pop("resource_type", None))
	id_kw = kwargs.pop("id", kwargs.pop("resource_id", None))
	key_kw = kwargs.pop("key", None)
	value = kwargs.pop("value", None)
	data = kwargs.pop("data", kwargs.pop("contents", kwargs.pop("resource_data", None)) if require_value else None)
	name = kwargs.pop("name", None)
	attributes = kwargs.pop("attributes", kwargs.pop("attrs", 0))
	if kwargs:
		raise TransactionError(f"Unexpected keyword arguments: {sorted(kwargs)}")

	rest = list(args)

	# Determine the key.
	if key_kw is not None:
		key = _coerce_key_like(key_kw)
	elif type_kw is not None:
		if id_kw is not None:
			key = _coerce_key_like((type_kw, id_kw))
		elif rest and isinstance(rest[0], int) and not isinstance(rest[0], bool):
			key = _coerce_key_like((type_kw, rest.pop(0)))
		else:
			raise TransactionError("A resource ID is required together with the type")
	else:
		if not rest:
			raise TransactionError("A resource key (type and signed ID) is required")
		if _is_key_like(rest[0]):
			key = _coerce_key_like(rest.pop(0))
		elif len(rest) >= 2:
			key = _coerce_key_like((rest.pop(0), rest.pop(0)))
		else:
			raise TransactionError("A resource key (type and signed ID) is required")

	# Determine the value.
	if value is not None:
		if rest or data is not None:
			raise TransactionError("Resource value was supplied twice")
		return key, _coerce_spec(value)
	if data is not None:
		if rest:
			raise TransactionError("Resource value was supplied twice")
		if name is not None or attributes:
			return key, _coerce_spec((data, name, attributes))
		return key, _coerce_spec(data)
	if not rest:
		if require_value:
			raise TransactionError("A resource value (data) is required")
		return key, None
	if len(rest) > 3:
		raise TransactionError("Too many positional arguments for a resource value")
	if len(rest) == 1:
		item = rest[0]
		if isinstance(item, ResourceSpec):
			return key, item
		if isinstance(item, tuple) and len(item) in (2, 3):
			return key, _coerce_spec(item)
		if name is not None or attributes:
			return key, _coerce_spec((item, name, attributes))
		return key, _coerce_spec(item)
	candidate_name = rest[1] if len(rest) > 1 else name
	candidate_attrs = rest[2] if len(rest) > 2 else attributes
	return key, _coerce_spec((rest[0], candidate_name, candidate_attrs))




class Resource(object):
	"""A resource as exposed by a workspace state (a lightweight descriptor)."""

	__slots__ = ("_state", "key")

	key: ResourceKey

	def __init__(self, state: "WorkspaceState", key: ResourceKey) -> None:
		self._state = state
		self.key = key

	@property
	def type(self) -> bytes:
		return self.key.type

	@property
	def id(self) -> int:
		return self.key.id

	@property
	def resource_type(self) -> bytes:
		return self.key.type

	@property
	def resource_id(self) -> int:
		return self.key.id

	@property
	def record(self) -> dict:
		return self._state._records[self.key]

	@property
	def name(self) -> typing.Optional[bytes]:
		return self.record["name"]

	@property
	def attributes(self) -> api.ResourceAttrs:
		return api.ResourceAttrs(self.record["attributes"])

	@property
	def length(self) -> int:
		return int(self.record["length"])

	@property
	def data(self) -> bytes:
		return self._state._read_resource_data(self.key)

	@property
	def data_raw(self) -> bytes:
		return self.data

	def open(self) -> typing.BinaryIO:
		return io.BytesIO(self.data)

	def open_raw(self) -> typing.BinaryIO:
		return io.BytesIO(self.data)

	@property
	def compressed_info(self) -> None:
		return None

	def __repr__(self) -> str:
		return (
			f"<{type(self).__qualname__} type {self.type!r}, id {self.id}, "
			f"name {self.name!r}, attributes {self.attributes}, data {len(self.data)} bytes>"
		)


# The public workspace-specific name for free-standing resource values.
WorkspaceResource = ResourceSpec


class WorkspaceState(typing.Mapping[bytes, typing.Mapping[int, Resource]]):
	"""An immutable view of one committed workspace state.

	A state is fully described by a manifest record and its content-addressed
	resource list. It can be queried directly, iterated like a
	:class:`rsrcfork.ResourceFile`, or exported as a ``.rsrc`` file.
	"""

	def __init__(
		self,
		workspace: "Workspace",
		state_id: str,
		attributes: int,
		header: typing.Tuple[bytes, bytes],
		records: "collections.OrderedDict[ResourceKey, dict]",
		snapshot_name: typing.Optional[str] = None,
	) -> None:
		self._workspace = workspace
		self.id = state_id
		self.attributes = attributes
		self.header = header
		self._records = records
		self.snapshot_name = snapshot_name
		self._resources_by_type: "collections.OrderedDict[bytes, collections.OrderedDict[int, Resource]]" = collections.OrderedDict()
		for key in records:
			self._resources_by_type.setdefault(key.type, collections.OrderedDict())[key.id] = Resource(self, key)

	def __call__(self) -> "WorkspaceState":
		# Allow both ``ws.current`` and ``ws.current()`` call styles.
		return self

	# Mapping interface (compatible with rsrcfork.ResourceFile).

	def __len__(self) -> int:
		return len(self._resources_by_type)

	def __iter__(self) -> typing.Iterator[bytes]:
		return iter(self._resources_by_type)

	def __contains__(self, key: object) -> bool:
		return key in self._resources_by_type

	def __getitem__(self, key: bytes) -> typing.Mapping[int, Resource]:
		return self._resources_by_type[key]

	# Convenience accessors.

	def keys(self) -> typing.List[ResourceKey]:  # type: ignore[override]
		"""All resource identifiers in this state, in map order."""

		return list(self._records)

	def values(self) -> typing.List[Resource]:  # type: ignore[override]
		return [self._resources_by_type[key.type][key.id] for key in self._records]

	def items(self) -> typing.List[typing.Tuple[ResourceKey, Resource]]:  # type: ignore[override]
		return [(key, self._resources_by_type[key.type][key.id]) for key in self._records]

	def resource_keys(self) -> typing.List[ResourceKey]:
		return self.keys()

	def resource_items(self) -> typing.List[typing.Tuple[ResourceKey, Resource]]:
		return self.items()

	def resources(self) -> typing.List[Resource]:
		return self.values()

	@property
	def resource_count(self) -> int:
		return len(self._records)

	def get_resource(self, *args: typing.Any, **kwargs: typing.Any) -> Resource:
		"""Get a :class:`Resource` by key.

		The key may be a ``(type, id)`` pair, a :class:`ResourceKey`, separate
		``type`` and ``id`` arguments, or the ``key=``/``type=``/``id=``
		keywords.
		"""

		key = _parse_lookup_key(args, kwargs)
		try:
			return self._resources_by_type[key.type][key.id]
		except KeyError:
			raise ResourceNotFoundError(f"Resource {key.type!r} ({key.id}) does not exist") from None

	def data(self, *args: typing.Any, **kwargs: typing.Any) -> bytes:
		return self.get_resource(*args, **kwargs).data

	def read_data(self, *args: typing.Any, **kwargs: typing.Any) -> bytes:
		return self._read_resource_data(_parse_lookup_key(args, kwargs))

	@property
	def digest(self) -> str:
		"""The content hash identifying this state (its state id)."""

		return self.id

	def _read_resource_data(self, key: ResourceKey) -> bytes:
		record = self._records[key]
		return self._workspace._read_blob(record["blob"])

	def __repr__(self) -> str:
		desc = f"state {self.id[:12]}"
		if self.snapshot_name is not None:
			desc = f"snapshot {self.snapshot_name!r}"
		return f"<{type(self).__qualname__} {desc}, {len(self._records)} resources>"


class Snapshot(object):
	"""A named snapshot of a committed state."""

	__slots__ = ("_workspace", "name", "state_id", "created")

	name: str
	state_id: str
	created: float

	def __init__(self, workspace: "Workspace", name: str, state_id: str, created: float) -> None:
		self._workspace = workspace
		self.name = name
		self.state_id = state_id
		self.created = created

	@property
	def state(self) -> WorkspaceState:
		"""The snapshot's state (usable as a mapping, and exportable).

		Raises :class:`SnapshotNotFoundError` if the snapshot has since been
		released (even through a different process).
		"""

		if not self._workspace.has_snapshot(self.name):
			raise SnapshotNotFoundError(f"Snapshot {self.name!r} was released")
		with self._workspace._read_lock():
			try:
				return self._workspace._load_state(self.state_id, snapshot_name=self.name)
			except WorkspaceCorruptionError:
				raise SnapshotNotFoundError(f"Snapshot {self.name!r} was released") from None

	def data(self, *args: typing.Any, **kwargs: typing.Any) -> bytes:
		return self.state.data(*args, **kwargs)

	def export(self, stream: typing.Union[str, os.PathLike, typing.BinaryIO], **kwargs: typing.Any) -> None:
		self._workspace.export_snapshot(self.name, stream, **kwargs)

	def __repr__(self) -> str:
		return f"<{type(self).__qualname__} {self.name!r}, state {self.state_id[:12]}, {len(self.state._records)} resources>"


# ---------------------------------------------------------------------------
# Persistent representation of states
# ---------------------------------------------------------------------------


def _serialize_state(
	attributes: int,
	header: typing.Tuple[bytes, bytes],
	records: "collections.OrderedDict[ResourceKey, dict]",
) -> bytes:
	"""Serialize a state to canonical JSON bytes.

	Each record's ``blob`` field is the SHA-256 of its data, so the serialized
	state is a complete, verifiable description of the state's contents.
	"""

	entries = []
	for key, record in records.items():
		entries.append({
			"type": key.type.hex(),
			"id": key.id,
			"name": None if record["name"] is None else record["name"].hex(),
			"attributes": record["attributes"],
			"length": record["length"],
			"blob": record["blob"],
		})
	return _canonical_json({
		"format": STATE_FORMAT,
		"attributes": attributes,
		"header": [header[0].hex(), header[1].hex()],
		"resources": entries,
	})


def _deserialize_state(data: bytes) -> typing.Tuple[int, typing.Tuple[bytes, bytes], "collections.OrderedDict[ResourceKey, dict]"]:
	try:
		obj = json.loads(data.decode("utf-8"))
	except (UnicodeDecodeError, json.JSONDecodeError) as e:
		raise WorkspaceFormatError(f"Invalid state file: {e}") from e
	if not isinstance(obj, dict) or obj.get("format") != STATE_FORMAT:
		raise WorkspaceFormatError("Unsupported or malformed state file")
	try:
		attributes = int(obj["attributes"])
		header = (bytes.fromhex(obj["header"][0]), bytes.fromhex(obj["header"][1]))
	except (KeyError, TypeError, ValueError, IndexError) as e:
		raise WorkspaceFormatError(f"Malformed state header: {e}") from e
	records: "collections.OrderedDict[ResourceKey, dict]" = collections.OrderedDict()
	seen: typing.Set[ResourceKey] = set()
	for entry in obj.get("resources", []):
		try:
			key = ResourceKey(bytes.fromhex(entry["type"]), int(entry["id"]))
			name = None if entry["name"] is None else bytes.fromhex(entry["name"])
			record = {
				"name": name,
				"attributes": int(entry["attributes"]),
				"length": int(entry["length"]),
				"blob": str(entry["blob"]),
			}
		except (KeyError, TypeError, ValueError) as e:
			raise WorkspaceFormatError(f"Malformed resource entry: {e}") from e
		if key in seen:
			raise WorkspaceFormatError(f"Duplicate resource {key.type!r} ({key.id}) in state")
		if len(record["blob"]) != 64:
			raise WorkspaceFormatError(f"Malformed content hash for resource {key.type!r} ({key.id})")
		seen.add(key)
		records[key] = record
	return attributes, header, records


class _Manifest(typing.NamedTuple):
	current: str
	snapshots: typing.Dict[str, dict]
	sequence: int


def _manifest_dict(current: str, snapshots: typing.Dict[str, dict], sequence: int) -> dict:
	return {
		"format": WORKSPACE_FORMAT,
		"current": current,
		"sequence": sequence,
		"snapshots": [
			{"name": name, "state": snapshots[name]["state"], "created": snapshots[name]["created"]}
			for name in snapshots
		],
	}


def _parse_manifest(data: bytes) -> _Manifest:
	try:
		obj = json.loads(data.decode("utf-8"))
	except (UnicodeDecodeError, json.JSONDecodeError) as e:
		raise WorkspaceFormatError(f"Invalid manifest: {e}") from e
	if not isinstance(obj, dict) or obj.get("format") != WORKSPACE_FORMAT:
		raise WorkspaceFormatError("Unsupported or malformed workspace manifest")
	current = obj.get("current")
	if not isinstance(current, str) or len(current) != 64:
		raise WorkspaceFormatError("Manifest has no valid current state")
	snapshots: typing.Dict[str, dict] = {}
	for entry in obj.get("snapshots", []):
		try:
			name = str(entry["name"])
			state = str(entry["state"])
			created = float(entry.get("created", 0.0))
		except (KeyError, TypeError, ValueError) as e:
			raise WorkspaceFormatError(f"Malformed snapshot entry: {e}") from e
		if len(state) != 64:
			raise WorkspaceFormatError(f"Malformed state id for snapshot {name!r}")
		if name in snapshots:
			raise WorkspaceFormatError(f"Duplicate snapshot name {name!r}")
		snapshots[name] = {"state": state, "created": created}
	sequence = obj.get("sequence", 0)
	if not isinstance(sequence, int) or isinstance(sequence, bool) or sequence < 0:
		sequence = 0
	return _Manifest(current, snapshots, sequence)


# --------------------------------------------------------------------------
# Standard .rsrc export
# ---------------------------------------------------------------------------


def _compute_layout(records: "collections.OrderedDict[ResourceKey, dict]") -> typing.Tuple[int, dict, bytes, bytes, int]:
	"""Compute the exact on-disk layout of a standard .rsrc for a state.

	Returns ``(map_offset, layout_info, type_list, reference_list, name_list)``.

	The resource data section and resource map are laid out exactly like the
	other writers in this project: resources are grouped by type in first-seen
	order, each type's reference list follows the type list, names are
	dictionaries shared by identical byte strings, and resource data blocks are
	stored uncompressed with their four-byte length prefix.
	"""

	by_type: "collections.OrderedDict[bytes, typing.List[ResourceKey]]" = collections.OrderedDict()
	for key in records:
		by_type.setdefault(key.type, []).append(key)

	if len(by_type) > 0xffff:
		raise TransactionError("Too many resource types for a standard .rsrc file")

	# Resource data section layout.
	data_offsets: typing.Dict[ResourceKey, int] = {}
	data_total = 0
	for key, record in records.items():
		length = record["length"]
		if length > 0xffffffff:
			raise TransactionError(f"Resource {key.type!r} ({key.id}) is too large for a .rsrc file")
		data_offsets[key] = data_total
		data_total += 4 + length
		if data_total > _MAX_DATA_OFFSET:
			raise TransactionError(
				"The resource data is too large for a standard .rsrc file "
				f"(the data section would exceed {_MAX_DATA_OFFSET} bytes)"
			)

	# Name list (shared by identical names).
	name_offsets: typing.Dict[bytes, int] = {}
	name_parts: typing.List[bytes] = []
	for key, record in records.items():
		name = record["name"]
		if name is None or name in name_offsets:
			continue
		offset = sum(len(part) for part in name_parts)
		if offset > _MAX_16:
			raise TransactionError("The resource names are too large for a standard .rsrc file")
		# Defensive: names may have been stored by an older/newer writer.
		if len(name) > _MAX_NAME_LENGTH:
			raise TransactionError(f"Resource {key.type!r} ({key.id}) has a name that is too long")
		name_offsets[name] = offset
		name_parts.append(bytes([len(name)]) + name)
	name_list = b"".join(name_parts)

	# Type list.
	reference_list_offset = _TYPE_LIST_HEADER_SIZE + _TYPE_ENTRY_SIZE * len(by_type)
	reference_lists: typing.List[bytes] = []
	type_parts: typing.List[bytes] = []
	for resource_type, keys in by_type.items():
		if reference_list_offset > _MAX_16:
			raise TransactionError("The resource map is too large for a standard .rsrc file")
		type_parts.append(struct.pack(">4sHH", resource_type, len(keys) - 1, reference_list_offset))
		refs = []
		for key in keys:
			record = records[key]
			name_offset = 0xffff if record["name"] is None else name_offsets[record["name"]]
			data_offset = data_offsets[key]
			attrs_and_offset = (int(record["attributes"]) << 24) | (data_offset & 0xffffff)
			refs.append(struct.pack(">hHI4x", key.id, name_offset, attrs_and_offset))
		reference_lists.append(b"".join(refs))
		reference_list_offset += _REFERENCE_SIZE * len(keys)
	if by_type:
		type_list = struct.pack(">H", len(by_type) - 1) + b"".join(type_parts)
	else:
		# An empty resource map encodes "zero types" as 0xffff (i.e. -1).
		type_list = struct.pack(">H", 0xffff)
	reference_list = b"".join(reference_lists)

	name_list_offset = _MAP_HEADER_SIZE + len(type_list) + len(reference_list)
	if name_list_offset > _MAX_16:
		raise TransactionError("The resource map is too large for a standard .rsrc file")
	map_body = type_list + reference_list + name_list
	map_length = _MAP_HEADER_SIZE + len(map_body)

	map_offset = _FILE_HEADER_SIZE + data_total
	if map_offset + map_length > 0xffffffff:
		raise TransactionError("The exported resource file would be too large")

	return map_offset, {
		"data_offsets": data_offsets,
		"data_total": data_total,
		"map_offset": map_offset,
		"map_length": map_length,
		"name_list_offset": name_list_offset,
		"data_offset": _FILE_HEADER_SIZE,
		"type_list_offset": _MAP_HEADER_SIZE,
		"reference_list_offset": _MAP_HEADER_SIZE + _TYPE_LIST_HEADER_SIZE + _TYPE_ENTRY_SIZE * len(by_type),
		"type_count": len(by_type),
		"resource_count": len(records),
	}, type_list, reference_list, name_list


def _write_file_header(stream: typing.BinaryIO, attributes: int, header: typing.Tuple[bytes, bytes], map_offset: int, data_length: int, map_length: int) -> None:
	stream.seek(0)
	stream.write(api.STRUCT_RESOURCE_HEADER.pack(
		_FILE_HEADER_SIZE,
		map_offset,
		data_length,
		map_length,
		header[0],
		header[1],
	))


def _write_resource_data(
	stream: typing.BinaryIO,
	workspace: "Workspace",
	state: WorkspaceState,
	layout_info: typing.Dict[str, typing.Any],
	on_read: typing.Optional[typing.Callable[[], None]] = None,
) -> None:
	"""Stream each resource's data block to the destination stream."""

	data_offsets: typing.Dict[ResourceKey, int] = layout_info["data_offsets"]
	stream.seek(_FILE_HEADER_SIZE)
	for key, offset in data_offsets.items():
		stream.seek(_FILE_HEADER_SIZE + offset)
		record = state._records[key]
		length = record["length"]
		if on_read is not None:
			on_read()
		stream.write(struct.pack(">I", length))
		workspace._copy_blob_to(record["blob"], stream, expected_length=length, on_chunk=on_read)


# --------------------------------------------------------------------------
# Workspace
# --------------------------------------------------------------------------


class Workspace(object):
	"""A local, mutable revision workspace for a resource file.

	Create one with :func:`create_workspace` (or :meth:`Workspace.create`), then
	reopen it in any process with :func:`open_workspace` (or
	:meth:`Workspace.open`) using only the workspace directory. All methods are
	safe to call concurrently from multiple processes.
	"""

	def __init__(self, path: typing.Union[str, os.PathLike]) -> None:
		self.path = os.path.abspath(os.fspath(path))
		if not os.path.isdir(self.path):
			raise WorkspaceNotFoundError(f"Workspace directory does not exist: {self.path}")
		if not os.path.isfile(os.path.join(self.path, _MANIFEST_NAME)):
			raise WorkspaceNotFoundError(f"Directory is not an initialized revision workspace: {self.path}")

	# -- Opening and initialization ---------------------------------------

	@classmethod
	def create(
		cls,
		path: typing.Union[str, os.PathLike],
		source: typing.Union[str, os.PathLike, typing.BinaryIO],
		*,
		replace: bool = False,
	) -> "Workspace":
		"""Initialize a new workspace at ``path`` from a valid ``.rsrc`` file.

		``source`` may be a path or a seekable binary stream. The source is only
		read; it is never modified or copied elsewhere, so it can be moved or
		deleted afterwards. Resources are stored uncompressed.
		"""

		return _create_workspace_from_source(cls, path, source, replace)

	@classmethod
	def open(cls, path: typing.Union[str, os.PathLike]) -> "Workspace":
		"""Reopen an existing workspace using only its directory."""

		return cls(path)

	@classmethod
	def open_existing(cls, path: typing.Union[str, os.PathLike]) -> "Workspace":
		return cls(path)

	def __repr__(self) -> str:
		try:
			manifest = self._read_manifest()
			return (
				f"<{type(self).__qualname__} at {self.path!r}, current {manifest.current[:12]}, "
				f"{len(manifest.snapshots)} snapshots>"
			)
		except WorkspaceError:
			return f"<{type(self).__qualname__} at {self.path!r}>"

	def __enter__(self) -> "Workspace":
		return self

	def __exit__(self, exc_type: typing.Any, exc_val: typing.Any, exc_tb: typing.Any) -> None:
		return None

	# -- Internal paths ---------------------------------------------------

	def _subdir(self, name: str) -> str:
		return os.path.join(self.path, name)

	def _state_path(self, state_id: str) -> str:
		return os.path.join(self.path, _STATES_DIR, f"{state_id}.json")

	def _blob_path(self, blob: str) -> str:
		return os.path.join(self.path, _BLOBS_DIR, blob[:2], blob)

	def _lease_path(self, lease_id: str) -> str:
		return os.path.join(self.path, _LEASES_DIR, f"{lease_id}.json")

	# -- Locking ----------------------------------------------------------

	def _lock_file(self, shared: bool) -> typing.BinaryIO:
		f = open(os.path.join(self.path, _LOCK_NAME), "a+b")
		if fcntl is not None:
			# Shared readers block writers and vice versa, so a state description
			# loaded by a reader cannot be deleted by a compaction until it is
			# fully read.
			fcntl.flock(f.fileno(), fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
		elif msvcrt is not None:  # pragma: no cover
			# msvcrt has no shared locks; acquire an exclusive lock.
			f.seek(0)
			msvcrt.locking(f.fileno(), msvcrt.LK_LOCK, 1)
		return f

	def _unlock_file(self, f: typing.BinaryIO) -> None:
		try:
			if fcntl is not None:
				fcntl.flock(f.fileno(), fcntl.LOCK_UN)
			elif msvcrt is not None:  # pragma: no cover
				f.seek(0)
				msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
		finally:
			f.close()

	def _read_manifest(self) -> _Manifest:
		try:
			with open(os.path.join(self.path, _MANIFEST_NAME), "rb") as f:
				data = f.read()
		except FileNotFoundError:
			raise WorkspaceNotFoundError(f"Workspace manifest is missing: {self.path}")
		return _parse_manifest(data)

	def _write_manifest(self, current: str, snapshots: typing.Dict[str, dict], sequence: typing.Optional[int] = None) -> None:
		"""Replace the manifest; this is the single commit point."""

		if sequence is None:
			sequence = self._read_manifest().sequence
		data = _canonical_json(_manifest_dict(current, snapshots, sequence))
		_atomic_write(os.path.join(self.path, _MANIFEST_NAME), data)

	# -- State storage ----------------------------------------------------

	def _load_state(self, state_id: str, include_snapshot_name: bool = True, snapshot_name: typing.Optional[str] = None) -> WorkspaceState:
		path = self._state_path(state_id)
		try:
			with open(path, "rb") as f:
				data = f.read()
		except FileNotFoundError:
			raise WorkspaceCorruptionError(f"State {state_id} is missing") from None
		if _sha256_bytes(data) != state_id:
			raise WorkspaceCorruptionError(f"State file {state_id} does not match its content hash")
		attributes, header, records = _deserialize_state(data)
		return WorkspaceState(self, state_id, attributes, header, records, snapshot_name)

	def _store_state(self, attributes: int, header: typing.Tuple[bytes, bytes], records: "collections.OrderedDict[ResourceKey, dict]") -> str:
		"""Store a state and return its content hash (the state id)."""

		data = _serialize_state(attributes, header, records)
		state_id = _sha256_bytes(data)
		path = self._state_path(state_id)
		if not os.path.exists(path):
			_atomic_write(path, data)
		return state_id

	def _validate_state_id(self, state_id: typing.Any) -> None:
		if not isinstance(state_id, str) or len(state_id) != 64 or any(c not in "0123456789abcdef" for c in state_id):
			raise WorkspaceError(f"Invalid state id: {state_id!r}")

	def _store_blob(self, blob: str, data: bytes) -> None:
		"""Store an immutable resource data blob, keyed by its SHA-256 hash."""

		path = self._blob_path(blob)
		if os.path.exists(path):
			return
		os.makedirs(os.path.dirname(path), exist_ok=True)
		_write_blob_file(path, data)

	def _read_blob(self, blob: str) -> bytes:
		with self._read_lock():
			path = self._blob_path(blob)
			try:
				with open(path, "rb") as f:
					data = f.read()
			except FileNotFoundError:
				raise WorkspaceCorruptionError(f"Resource data blob {blob} is missing") from None
			if _sha256_bytes(data) != blob:
				raise WorkspaceCorruptionError(f"Resource data blob {blob} is corrupt")
			return data

	def _copy_blob_to(
		self,
		blob: str,
		stream: typing.BinaryIO,
		*,
		expected_length: typing.Optional[int] = None,
		on_chunk: typing.Optional[typing.Callable[[], None]] = None,
	) -> None:
		h = hashlib.sha256()
		written = 0
		path = self._blob_path(blob)
		try:
			with open(path, "rb") as f:
				while True:
					chunk = f.read(_COPY_CHUNK_SIZE)
					if not chunk:
						break
					h.update(chunk)
					stream.write(chunk)
					written += len(chunk)
					if on_chunk is not None:
						on_chunk()
		except FileNotFoundError:
			raise WorkspaceCorruptionError(f"Resource data blob {blob} is missing") from None
		if h.hexdigest() != blob:
			raise WorkspaceCorruptionError(f"Resource data blob {blob} is corrupt")
		if expected_length is not None and written != expected_length:
			raise WorkspaceCorruptionError(
				f"Resource data blob {blob} has length {written}, expected {expected_length}"
			)

	# -- Current state ----------------------------------------------------

	@property
	def current_state_id(self) -> str:
		with self._read_lock():
			return self._read_manifest().current

	@property
	def current(self) -> WorkspaceState:
		"""The currently committed :class:`WorkspaceState`.

		The state description is read under a shared lock, so it is always a
		complete committed state and cannot be deleted by a concurrent
		compaction before it is loaded.
		"""

		with self._read_lock():
			manifest = self._read_manifest()
			return self._load_state(manifest.current)

	current_state = current

	@property
	def state(self) -> WorkspaceState:
		return self.current

	def head(self) -> WorkspaceState:
		return self.current

	def keys(self) -> typing.List[ResourceKey]:
		return self.current.keys()

	def get_resource(self, *args: typing.Any, **kwargs: typing.Any) -> Resource:
		return self.current.get_resource(*args, **kwargs)

	def data(self, *args: typing.Any, **kwargs: typing.Any) -> bytes:
		return self.current.data(*args, **kwargs)

	def __getitem__(self, key: bytes) -> typing.Mapping[int, Resource]:
		return self.current[key]

	def __iter__(self) -> typing.Iterator[bytes]:
		return iter(self.current)

	def __len__(self) -> int:
		return len(self.current)

	def __contains__(self, key: object) -> bool:
		return key in self.current

	@property
	def digest(self) -> str:
		"""The id (content hash) of the current state."""

		return self.current_state_id

	# -- Transactions -----------------------------------------------------

	def transaction(self, *, expected_state: typing.Optional[str] = None) -> "Transaction":
		"""Start a new transaction.

		``expected_state`` optionally enables optimistic concurrency: the
		transaction is rejected with :class:`WorkspaceConflictError` if the
		current state changed in the meantime. Otherwise the transaction applies
		to whatever state is current at the moment it is committed.
		"""

		return Transaction(self, expected_state)

	def begin(self, *, expected_state: typing.Optional[str] = None) -> "Transaction":
		return self.transaction(expected_state=expected_state)

	def commit(
		self,
		transaction: typing.Optional["Transaction"] = None,
		*,
		set: typing.Any = None,
		delete: typing.Any = None,
		add: typing.Any = None,
		replace: typing.Any = None,
		expected_state: typing.Optional[str] = None,
	) -> "CommitResult":
		"""Convenience one-shot transaction.

		``set``/``replace``/``add`` accept a mapping from resource key to a
		(data, name, attributes) tuple, a :class:`ResourceSpec`, or a raw bytes
		value. ``delete`` accepts an iterable of keys. ``add`` fails if the
		resource already exists; ``replace`` fails if it does not.
		"""

		txn = transaction if transaction is not None else self.transaction(expected_state=expected_state)
		if txn.workspace is not self:
			raise TransactionError("The transaction belongs to a different workspace")
		if set:
			txn.set_many(set)
		if replace:
			txn.replace_many(replace)
		if add:
			txn.add_many(add)
		if delete:
			txn.delete_many(delete)
		return txn.commit()

	# -- Snapshots --------------------------------------------------------

	def snapshots(self) -> typing.List[Snapshot]:
		"""All retained snapshots, ordered by name."""

		manifest = self._read_manifest()
		return [
			Snapshot(self, name, manifest.snapshots[name]["state"], manifest.snapshots[name]["created"])
			for name in sorted(manifest.snapshots)
		]

	def list_snapshots(self) -> typing.List[str]:
		return sorted(self._read_manifest().snapshots)

	def has_snapshot(self, name: str) -> bool:
		return name in self._read_manifest().snapshots

	def snapshot(self, name: str, *, state: typing.Union[str, "Snapshot", None] = None, replace: bool = False) -> Snapshot:
		"""Register ``name`` as a retained snapshot of the current committed state.

		``state`` optionally names a specific existing state, which must still
		be reachable from the current state or another retained snapshot.
		"""

		if not isinstance(name, str) or not name:
			raise SnapshotError(f"Snapshot name must be a nonempty string, got {name!r}")
		with self._write_lock():
			manifest = self._read_manifest()
			if name in manifest.snapshots and not replace:
				raise SnapshotExistsError(f"Snapshot {name!r} already exists")
			# Snapshot labels are labels only: they must not make unreachable,
			# possibly already-compacted states current again.
			reachable = {manifest.current}
			reachable.update(entry["state"] for entry in manifest.snapshots.values())
			if state is None:
				target = manifest.current
			else:
				if isinstance(state, Snapshot):
					if state.name not in manifest.snapshots:
						raise SnapshotError(f"Snapshot {state.name!r} was released")
					state = state.state_id
				self._validate_state_id(state)
				if state not in reachable or not os.path.exists(self._state_path(state)):
					raise SnapshotError(f"Unknown or no longer retained state {state!r}")
				target = state
			manifest.snapshots[name] = {"state": target, "created": time.time()}
			self._write_manifest(manifest.current, manifest.snapshots)
		return self._snapshot_by_name(name)

	def create_snapshot(self, name: str, **kwargs: typing.Any) -> Snapshot:
		return self.snapshot(name, **kwargs)

	def tag(self, name: str, **kwargs: typing.Any) -> Snapshot:
		return self.snapshot(name, **kwargs)

	def get_snapshot(self, name: str) -> Snapshot:
		return self._snapshot_by_name(name)

	def _snapshot_by_name(self, name: str) -> Snapshot:
		manifest = self._read_manifest()
		try:
			entry = manifest.snapshots[name]
		except KeyError:
			raise SnapshotNotFoundError(f"Snapshot {name!r} does not exist (or was released)") from None
		return Snapshot(self, name, entry["state"], entry["created"])

	def release_snapshot(self, name: str) -> bool:
		"""Release a snapshot. Returns whether the snapshot existed.

		Resource data referenced only by the released snapshot becomes
		reclaimable immediately (like any other unreferenced data).
		"""

		with self._write_lock():
			manifest = self._read_manifest()
			if name not in manifest.snapshots:
				raise SnapshotNotFoundError(f"Snapshot {name!r} does not exist (or was released)")
			del manifest.snapshots[name]
			self._write_manifest(manifest.current, manifest.snapshots)
		# Drop the released state itself promptly so its space no longer counts;
		# its blobs are reclaimed by the next compaction.
		_prune_released_snapshot_states(self)
		return True

	release = release_snapshot
	delete_snapshot = release_snapshot

	# -- Export -----------------------------------------------------------

	def _resolve_export_target(self, source: typing.Any) -> str:
		"""Resolve an export source to a state id.

		A source may be ``None`` (the current state), a retained snapshot name
		(str), an existing state id, or a state/:class:`Snapshot` object.
		"""

		if source is None:
			# The caller holds the workspace lock; read the manifest directly to
			# avoid acquiring a second lock on the same process.
			return self._read_manifest().current
		if isinstance(source, Snapshot):
			return source.state_id
		if isinstance(source, WorkspaceState):
			return source.id
		if isinstance(source, str):
			try:
				return self._snapshot_by_name(source).state_id
			except SnapshotNotFoundError:
				pass
			self._validate_state_id(source)
			if not os.path.exists(self._state_path(source)):
				raise WorkspaceError(f"Unknown state or snapshot: {source!r}")
			return source
		raise WorkspaceError(f"Unsupported export source: {source!r}")

	def export(self, stream: typing.Union[str, os.PathLike, typing.BinaryIO], source: typing.Any = None, **kwargs: typing.Any) -> None:
		"""Export a version (default: the current committed state) as a ``.rsrc`` file.

		``source`` may be a retained snapshot name, or a state id. The selected
		version is fixed when the export starts, so concurrent commits do not
		affect the result.
		"""

		self.export_state(source, stream, **kwargs)

	export_current = export

	def export_snapshot(self, name: str, stream: typing.Union[str, os.PathLike, typing.BinaryIO], **kwargs: typing.Any) -> None:
		"""Export a retained snapshot as a standard ``.rsrc`` file."""

		self.export_state(name, stream, **kwargs)

	def export_state(self, state_id: typing.Any, stream: typing.Union[str, os.PathLike, typing.BinaryIO]) -> None:
		"""Export a state (current or snapshot) to a path or seekable binary stream.

		The destination must be seekable, because the ``.rsrc`` header at offset
		zero is filled in after the data is written.

		The export reads a consistent snapshot of the chosen state and streams
		each resource blob to the destination exactly once. It does not hold the
		writer lock while writing, and its lease keeps the blobs alive even if
		compaction runs concurrently, so unrelated processes can keep committing
		and compacting while the destination is slow.
		"""

		own_stream = False
		if isinstance(stream, (str, os.PathLike)):
			out: typing.BinaryIO = open(os.fspath(stream), "wb")
			own_stream = True
		else:
			out = stream
			if not out.seekable():
				if own_stream:
					out.close()
				raise WorkspaceError("The export destination must be a seekable binary stream")

		lease_id = uuid.uuid4().hex
		lease_refreshed = 0.0
		lease_blobs: typing.List[str] = []

		resolved_state_id = ""

		def refresh_lease() -> None:
			nonlocal lease_refreshed
			if not lease_blobs:
				# The lease is not registered yet; the initial registration below
				# happens under the workspace lock.
				return
			now = time.time()
			if now - lease_refreshed < 60.0:
				return
			lease_refreshed = now
			_atomic_write(
				self._lease_path(lease_id),
				_canonical_json({"state": resolved_state_id, "created": now, "pid": os.getpid(), "blobs": lease_blobs}),
			)

		try:
			# Resolve and load the selected version, and register the lease, all
			# under one exclusive lock. This fixes the exported version at the
			# moment the export starts and prevents a concurrent compaction from
			# removing its data before the lease exists.
			with self._write_lock():
				resolved_state_id = self._resolve_export_target(state_id)
				state = self._load_state(resolved_state_id)
				referenced = {record["blob"] for record in state._records.values()}
				# Verify all referenced blobs still exist before writing anything.
				for blob in referenced:
					if not os.path.exists(self._blob_path(blob)):
						raise WorkspaceCorruptionError(f"Resource data blob {blob} is missing")
				# Register the lease with the exact blobs this export reads.
				lease_blobs.extend(sorted(referenced))
				_atomic_write(
					self._lease_path(lease_id),
					_canonical_json({"state": resolved_state_id, "created": time.time(), "pid": os.getpid(), "blobs": lease_blobs}),
				)
				lease_refreshed = time.time()
				# Snapshot names are advisory only; the state contents are fixed.

			map_offset, layout_info, type_list, reference_list, name_list = _compute_layout(state._records)
			_write_file_header(out, state.attributes, state.header, map_offset, layout_info["data_total"], layout_info["map_length"])
			_write_resource_data(out, self, state, layout_info, on_read=refresh_lease)
			# Write the resource map.
			out.seek(map_offset)
			out.write(api.STRUCT_RESOURCE_MAP_HEADER.pack(
				state.attributes,
				_MAP_HEADER_SIZE,
				layout_info["name_list_offset"],
			))
			out.write(type_list)
			out.write(reference_list)
			out.write(name_list)
			# Final header with correct values (already written above, but write
			# again in case the destination stream buffered/reordered writes).
			_write_file_header(out, state.attributes, state.header, map_offset, layout_info["data_total"], layout_info["map_length"])
			try:
				out.flush()
			except (AttributeError, OSError):
				pass
		finally:
			try:
				os.unlink(self._lease_path(lease_id))
			except OSError:
				pass
			if own_stream:
				out.close()

	def export_to_stream(self, stream: typing.Union[str, os.PathLike, typing.BinaryIO], source: typing.Any = None, **kwargs: typing.Any) -> None:
		self.export(stream, source, **kwargs)

	def export_bytes(self, source: typing.Any = None) -> bytes:
		"""Export a version (default: current) and return the bytes."""

		buf = io.BytesIO()
		self.export(buf, source)
		return buf.getvalue()

	def materialize(self, stream: typing.Union[str, os.PathLike, typing.BinaryIO], source: typing.Any = None) -> None:
		self.export(stream, source)

	# -- Compaction -------------------------------------------------------

	def compact(self, *, lease_seconds: int = DEFAULT_LEASE_SECONDS, dry_run: bool = False) -> "CompactionResult":
		"""Reclaim disk space used by superseded, unreferenced data.

		Deletes resource data blobs and state files that are not reachable
		from the current state, a retained snapshot, or a live export lease.
		The current state and all retained snapshots remain exportable
		afterwards, and concurrent commits and compactions are serialized by
		the writer lock. An in-progress export is never blocked or broken: its
		lease lists the blobs it may still read, and those are retained.
		"""

		with self._write_lock():
			manifest = self._read_manifest()
			live_states = {manifest.current}
			live_states.update(entry["state"] for entry in manifest.snapshots.values())

			live_blobs: typing.Set[str] = set()
			states_dir = self._subdir(_STATES_DIR)
			for state_id in live_states:
				state_path = self._state_path(state_id)
				if not os.path.exists(state_path):
					if state_id == manifest.current:
						raise WorkspaceCorruptionError(f"Current state {state_id} is missing")
					continue
				state = self._load_state(state_id)
				live_blobs.update(record["blob"] for record in state._records.values())

			# Collect blobs protected by in-progress exports. A lease lists the
			# exact blobs its export may read, so it remains valid even if the
			# exported state file is otherwise unreachable.
			now = time.time()
			lease_blobs: typing.Set[str] = set()
			active_leases = 0
			stale_leases = 0
			leases_dir = self._subdir(_LEASES_DIR)
			for entry in _iter_dir(leases_dir):
				lease_path = os.path.join(leases_dir, entry)
				if not entry.endswith(".json"):
					continue
				try:
					with open(lease_path, "rb") as f:
						lease = json.loads(f.read().decode("utf-8"))
					created = float(lease.get("created", 0.0))
					lease_blobs.update(str(blob) for blob in lease.get("blobs", []))
				except (OSError, ValueError, json.JSONDecodeError):
					continue
				if now - created > lease_seconds:
					if not dry_run:
						try:
							os.unlink(lease_path)
						except OSError:
							pass
					stale_leases += 1
					continue
				active_leases += 1

			keep_blobs = live_blobs | lease_blobs
			removed_blobs = 0
			reclaimed = 0
			for blob, blob_path in _iter_blob_files(self._subdir(_BLOBS_DIR)):
				if blob in keep_blobs:
					continue
				try:
					size = os.path.getsize(blob_path)
				except OSError:
					continue
				if not dry_run:
					try:
						os.unlink(blob_path)
					except OSError:
						continue
				removed_blobs += 1
				reclaimed += size

			# Delete unreachable state files.
			removed_states = 0
			for entry in _iter_dir(states_dir):
				if not entry.endswith(".json"):
					continue
				state_id = entry[:-5]
				if state_id in live_states:
					continue
				state_path = os.path.join(states_dir, entry)
				try:
					size = os.path.getsize(state_path)
				except OSError:
					continue
				if not dry_run:
					try:
						os.unlink(state_path)
					except OSError:
						continue
				removed_states += 1
				reclaimed += size

			# Delete stale temp files left behind by killed writers of any kind.
			_temp_sweep(self.path, dry_run=dry_run)

		return CompactionResult(
			removed_blobs=removed_blobs,
			removed_states=removed_states,
			removed_snapshots=(),
			removed_leases=stale_leases,
			reclaimed_bytes=reclaimed,
			live_blobs=len(live_blobs),
			live_states=len(live_states),
			dry_run=dry_run,
		)

	compact_workspace = compact

	# -- Recovery ---------------------------------------------------------

	def repair(self) -> typing.List[str]:
		"""Bring the workspace back to a usable committed state after damage.

		Normal interrupted writes cannot damage a workspace (the manifest is
		replaced atomically and only references fully written data). This
		helper is for external damage (for example a truncated disk): it removes
		snapshot entries whose state is unreadable, and if the current state is
		unreadable it falls back to the newest readable retained snapshot.
		Returns a list of human-readable repair actions (empty if nothing was
		needed).
		"""

		actions: typing.List[str] = []
		with self._write_lock():
			manifest = self._read_manifest()

			def _state_ok(state_id: str) -> bool:
				try:
					self._load_state(state_id)
				except WorkspaceCorruptionError:
					return False
				return True

			for name in list(manifest.snapshots):
				if not _state_ok(manifest.snapshots[name]["state"]):
					del manifest.snapshots[name]
					actions.append(f"removed unreadable snapshot {name!r}")

			if not _state_ok(manifest.current):
				fallback = None
				for name in sorted(manifest.snapshots, key=lambda n: manifest.snapshots[n]["created"], reverse=True):
					if _state_ok(manifest.snapshots[name]["state"]):
						fallback = manifest.snapshots[name]["state"]
						actions.append(f"restored current state from snapshot {name!r}")
						break
				if fallback is None:
					raise WorkspaceCorruptionError(
						"The current state and all snapshots are unreadable; the workspace cannot be repaired"
					)
				manifest = _Manifest(fallback, manifest.snapshots, manifest.sequence + 1)
				actions.append("advanced the workspace sequence to record the repair")
			if actions:
				self._write_manifest(manifest.current, manifest.snapshots, manifest.sequence)
		return actions

	recover = repair

	# -- Internal transaction engine --------------------------------------

	def _write_lock(self) -> "_LockContext":
		return _LockContext(self, shared=False)

	def _read_lock(self) -> "_LockContext":
		return _LockContext(self, shared=True)


class CompactionResult(object):
	"""The outcome of :meth:`Workspace.compact`."""

	__slots__ = (
		"removed_blobs", "removed_states", "removed_snapshots", "removed_leases",
		"reclaimed_bytes", "live_blobs", "live_states", "dry_run",
	)

	def __init__(
		self,
		*,
		removed_blobs: int,
		removed_states: int,
		removed_snapshots: typing.Tuple[str, ...],
		removed_leases: int,
		reclaimed_bytes: int,
		live_blobs: int,
		live_states: int,
		dry_run: bool,
	) -> None:
		self.removed_blobs = removed_blobs
		self.removed_states = removed_states
		self.removed_snapshots = removed_snapshots
		self.removed_leases = removed_leases
		self.reclaimed_bytes = reclaimed_bytes
		self.live_blobs = live_blobs
		self.live_states = live_states
		self.dry_run = dry_run

	def __repr__(self) -> str:
		return (
			f"<{type(self).__qualname__} removed {self.removed_blobs} blobs and "
			f"{self.removed_states} states, reclaimed {self.reclaimed_bytes} bytes>"
		)


class _LockContext(object):
	def __init__(self, workspace: Workspace, *, shared: bool) -> None:
		self._workspace = workspace
		self._shared = shared
		self._file: typing.Optional[typing.BinaryIO] = None

	def __enter__(self) -> "_LockContext":
		self._file = self._workspace._lock_file(self._shared)
		return self

	def __exit__(self, exc_type: typing.Any, exc_val: typing.Any, exc_tb: typing.Any) -> None:
		if self._file is not None:
			self._workspace._unlock_file(self._file)
			self._file = None


def _iter_dir(path: str, recursive: bool = False) -> typing.List[str]:
	try:
		if recursive:
			result = []
			for root, _dirs, files in os.walk(path):
				result.extend(files)
			return result
		return os.listdir(path)
	except FileNotFoundError:
		return []


def _iter_blob_files(blobs_dir: str) -> typing.Iterator[typing.Tuple[str, str]]:
	for entry in _iter_dir(blobs_dir, recursive=True):
		if len(entry) == 64 and all(c in "0123456789abcdef" for c in entry):
			yield entry, os.path.join(blobs_dir, entry[:2], entry)


def _temp_sweep(root: str, *, dry_run: bool, min_age: float = 60.0) -> None:
	"""Remove leftover temp files from interrupted atomic writes.

	Only old temp files are removed, so a compaction cannot race with a
	concurrent exporter that is atomically replacing its lease file.
	"""

	now = time.time()
	for dirpath, _dirnames, filenames in os.walk(root):
		for filename in filenames:
			if not filename.startswith(".") or ".tmp-" not in filename:
				continue
			path = os.path.join(dirpath, filename)
			try:
				age = now - os.path.getmtime(path)
			except OSError:
				continue
			if age < min_age:
				continue
			if dry_run:
				continue
			try:
				os.unlink(path)
			except OSError:
				pass


# --------------------------------------------------------------------------
# Transactions
# --------------------------------------------------------------------------


class CommitResult(object):
	"""The result of a successfully committed transaction."""

	__slots__ = ("state_id", "previous_state_id", "sequence", "added", "replaced", "deleted")

	state_id: str
	previous_state_id: str
	sequence: int
	changed: typing.List[ResourceKey]
	added: typing.List[ResourceKey]
	replaced: typing.List[ResourceKey]
	deleted: typing.List[ResourceKey]

	def __init__(
		self,
		state_id: str,
		previous_state_id: str,
		sequence: int,
		added: typing.List[ResourceKey],
		replaced: typing.List[ResourceKey],
		deleted: typing.List[ResourceKey],
	) -> None:
		self.state_id = state_id
		self.previous_state_id = previous_state_id
		self.sequence = sequence
		self.added = added
		self.replaced = replaced
		self.deleted = deleted

	@property
	def changed(self) -> typing.List[ResourceKey]:
		return list(self.added) + list(self.replaced)

	def _finish(self, state_id: str, previous_state_id: str, sequence: int) -> "CommitResult":
		self.state_id = state_id
		self.previous_state_id = previous_state_id
		self.sequence = sequence
		return self

	def __repr__(self) -> str:
		return (
			f"<{type(self).__qualname__} state {self.state_id[:12]}, sequence {self.sequence}, "
			f"{len(self.added)} added, {len(self.replaced)} replaced, {len(self.deleted)} deleted>"
		)


def _coerce_spec(value: typing.Any) -> ResourceSpec:
	if isinstance(value, ResourceSpec):
		return value
	if isinstance(value, (bytes, bytearray, memoryview)):
		return ResourceSpec(value)
	if isinstance(value, tuple):
		if len(value) == 1:
			return ResourceSpec(value[0])
		if len(value) == 2:
			return ResourceSpec(value[0], value[1])
		if len(value) == 3:
			return ResourceSpec(value[0], value[1], value[2])
		raise TransactionError(f"Resource value tuple must have 1, 2 or 3 elements, got {len(value)}")
	if isinstance(value, dict):
		data = value.get("data")
		if data is None:
			raise TransactionError("Resource value mapping must contain 'data'")
		return ResourceSpec(data, value.get("name"), value.get("attributes", 0))
	raise TransactionError(f"Unsupported resource value: {value!r}")


class _ChangeSet(object):
	def __init__(self) -> None:
		self.ops: "collections.OrderedDict[ResourceKey, typing.Tuple[str, typing.Optional[ResourceSpec]]]" = collections.OrderedDict()

	def put(self, kind: str, key: ResourceKey, spec: typing.Optional[ResourceSpec]) -> None:
		existing = self.ops.get(key)
		if kind == "delete" and existing is not None and existing[0] == "add":
			# Adding and then deleting the same new resource in one transaction
			# has no net effect (and the resource never existed to delete).
			del self.ops[key]
			return
		self.ops[key] = (kind, spec)


class Transaction(object):
	"""An atomic batch of resource additions, replacements and deletions.

	Changes are staged in memory and made visible to all processes together,
	when :meth:`commit` succeeds. A transaction that is never committed has no
	effect.
	"""

	def __init__(self, workspace: Workspace, expected_state: typing.Optional[str] = None) -> None:
		self.workspace = workspace
		self.expected_state = expected_state
		self._changes = _ChangeSet()
		self._committed = False
		self._result: typing.Optional[CommitResult] = None

	def __enter__(self) -> "Transaction":
		return self

	def __exit__(self, exc_type: typing.Any, exc_val: typing.Any, exc_tb: typing.Any) -> bool:
		# Committing on a clean exit makes the common "with transaction()" form
		# atomic; an exception before the end leaves the workspace unchanged.
		if exc_type is None and not self._committed:
			self._result = self.commit()
		return False

	def _put(self, kind: str, key: typing.Any, spec: typing.Optional[ResourceSpec]) -> "Transaction":
		if self._committed:
			raise TransactionError("This transaction was already committed")
		key = _coerce_key(_coerce_key_like(key))
		self._changes.put(kind, key, spec)
		return self

	# Adding.

	def add(self, *args: typing.Any, **kwargs: typing.Any) -> "Transaction":
		"""Add a new resource.

		Accepted forms::

		    add((type, id), data, name=None, attributes=0)
		    add((type, id), (data, name, attributes))
		    add(type, id, data, name=None, attributes=0)
		    add(key=(type, id), data=..., name=..., attributes=...)

		Fails at commit time if the resource already exists.
		"""

		key, spec = _parse_keyed_value(args, kwargs, require_value=True)
		return self._put("add", key, spec)

	def add_resource(self, key: typing.Any, value: typing.Any) -> "Transaction":
		return self._put("add", _coerce_key_like(key), _coerce_spec(value))

	def replace(self, *args: typing.Any, **kwargs: typing.Any) -> "Transaction":
		"""Replace an existing resource (same call forms as :meth:`add`).

		Fails at commit time if the resource does not exist.
		"""

		key, spec = _parse_keyed_value(args, kwargs, require_value=True)
		return self._put("replace", key, spec)

	def replace_resource(self, key: typing.Any, value: typing.Any) -> "Transaction":
		return self._put("replace", _coerce_key_like(key), _coerce_spec(value))

	def set(self, *args: typing.Any, **kwargs: typing.Any) -> "Transaction":
		"""Add or replace a resource (same call forms as :meth:`add`)."""

		key, spec = _parse_keyed_value(args, kwargs, require_value=True)
		return self._put("set", key, spec)

	def set_resource(self, key: typing.Any, value: typing.Any) -> "Transaction":
		return self._put("set", _coerce_key_like(key), _coerce_spec(value))

	def delete(self, *args: typing.Any, **kwargs: typing.Any) -> "Transaction":
		"""Delete a resource; fails at commit time if it does not exist."""

		key, _value = _parse_keyed_value(args, kwargs, require_value=False)
		return self._put("delete", key, None)

	def remove(self, *args: typing.Any, **kwargs: typing.Any) -> "Transaction":
		return self.delete(*args, **kwargs)

	def rename(self, *args: typing.Any, **kwargs: typing.Any) -> "Transaction":
		"""Change only the resource's name, keeping its data and attributes."""

		if kwargs:
			if len(args) > 2:
				raise TransactionError("rename() received too many positional arguments")
			key_value = kwargs.pop("key", None)
			name_value = kwargs.pop("name", None)
			if kwargs:
				raise TransactionError(f"Unexpected keyword arguments: {sorted(kwargs)}")
			key = _coerce_key_like(key_value if key_value is not None else args[0])
			if name_value is not None:
				name = name_value
			elif len(args) >= 2:
				name = args[1]
			else:
				raise TransactionError("rename() requires the new name")
			return self._put("rename", key, _coerce_name(name))
		if len(args) == 2:
			return self._put("rename", _coerce_key_like(args[0]), _coerce_name(args[1]))
		if len(args) == 3 and isinstance(args[0], (bytes, bytearray, str)):
			return self._put("rename", _coerce_key_like((args[0], args[1])), _coerce_name(args[2]))
		raise TransactionError("rename() takes a key and one new name")

	def touch(self, *args: typing.Any, **kwargs: typing.Any) -> "Transaction":
		"""Mark a resource as changed (sets the resChanged attribute)."""

		key, _value = _parse_keyed_value(args, kwargs, require_value=False)
		return self._put("touch", key, None)

	# Bulk forms.

	def _bulk(self, kind: str, items: typing.Any) -> "Transaction":
		if isinstance(items, collections.abc.Mapping):
			for key, value in items.items():
				self._put(kind, _coerce_key_like(key), _coerce_spec(value))
		else:
			for item in items:
				if not isinstance(item, (tuple, list)) or len(item) != 2:
					raise TransactionError(f"Bulk changes must be (key, value) pairs, got {item!r}")
				self._put(kind, _coerce_key_like(item[0]), _coerce_spec(item[1]))
		return self

	def add_many(self, items: typing.Any) -> "Transaction":
		return self._bulk("add", items)

	def replace_many(self, items: typing.Any) -> "Transaction":
		return self._bulk("replace", items)

	def set_many(self, items: typing.Any) -> "Transaction":
		return self._bulk("set", items)

	def delete_many(self, keys: typing.Any) -> "Transaction":
		# A mapping is accepted too: only its keys are used, like dict-style bulk
		# updates of other APIs.
		if isinstance(keys, collections.abc.Mapping):
			keys = list(keys)
		elif isinstance(keys, (str, bytes, bytearray)) or _is_key_like(keys):
			raise TransactionError("delete_many() expects an iterable of resource identifiers")
		for key in keys:
			self._put("delete", _coerce_key_like(key), None)
		return self

	def update(self, items: typing.Any) -> "Transaction":
		return self.set_many(items)

	remove_many = delete_many

	@property
	def result(self) -> typing.Optional[CommitResult]:
		"""The commit result, if this transaction has been committed."""

		return self._result

	# Commit.

	def commit(self) -> CommitResult:
		"""Apply all staged changes atomically and return the result."""

		if self._committed:
			raise TransactionError("This transaction was already committed")
		workspace = self.workspace
		with workspace._write_lock():
			manifest = workspace._read_manifest()
			if self.expected_state is not None and manifest.current != self.expected_state:
				raise WorkspaceConflictError(
					f"The workspace state changed (expected {self.expected_state[:12]}, "
					f"but current is {manifest.current[:12]})"
				)
			base_state = workspace._load_state(manifest.current)
			records = base_state._records
			result = self._apply(manifest.current, base_state, records)
			state_id = workspace._store_state(base_state.attributes, base_state.header, records)
			sequence = manifest.sequence + 1
			workspace._write_manifest(state_id, manifest.snapshots, sequence)
			self._committed = True
		self._result = result._finish(state_id, manifest.current, sequence)
		return self._result

	def _apply(
		self,
		previous_state_id: str,
		base_state: WorkspaceState,
		records: "collections.OrderedDict[ResourceKey, dict]",
	) -> CommitResult:
		workspace = self.workspace
		added: typing.List[ResourceKey] = []
		replaced: typing.List[ResourceKey] = []
		deleted: typing.List[ResourceKey] = []

		for key, (kind, spec) in self._changes.ops.items():
			exists = key in records
			if kind == "add":
				if exists:
					raise ResourceExistsError(f"Resource {key.type!r} ({key.id}) already exists")
				assert spec is not None
				record = self._make_record(spec, key)
				records[key] = record
				added.append(key)
			elif kind == "replace":
				if not exists:
					raise ResourceNotFoundError(f"Resource {key.type!r} ({key.id}) does not exist")
				assert spec is not None
				records[key] = self._make_record(spec, key)
				replaced.append(key)
			elif kind == "set":
				assert spec is not None
				records[key] = self._make_record(spec, key)
				(added if not exists else replaced).append(key)
			elif kind == "delete":
				if not exists:
					raise ResourceNotFoundError(f"Resource {key.type!r} ({key.id}) does not exist")
				del records[key]
				deleted.append(key)
			elif kind == "rename":
				if not exists:
					raise ResourceNotFoundError(f"Resource {key.type!r} ({key.id}) does not exist")
				new_name = _coerce_name(spec)
				record = dict(records[key])
				record["name"] = new_name
				records[key] = record
				(added if not exists else replaced).append(key)
			elif kind == "touch":
				if not exists:
					raise ResourceNotFoundError(f"Resource {key.type!r} ({key.id}) does not exist")
				record = dict(records[key])
				record["attributes"] = int(record["attributes"]) | api.ResourceAttrs.resChanged.value
				records[key] = record
				replaced.append(key)
			else:  # pragma: no cover - internal invariant
				raise TransactionError(f"Unknown change kind {kind!r}")

		# Validate that the resulting state can be exported as a standard .rsrc
		# before anything is committed; this guarantees every legal transaction
		# produces a state that fits in a standard resource file.
		_compute_layout(records)

		# Store the new resource data blobs only after all validation succeeded,
		# so an invalid transaction leaves the workspace untouched.
		for _key, (kind, spec) in self._changes.ops.items():
			if spec is None:
				continue
			if kind == "rename":
				# renames carry a name, not data
				continue
			blob = _sha256_bytes(spec.data)
			workspace._store_blob(blob, spec.data)

		return CommitResult(previous_state_id, previous_state_id, 0, added, replaced, deleted)

	def _make_record(self, spec: ResourceSpec, key: ResourceKey) -> dict:
		# Records only describe the value; the blob is written in a separate pass
		# after the whole transaction has been validated.
		return {
			"name": spec.name,
			"attributes": spec.attributes,
			"length": len(spec.data),
			"blob": _sha256_bytes(spec.data),
		}




# --------------------------------------------------------------------------
# Initialization from an existing .rsrc file
# --------------------------------------------------------------------------


def _create_workspace_from_source(
	cls: typing.Type[Workspace],
	path: typing.Union[str, os.PathLike],
	source: typing.Union[str, os.PathLike, typing.BinaryIO],
	replace: bool,
) -> Workspace:
	path = os.path.abspath(os.fspath(path))

	if os.path.exists(path):
		is_existing_workspace = os.path.isdir(path) and os.path.isfile(os.path.join(path, _MANIFEST_NAME))
		if is_existing_workspace and not replace:
			raise WorkspaceExistsError(f"A revision workspace already exists at {path}")
		if replace:
			if is_existing_workspace:
				_remove_workspace_contents(path)
			elif os.path.isdir(path) and not os.listdir(path):
				pass
			else:
				raise WorkspaceExistsError(f"Refusing to replace a non-workspace path: {path}")
		elif not os.path.isdir(path):
			raise WorkspaceExistsError(f"A file already exists at {path}")
		elif os.listdir(path):
			# An initialization interrupted before its manifest was written
			# leaves only our layout entries; treat that as incomplete and
			# rebuild it rather than leaving the directory unusable.
			if not _is_incomplete_workspace_dir(path):
				raise WorkspaceExistsError(f"Directory is not empty and is not a revision workspace: {path}")
			_remove_workspace_contents(path)

	# Read and validate the source resource file before touching the target.
	attributes, header, records, blob_sources = _read_source_resource_file(source)

	os.makedirs(path, exist_ok=True)
	for subdir in (_STATES_DIR, _BLOBS_DIR, _LEASES_DIR):
		os.makedirs(os.path.join(path, subdir), exist_ok=True)
	# Blob subdirectories are created lazily per hash prefix.
	with open(os.path.join(path, _LOCK_NAME), "wb"):
		pass

	workspace = cls.__new__(cls)
	workspace.path = path

	# Write all resource data blobs, then the state, then the manifest. The
	# manifest is the commit point: a workspace interrupted before it appears
	# is treated as uninitialized and can simply be re-created.
	stored: "collections.OrderedDict[ResourceKey, dict]" = collections.OrderedDict()
	for key, meta in records.items():
		data = blob_sources[meta["blob"]]
		blob = _sha256_bytes(data)
		workspace._store_blob(blob, data)
		stored[key] = {
			"name": meta["name"],
			"attributes": meta["attributes"],
			"length": len(data),
			"blob": blob,
		}

	state_id = workspace._store_state(attributes, header, stored)
	# Validate the freshly imported state before publishing it.
	_compute_layout(stored)
	workspace._write_manifest(state_id, {}, 0)
	return workspace


def _is_incomplete_workspace_dir(path: str) -> bool:
	"""Whether a directory contains only remnants of an aborted initialization."""

	try:
		entries = set(os.listdir(path))
	except OSError:
		return False
	return entries <= {_STATES_DIR, _BLOBS_DIR, _LEASES_DIR, _LOCK_NAME}


def _remove_workspace_contents(path: str) -> None:
	import shutil

	if not os.path.isdir(path):
		os.unlink(path)
		return
	for name in (_MANIFEST_NAME, _LOCK_NAME):
		try:
			os.unlink(os.path.join(path, name))
		except FileNotFoundError:
			pass
	for subdir in (_STATES_DIR, _BLOBS_DIR, _LEASES_DIR):
		subpath = os.path.join(path, subdir)
		if os.path.isdir(subpath):
			shutil.rmtree(subpath)
	_fsync_dir(path)


def _read_source_resource_file(
	source: typing.Union[str, os.PathLike, typing.BinaryIO],
) -> typing.Tuple[int, typing.Tuple[bytes, bytes], "collections.OrderedDict[ResourceKey, dict]", typing.Dict[str, bytes]]:
	"""Read a resource file into an uncompressed in-memory description.

	Returns ``(file_attributes, header, records, blob_sources)`` where each
	record's ``blob`` field is a temporary identifier into ``blob_sources``.
	"""

	own_stream = False
	if isinstance(source, (str, os.PathLike)):
		try:
			f: typing.BinaryIO = open(os.fspath(source), "rb")
		except FileNotFoundError:
			raise WorkspaceError(f"Source resource file does not exist: {source!s}") from None
		own_stream = True
	else:
		f = source
		if not f.seekable():
			if own_stream:
				f.close()
			raise WorkspaceError("The source resource file must be a seekable binary stream")

	try:
		f.seek(0)
		raw_header = f.read(_FILE_HEADER_SIZE)
		if len(raw_header) != _FILE_HEADER_SIZE:
			raise WorkspaceFormatError("Source file is too short to be a resource file")
		try:
			data_offset, map_offset, data_length, map_length, system_data, application_data = api.STRUCT_RESOURCE_HEADER.unpack(raw_header)
		except struct.error as e:
			raise WorkspaceFormatError(f"Invalid resource file header: {e}") from e
		if data_offset != _FILE_HEADER_SIZE:
			raise WorkspaceFormatError(
				f"Source resource file has unusual data offset {data_offset} (expected {_FILE_HEADER_SIZE})"
			)
		# The map normally starts exactly where the data section ends, but some
		# writers leave a gap; anything inside the file is acceptable.
		if map_offset < data_offset:
			raise WorkspaceFormatError("Source resource file has an invalid resource map offset")
		if map_length < _MAP_HEADER_SIZE:
			raise WorkspaceFormatError("Source resource file has an invalid resource map length")

		# Read the resource map (it is small compared to the data section).
		f.seek(map_offset)
		map_data = f.read(map_length)
		if len(map_data) != map_length:
			raise WorkspaceFormatError("Source resource file is truncated in the resource map")
		try:
			file_attributes, type_list_offset, name_list_offset = api.STRUCT_RESOURCE_MAP_HEADER.unpack(
				map_data[: _MAP_HEADER_SIZE]
			)
		except struct.error as e:
			raise WorkspaceFormatError(f"Invalid resource map header: {e}") from e
		if type_list_offset > len(map_data) - _TYPE_LIST_HEADER_SIZE:
			raise WorkspaceFormatError("Resource type list offset is out of range")
		if name_list_offset > len(map_data):
			raise WorkspaceFormatError("Resource name list offset is out of range")

		type_count = (struct.unpack(">H", map_data[type_list_offset : type_list_offset + 2])[0] + 1) % 0x10000
		records: "collections.OrderedDict[ResourceKey, dict]" = collections.OrderedDict()
		blob_sources: typing.Dict[str, bytes] = {}
		for type_index in range(type_count):
			entry_offset = type_list_offset + _TYPE_LIST_HEADER_SIZE + _TYPE_ENTRY_SIZE * type_index
			if entry_offset + _TYPE_ENTRY_SIZE > len(map_data):
				raise WorkspaceFormatError("Resource type list is truncated")
			resource_type, count_m1, reference_offset = api.STRUCT_RESOURCE_TYPE.unpack(
				map_data[entry_offset : entry_offset + _TYPE_ENTRY_SIZE]
			)
			count = (count_m1 + 1) % 0x10000
			for reference_index in range(count):
				ref_offset = type_list_offset + reference_offset + _REFERENCE_SIZE * reference_index
				if ref_offset + _REFERENCE_SIZE > len(map_data):
					raise WorkspaceFormatError("Resource reference list is truncated")
				resource_id, name_offset, attributes_and_data_offset = api.STRUCT_RESOURCE_REFERENCE.unpack(
					map_data[ref_offset : ref_offset + _REFERENCE_SIZE]
				)
				resource_attributes = attributes_and_data_offset >> 24
				resource_data_offset = attributes_and_data_offset & 0xffffff

				if name_offset == 0xffff:
					name = None
				else:
					name_pos = name_list_offset + name_offset
					if name_pos >= len(map_data):
						raise WorkspaceFormatError("Resource name offset is out of range")
					name_length = map_data[name_pos : name_pos + 1]
					if not name_length:
						raise WorkspaceFormatError("Resource name is truncated")
					name_end = name_pos + 1 + name_length[0]
					if name_end > len(map_data):
						raise WorkspaceFormatError("Resource name is truncated")
					name = bytes(map_data[name_pos + 1 : name_end])

				key = ResourceKey(resource_type, resource_id)
				if key in records:
					raise WorkspaceFormatError(f"Duplicate resource {resource_type!r} ({resource_id})")

				# Read the resource's raw data.
				data_pos = data_offset + resource_data_offset
				if resource_data_offset + 4 > data_length:
					raise WorkspaceFormatError("Resource data offset is out of range")
				f.seek(data_pos)
				raw_length_bytes = f.read(4)
				if len(raw_length_bytes) != 4:
					raise WorkspaceFormatError("Resource data length is truncated")
				(raw_length,) = struct.unpack(">I", raw_length_bytes)
				if resource_data_offset + 4 + raw_length > data_length:
					raise WorkspaceFormatError("Resource data extends past the resource data section")
				f.seek(data_pos + 4)
				raw_data = f.read(raw_length)
				if len(raw_data) != raw_length:
					raise WorkspaceFormatError("Resource data is truncated")

				data = _decompress_if_needed(raw_data, resource_attributes, resource_type, resource_id)
				if data is None:
					raise WorkspaceFormatError(
						f"Resource {resource_type!r} ({resource_id}) is compressed and could not be decompressed; "
						"the workspace can only be initialized from uncompressed resources"
					)
				resource_attributes &= ~api.ResourceAttrs.resCompressed.value
				blob_sources[_sha256_bytes(data)] = data
				records[key] = {
					"name": name,
					"attributes": resource_attributes,
					"length": len(data),
					"blob": _sha256_bytes(data),
				}
	finally:
		if own_stream:
			f.close()

	return file_attributes, (system_data, application_data), records, blob_sources


def _decompress_if_needed(raw_data: bytes, attributes: int, resource_type: bytes, resource_id: int) -> typing.Optional[bytes]:
	if not attributes & api.ResourceAttrs.resCompressed.value:
		return raw_data
	from . import compress

	try:
		return compress.decompress(raw_data)
	except Exception:
		return None


# --------------------------------------------------------------------------
# Cleanup of released snapshot states
# --------------------------------------------------------------------------


def _prune_released_snapshot_states(workspace: Workspace, *, dry_run: bool = False) -> typing.Tuple[int, int]:
	"""Delete states that became unreachable after snapshots were released.

	States are content-addressed and immutable, so an unreachable state is
	useless; removing it allows its blobs to be reclaimed as well. This is
	called opportunistically after releasing snapshots, keeping the on-disk
	footprint small without requiring an explicit compaction.
	"""

	with workspace._write_lock():
		manifest = workspace._read_manifest()
		live = {manifest.current}
		live.update(entry["state"] for entry in manifest.snapshots.values())
		removed = 0
		reclaimed = 0
		for entry in _iter_dir(os.path.join(workspace.path, _STATES_DIR)):
			if not entry.endswith(".json"):
				continue
			state_id = entry[:-5]
			if state_id in live:
				continue
			path = os.path.join(workspace.path, _STATES_DIR, entry)
			if not os.path.exists(path):
				continue
			if not dry_run:
				try:
					reclaimed += os.path.getsize(path)
					os.unlink(path)
				except OSError:
					continue
			removed += 1
	return removed, reclaimed


# --------------------------------------------------------------------------
# Module-level entry points
# --------------------------------------------------------------------------


def create(
	path: typing.Union[str, os.PathLike],
	source: typing.Union[str, os.PathLike, typing.BinaryIO],
	*,
	replace: bool = False,
) -> Workspace:
	"""Initialize a revision workspace at ``path`` from a valid ``.rsrc`` file.

	The source may be a path or a seekable binary stream and is only read.
	After this returns, the source can be moved or deleted; all later
	operations need only the workspace directory.
	"""

	return Workspace.create(path, source, replace=replace)


create_workspace = create
init_workspace = create
init = create
initialize = create
initialize_workspace = create
new_workspace = create
open_revision_workspace = None  # assigned below


def open_workspace(path: typing.Union[str, os.PathLike]) -> Workspace:
	"""Reopen an existing revision workspace using only its directory."""

	return Workspace(path)


load_workspace = open_workspace
load = open_workspace
open_workspace_directory = open_workspace
open_revision_workspace = open_workspace
reopen_workspace = open_workspace


# A descriptive alias, since a workspace stores a revision history.
RevisionWorkspace = Workspace

# Descriptive method aliases, covering common naming conventions.
Workspace.export_rsrc = Workspace.export  # type: ignore[attr-defined]
Workspace.write_rsrc = Workspace.export  # type: ignore[attr-defined]
Workspace.save_rsrc = Workspace.export  # type: ignore[attr-defined]
Workspace.export_to = Workspace.export  # type: ignore[attr-defined]
Workspace.write = Workspace.export  # type: ignore[attr-defined]
Workspace.retain_snapshot = Workspace.snapshot  # type: ignore[attr-defined]
Workspace.snapshot_state = Workspace.snapshot  # type: ignore[attr-defined]
Workspace.drop_snapshot = Workspace.release_snapshot  # type: ignore[attr-defined]
Workspace.remove_snapshot = Workspace.release_snapshot  # type: ignore[attr-defined]
Workspace.snapshot_names = Workspace.list_snapshots  # type: ignore[attr-defined]
Workspace.gc = Workspace.compact  # type: ignore[attr-defined]
Workspace.cleanup = Workspace.compact  # type: ignore[attr-defined]
Workspace.vacuum = Workspace.compact  # type: ignore[attr-defined]
Transaction.put = Transaction.set  # type: ignore[attr-defined]
Transaction.upsert = Transaction.set  # type: ignore[attr-defined]
Transaction.drop = Transaction.delete  # type: ignore[attr-defined]
Transaction.erase = Transaction.delete  # type: ignore[attr-defined]


def is_workspace(path: typing.Union[str, os.PathLike]) -> bool:
	try:
		with open(os.path.join(os.fspath(path), _MANIFEST_NAME), "rb") as f:
			_parse_manifest(f.read())
		return True
	except (OSError, WorkspaceError):
		return False


workspace_exists = is_workspace


# --------------------------------------------------------------------------

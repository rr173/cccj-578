"""Recovery of groups of resources from multiple backup resource files.

This module provides the :func:`recover` entry point, which assembles a new
resource file from several backup ``.rsrc`` files. The caller specifies one or
more resource groups (for example an image resource and its matching color
table). Each group is recovered from the highest-priority backup that contains
a complete and readable copy of all of the group's members. Different groups
may be recovered from different backups.

The output is a regular, uncompressed ``.rsrc`` file that can be opened
independently of all backups, using any ordinary resource fork reader
(including :mod:`rsrcfork` itself).

Memory use is deliberately kept low even for large resources. Resource data is
validated, decompressed, and copied in small chunks, so a resource that
decompresses to many megabytes never has to be held in memory in full.
"""

import collections
import collections.abc
import os
import struct
import typing

from . import api
from . import compress

__all__ = [
	"GroupResult",
	"RecoverError",
	"RecoveryFailure",
	"RecoveryResult",
	"RecoveryResultGroup",
	"RecoveryResultError",
	"ResourceGroup",
	"ResourceKey",
	"recover",
	"recover_groups",
	"recover_resources",
	"restore",
	"restore_resources",
]


# The size of the common compressed resource header. Both known compression
# types ("type 8" and "type 9") use a header of this size. The header length
# field in the compressed data is sometimes incorrectly set to zero, so it
# cannot be used to determine the actual header size.
_COMPRESSED_HEADER_SIZE = compress.common.STRUCT_COMPRESSED_HEADER.size

# The buffer size used when copying resource data into the output file. This is
# deliberately small so that the recovery process uses very little memory even
# when resources are many megabytes in size.
_COPY_BUFFER_SIZE = 64 * 1024

# The maximum value that fits in the 24-bit resource data offset field of a
# resource reference in the resource map.
_MAX_DATA_OFFSET = (1 << 24) - 1

# The maximum value that fits in the 16-bit resource name offset field.
_MAX_NAME_OFFSET = 0xffff

# The size of the resource file header.
_FILE_HEADER_SIZE = api.STRUCT_RESOURCE_HEADER.size

# The size of the resource map header.
_MAP_HEADER_SIZE = api.STRUCT_RESOURCE_MAP_HEADER.size

# The number of bytes that a resource reference occupies in the resource map.
_REFERENCE_SIZE = api.STRUCT_RESOURCE_REFERENCE.size


class RecoverError(Exception):
	"""Raised when the recovery request itself is invalid (for example because resource groups overlap)."""

	pass


class ResourceKey(typing.NamedTuple):
	"""The type and ID that identify a resource within a resource file."""

	type: bytes
	id: int

	def __str__(self) -> str:
		return f"{self.type!r} ({self.id})"


class ResourceGroup(typing.NamedTuple):
	"""A named group of resources that should be recovered together from the same backup."""

	name: typing.Any
	resources: typing.Tuple[ResourceKey, ...]


class RecoveryFailure(object):
	"""A problem that prevented one group's resources in one backup from being used.

	The most important kind of failure is a decode failure, which is reported when a compressed
	resource has a truncated header, truncated compressed data, or a decompressed length that
	does not match the length stored in the resource. Failures are preserved in the recovery
	result even if a usable copy of the group was found in a later backup.
	"""

	__slots__ = ("backup", "backup_index", "group", "type", "id", "kind", "reason", "message")

	# Failure kinds.
	#: The backup could not be opened as a resource file at all.
	BACKUP_OPEN = "backup_open"
	#: A requested resource is not present in the backup.
	MISSING = "missing"
	#: The resource's name could not be read.
	NAME = "name"
	#: The compressed resource header is truncated or otherwise invalid.
	COMPRESSED_HEADER = "compressed_header"
	#: The compressed data ends before the decompressor has finished, or the resource data block extends past the end of the backup.
	TRUNCATED = "truncated"
	#: The decompressed data length does not match the length stored in the compressed resource header.
	LENGTH_MISMATCH = "length_mismatch"
	#: The compressed resource uses an unsupported compression type or decompressor.
	UNSUPPORTED = "unsupported"
	#: The compressed data is malformed for some other reason.
	DECODE = "decode"
	#: The resource is present, but including it in the output would make the output exceed the
	#: format's 16 MiB resource data limit.
	TOO_LARGE = "too_large"
	#: An I/O error occurred while reading the backup or writing the output.
	IO = "io"

	def __init__(
		self,
		*,
		backup: typing.Any,
		backup_index: int,
		group: typing.Any,
		resource_type: typing.Optional[bytes],
		resource_id: typing.Optional[int],
		kind: str,
		reason: str,
		message: str = "",
	) -> None:
		super().__init__()

		self.backup = backup
		self.backup_index = backup_index
		self.group = group
		self.type = resource_type
		self.id = resource_id
		self.kind = kind
		self.reason = reason
		self.message = message

	@property
	def resource(self) -> typing.Optional[ResourceKey]:
		"""The type and ID of the resource that failed, or None if the failure is not resource-specific."""

		if self.type is None or self.id is None:
			return None
		return ResourceKey(self.type, self.id)

	@property
	def is_decode_failure(self) -> bool:
		"""Whether this failure is related to decoding (decompressing) resource data."""

		return self.kind in {self.COMPRESSED_HEADER, self.TRUNCATED, self.LENGTH_MISMATCH, self.UNSUPPORTED, self.DECODE}

	def to_dict(self) -> typing.Mapping[str, typing.Any]:
		return collections.OrderedDict([
			("backup", self.backup),
			("backup_index", self.backup_index),
			("group", self.group),
			("type", self.type),
			("id", self.id),
			("kind", self.kind),
			("reason", self.reason),
			("message", self.message),
		])

	def __repr__(self) -> str:
		resource_desc = ""
		if self.type is not None and self.id is not None:
			resource_desc = f", resource {self.type!r} ({self.id})"
		return (
			f"<{type(self).__qualname__} backup {self.backup!r} (index {self.backup_index}), "
			f"group {self.group!r}{resource_desc}, {self.kind}: {self.reason}>"
		)

	def __str__(self) -> str:
		parts = [f"backup {self.backup!r} (index {self.backup_index})"]
		parts.append(f"group {self.group!r}")
		if self.type is not None and self.id is not None:
			parts.append(f"resource {self.type!r} ({self.id})")
		parts.append(f"{self.kind}: {self.reason}")
		if self.message:
			parts[-1] = f"{parts[-1]} ({self.message})"
		return ", ".join(parts)


class GroupResult(object):
	"""The recovery result for a single resource group."""

	__slots__ = ("name", "resources", "backup", "backup_index", "recovered", "reason", "failures", "byte_count")

	def __init__(
		self,
		*,
		name: typing.Any,
		resources: typing.Tuple[ResourceKey, ...],
		backup: typing.Any,
		backup_index: typing.Optional[int],
		recovered: bool,
		reason: typing.Optional[str],
		failures: typing.Tuple[RecoveryFailure, ...],
		byte_count: int = 0,
	) -> None:
		super().__init__()

		self.name = name
		self.resources = resources
		self.backup = backup
		self.backup_index = backup_index
		self.recovered = recovered
		self.reason = reason
		self.failures = failures
		self.byte_count = byte_count

	@property
	def sources(self) -> typing.Optional[typing.Tuple[str, int]]:
		"""The backup path and index that were used, or None if the group could not be recovered."""

		if not self.recovered:
			return None
		return (self.backup, self.backup_index)  # type: ignore[return-value]

	def to_dict(self) -> typing.Mapping[str, typing.Any]:
		return collections.OrderedDict([
			("name", self.name),
			("resources", [{"type": key.type, "id": key.id} for key in self.resources]),
			("backup", self.backup),
			("backup_index", self.backup_index),
			("recovered", self.recovered),
			("reason", self.reason),
			("byte_count", self.byte_count),
			("failures", [failure.to_dict() for failure in self.failures]),
		])

	def __repr__(self) -> str:
		if self.recovered:
			status = f"recovered from backup {self.backup!r} (index {self.backup_index})"
		else:
			status = f"not recovered ({self.reason})"
		return f"<{type(self).__qualname__} group {self.name!r}, {len(self.resources)} resources, {status}>"


# Compatibility alias (a more descriptive name for the per-group result type).
RecoveryResultGroup = GroupResult
# Compatibility alias (a more descriptive name for the per-failure type).
RecoveryResultError = RecoveryFailure


class RecoveryResult(object):
	"""The result of a :func:`recover` call.

	``groups`` contains one :class:`GroupResult` for every requested group, in the caller's order.
	``errors`` contains every :class:`RecoveryFailure` that was encountered, including failures from
	backups that were tried but rejected before a usable copy was found in a later backup.
	"""

	__slots__ = ("output_path", "groups", "errors", "backup_paths")

	def __init__(
		self,
		*,
		output_path: typing.Any,
		groups: typing.Tuple[GroupResult, ...],
		errors: typing.Tuple[RecoveryFailure, ...],
		backup_paths: typing.Tuple[typing.Any, ...],
	) -> None:
		super().__init__()

		self.output_path = output_path
		self.groups = groups
		self.errors = errors
		self.backup_paths = backup_paths

	@property
	def sources(self) -> "collections.OrderedDict[typing.Any, typing.Optional[typing.Any]]":
		"""A mapping from each group name to the backup path it was recovered from, or None if it could not be recovered."""

		return collections.OrderedDict((group.name, group.backup if group.recovered else None) for group in self.groups)

	@property
	def failures(self) -> typing.Tuple[RecoveryFailure, ...]:
		"""Alias for :attr:`errors`, listing every failure that was encountered."""

		return self.errors

	@property
	def recovered(self) -> bool:
		"""Whether all requested groups were recovered."""

		return all(group.recovered for group in self.groups)

	# Convenience alias.
	@property
	def ok(self) -> bool:
		return self.recovered

	@property
	def recovered_groups(self) -> typing.Tuple[GroupResult, ...]:
		return tuple(group for group in self.groups if group.recovered)

	@property
	def failed_groups(self) -> typing.Tuple[GroupResult, ...]:
		return tuple(group for group in self.groups if not group.recovered)

	@property
	def decode_errors(self) -> typing.Tuple[RecoveryFailure, ...]:
		"""Only the failures that are related to decoding compressed resource data."""

		return tuple(failure for failure in self.errors if failure.is_decode_failure)

	def group(self, name: typing.Any) -> GroupResult:
		"""Look up a group result by the group name that was passed to :func:`recover`."""

		for group in self.groups:
			if group.name == name:
				return group
		raise KeyError(name)

	def __getitem__(self, name: typing.Any) -> GroupResult:
		return self.group(name)

	def __iter__(self) -> typing.Iterator[GroupResult]:
		return iter(self.groups)

	def __len__(self) -> int:
		return len(self.groups)

	def to_dict(self) -> typing.Mapping[str, typing.Any]:
		return collections.OrderedDict([
			("output_path", self.output_path),
			("backup_paths", list(self.backup_paths)),
			("groups", [group.to_dict() for group in self.groups]),
			("errors", [failure.to_dict() for failure in self.errors]),
		])

	def __repr__(self) -> str:
		recovered_count = sum(1 for group in self.groups if group.recovered)
		return (
			f"<{type(self).__qualname__} output {self.output_path!r}, "
			f"{recovered_count}/{len(self.groups)} groups recovered, {len(self.errors)} errors>"
		)


class _MemberFailure(Exception):
	"""Internal exception used to abort one backup's copy of a resource group."""

	def __init__(self, kind: str, reason: str, message: str = "") -> None:
		super().__init__(reason)

		self.kind = kind
		self.reason = reason
		self.message = message


class _LimitedReader(object):
	"""A read-only stream wrapper that bounds reads to a fixed number of bytes.

	The wrapper also keeps track of whether the underlying stream ended before the declared
	number of bytes had been read. This is needed to detect resource data that extends past
	the end of the backup, even if the decompressor happens to finish without an error.
	"""

	__slots__ = ("_stream", "remaining", "truncated")

	def __init__(self, stream: typing.BinaryIO, length: int) -> None:
		super().__init__()

		self._stream = stream
		self.remaining = length
		self.truncated = False

	def readable(self) -> bool:
		return True

	def read(self, size: typing.Optional[int] = -1) -> bytes:
		if size is None or size < 0:
			size = self.remaining
		else:
			size = min(size, self.remaining)

		if size <= 0:
			return b""

		data = self._stream.read(size)
		self.remaining -= len(data)
		if len(data) < size:
			# The underlying stream ended before all of the declared data was read.
			self.truncated = True
		return data


def _read_small(stream: typing.BinaryIO, byte_count: int) -> bytes:
	"""Read exactly byte_count bytes, raising a _MemberFailure if the stream ends prematurely.

	This is only used for the fixed-size compressed resource header, whose size is known to be
	small, so a single read call is guaranteed not to allocate an excessive amount of memory.
	"""

	data = stream.read(byte_count)
	if len(data) != byte_count:
		raise _MemberFailure("truncated", f"truncated compressed resource header: expected {byte_count} bytes, but only got {len(data)} bytes")
	return data


def _iterate_stream(stream: typing.BinaryIO, byte_count: int) -> typing.Iterator[bytes]:
	"""Yield at most byte_count bytes from the stream in small chunks, raising _MemberFailure on premature EOF."""

	remaining = byte_count
	while remaining > 0:
		data = stream.read(min(_COPY_BUFFER_SIZE, remaining))
		if not data:
			raise _MemberFailure("truncated", f"truncated resource data: expected {byte_count} bytes, but the backup ended after {byte_count - remaining} bytes")
		remaining -= len(data)
		yield data


def _coerce_resource_type(value: typing.Any) -> bytes:
	"""Convert a caller-supplied resource type to its four-byte representation."""

	if isinstance(value, str):
		try:
			value = value.encode("ascii")
		except UnicodeEncodeError:
			raise ValueError(f"Invalid resource type: {value!r} (must be encodable as ASCII)")

	if not isinstance(value, (bytes, bytearray, memoryview)):
		raise TypeError(f"Invalid resource type: {value!r} (must be bytes or str)")

	value = bytes(value)
	if len(value) != 4:
		raise ValueError(f"Invalid resource type: {value!r} (must be exactly 4 bytes long)")

	return value


def _coerce_resource_id(value: typing.Any) -> int:
	"""Convert a caller-supplied resource ID to an integer in the signed 16-bit range."""

	if isinstance(value, bool) or not isinstance(value, int):
		try:
			value = int(value)  # type: ignore[arg-type]
		except (TypeError, ValueError):
			raise TypeError(f"Invalid resource ID: {value!r} (must be an integer)")

	if not -0x8000 <= value <= 0x7fff:
		raise ValueError(f"Invalid resource ID: {value!r} (must be between -32768 and 32767)")

	return value


def _coerce_member(member: typing.Any) -> ResourceKey:
	"""Convert a caller-supplied group member specification to a ResourceKey."""

	if isinstance(member, ResourceKey):
		return ResourceKey(_coerce_resource_type(member.type), _coerce_resource_id(member.id))

	if isinstance(member, typing.Mapping):  # type: ignore[arg-type]
		resource_type = None
		resource_id = None
		for type_name in ("type", "resource_type", "restype", "resourceType"):
			if type_name in member:
				resource_type = member[type_name]
				break
		for id_name in ("id", "resource_id", "resid", "resourceId"):
			if id_name in member:
				resource_id = member[id_name]
				break
		if resource_type is None or resource_id is None:
			raise ValueError(f"Invalid resource member specification: {member!r}")
		return ResourceKey(_coerce_resource_type(resource_type), _coerce_resource_id(resource_id))

	if isinstance(member, str):
		# Convenience form: "TYPE:ID" (the type is exactly four characters).
		if len(member) >= 6 and member[4] == ":":
			return ResourceKey(_coerce_resource_type(member[:4]), _coerce_resource_id(member[5:]))
		raise ValueError(f"Invalid resource member specification: {member!r}")

	if isinstance(member, (tuple, list)) and len(member) == 2:
		return ResourceKey(_coerce_resource_type(member[0]), _coerce_resource_id(member[1]))

	raise ValueError(f"Invalid resource member specification: {member!r}")


def _normalize_groups(groups: typing.Any) -> typing.Tuple[ResourceGroup, ...]:
	"""Normalize the caller's group specification into a tuple of ResourceGroup objects."""

	if isinstance(groups, typing.Mapping):  # type: ignore[arg-type]
		items = list(groups.items())
	else:
		items = []
		for item in groups:
			if isinstance(item, ResourceGroup):
				items.append((item.name, item.resources))
			elif isinstance(item, typing.Mapping):  # type: ignore[arg-type]
				name = item.get("name", item.get("group"))
				members = item.get("resources", item.get("members"))
				if name is None or members is None:
					raise ValueError(f"Invalid resource group specification: {item!r}")
				items.append((name, members))
			elif isinstance(item, (tuple, list)) and len(item) == 2:
				items.append((item[0], item[1]))
			else:
				raise ValueError(f"Invalid resource group specification: {item!r}")

	result = []
	seen_names = set()
	seen_keys = {}
	for name, members in items:
		if name in seen_names:
			raise RecoverError(f"Duplicate resource group name: {name!r}")
		seen_names.add(name)

		normalized_members = []
		seen_members = set()
		for member in members:
			key = _coerce_member(member)
			if key in seen_members:
				raise RecoverError(f"Resource group {name!r} contains the resource {key} more than once")
			seen_members.add(key)

			if key in seen_keys:
				raise RecoverError(
					f"Resource groups must not overlap: resource {key} is used by both group "
					f"{seen_keys[key]!r} and group {name!r}"
				)
			seen_keys[key] = name
			normalized_members.append(key)

		result.append(ResourceGroup(name, tuple(normalized_members)))

	return tuple(result)


def _normalize_backups(backups: typing.Any) -> typing.Tuple[typing.Any, ...]:
	"""Normalize the caller's backup list into a tuple of paths."""

	if isinstance(backups, (str, bytes, os.PathLike)):
		backups = [backups]

	result = []
	for backup in backups:
		path = backup if isinstance(backup, (str, bytes)) else os.fspath(backup)
		# ResourceFile.open builds paths by joining the file name with a fixed string, which does
		# not work for bytes paths. Normalize all paths to str so that bytes paths are supported.
		result.append(os.fsdecode(path))

	if not result:
		raise RecoverError("At least one backup resource file is required")

	return tuple(result)


def _describe_exception(e: BaseException) -> str:
	"""Produce a stable textual description of an exception without retaining the exception object."""

	message = str(e)
	if message:
		return f"{type(e).__name__}: {message}"
	else:
		return type(e).__name__


def _classify_decompress_error(e: BaseException) -> typing.Tuple[str, str]:
	"""Map a decompression exception to a failure kind and a human-readable reason."""

	message = str(e)

	if "Unsupported 'dcmp' ID" in message:
		return RecoveryFailure.UNSUPPORTED, f"unsupported decompressor: {message}"
	elif "Unsupported compression type" in message:
		return RecoveryFailure.UNSUPPORTED, f"unsupported compression type: {message}"
	elif "Actual length of decompressed data" in message and "does not match" in message:
		return RecoveryFailure.LENGTH_MISMATCH, f"decompressed length mismatch: {message}"
	elif "Attempted to read" in message and "but only got" in message:
		return RecoveryFailure.TRUNCATED, f"truncated compressed data: {message}"
	elif "Invalid header" in message or "Invalid signature" in message:
		return RecoveryFailure.COMPRESSED_HEADER, f"invalid compressed resource header: {message}"
	else:
		return RecoveryFailure.DECODE, f"decompression failed: {message}"


def _lookup_resource(rf: api.ResourceFile, key: ResourceKey) -> api.Resource:
	"""Look up a resource by type and ID, raising _MemberFailure if it is missing."""

	try:
		reses = rf[key.type]
	except KeyError:
		raise _MemberFailure(RecoveryFailure.MISSING, f"resource type {key.type!r} is not present in the backup")

	try:
		return reses[key.id]
	except KeyError:
		raise _MemberFailure(RecoveryFailure.MISSING, f"no resource with ID {key.id} exists in the backup")


def _parse_compressed_header(stream: typing.BinaryIO, raw_length: int) -> typing.Tuple[compress.CompressedHeaderInfo, "_LimitedReader"]:
	"""Read and parse a compressed resource header from the start of a resource's raw data.

	Returns the parsed header and the limited reader that provides the compressed payload.
	"""

	if raw_length < _COMPRESSED_HEADER_SIZE:
		raise _MemberFailure(
			RecoveryFailure.COMPRESSED_HEADER,
			f"truncated compressed resource header: resource contains only {raw_length} bytes, but the header requires {_COMPRESSED_HEADER_SIZE} bytes",
		)

	limited = _LimitedReader(stream, raw_length)
	header_bytes = _read_small(limited, _COMPRESSED_HEADER_SIZE)
	if limited.truncated:
		raise _MemberFailure(
			RecoveryFailure.COMPRESSED_HEADER,
			f"truncated compressed resource header: the backup ended before all {_COMPRESSED_HEADER_SIZE} header bytes could be read",
		)

	try:
		header_info = compress.CompressedHeaderInfo.parse(header_bytes)
	except compress.DecompressError as e:
		kind, reason = _classify_decompress_error(e)
		if kind == RecoveryFailure.DECODE:
			kind = RecoveryFailure.COMPRESSED_HEADER
		raise _MemberFailure(kind, reason)

	return header_info, limited


def _copy_member(
	out: typing.BinaryIO,
	rf: api.ResourceFile,
	key: ResourceKey,
	res: api.Resource,
	attributes: api.ResourceAttrs,
) -> int:
	"""Stream a resource's (decompressed if necessary) data into the output file, validating it fully.

	Returns the number of bytes of resource data that were written. The caller is responsible for
	writing and backfilling the four-byte resource data length header.
	"""

	try:
		raw_length = res.length_raw
		data_offset = res.data_raw_offset
	except Exception as e:
		raise _MemberFailure(RecoveryFailure.IO, f"could not read the resource's data block header: {_describe_exception(e)}")

	stream = rf._stream
	try:
		stream.seek(rf.data_offset + data_offset + api.STRUCT_RESOURCE_DATA_HEADER.size)
	except Exception as e:
		raise _MemberFailure(RecoveryFailure.IO, f"could not seek to the resource data: {_describe_exception(e)}")

	if api.ResourceAttrs.resCompressed in attributes:
		header_info, limited = _parse_compressed_header(stream, raw_length)

		decompressed_length = 0
		iterator = compress.decompress_stream_parsed(header_info, limited)
		try:
			for chunk in iterator:
				if chunk:
					decompressed_length += len(chunk)
					if decompressed_length > header_info.decompressed_length:
						# The resource declares a smaller length than the data that has been
						# produced so far. Abort early rather than decompressing (and writing)
						# a potentially unbounded amount of data that would be rejected anyway.
						raise _MemberFailure(
							RecoveryFailure.LENGTH_MISMATCH,
							f"decompressed length mismatch: header declares only {header_info.decompressed_length} bytes, but the decompressed data is already longer",
						)
					out.write(chunk)
		except compress.DecompressError as e:
			kind, reason = _classify_decompress_error(e)
			raise _MemberFailure(kind, reason)
		except (ValueError, EOFError, struct.error) as e:
			# Some malformed compressed data can cause low-level unpacking errors rather than a
			# DecompressError. Treat these as decode failures too. (OSError is intentionally not
			# caught here, because it is more likely to come from writing the output file.)
			raise _MemberFailure(RecoveryFailure.DECODE, f"decompression failed: {_describe_exception(e)}")
		finally:
			close = getattr(iterator, "close", None)
			if close is not None:
				close()

		if limited.truncated:
			raise _MemberFailure(
				RecoveryFailure.TRUNCATED,
				f"truncated compressed data: the resource declares {raw_length} bytes of compressed data, but the backup ended before all of it could be read",
			)

		if decompressed_length != header_info.decompressed_length:
			raise _MemberFailure(
				RecoveryFailure.LENGTH_MISMATCH,
				f"decompressed length mismatch: header declares {header_info.decompressed_length} bytes, but {decompressed_length} bytes were produced",
			)

		return decompressed_length
	else:
		written = 0
		for chunk in _iterate_stream(stream, raw_length):
			out.write(chunk)
			written += len(chunk)
		return written


def _write_file_header(out: typing.BinaryIO, map_offset: int, data_length: int, map_length: int) -> None:
	header = api.STRUCT_RESOURCE_HEADER.pack(
		_FILE_HEADER_SIZE,
		map_offset,
		data_length,
		map_length,
		bytes(112),
		bytes(128),
	)
	out.seek(0)
	out.write(header)


def _write_map(
	out: typing.BinaryIO,
	map_offset: int,
	resources: typing.Sequence[typing.Tuple[ResourceKey, typing.Optional[bytes], int, int]],
) -> int:
	"""Write the resource map for the given resources and return its length.

	Each element of ``resources`` is a tuple of (key, name, attribute value, data offset).
	The data offset is relative to the start of the resource data section.
	"""

	# Group resources by type, preserving the order in which types and resources first appear.
	resources_by_type: "collections.OrderedDict[bytes, typing.List[typing.Tuple[ResourceKey, typing.Optional[bytes], int, int]]]" = collections.OrderedDict()
	for resource in resources:
		resources_by_type.setdefault(resource[0].type, []).append(resource)

	type_count = len(resources_by_type)
	if type_count == 0:
		type_list = struct.pack(">H", 0xffff)
	else:
		type_list_parts = [struct.pack(">H", type_count - 1)]
		reference_list_offset = 2 + 8 * type_count
		for resource_type, type_resources in resources_by_type.items():
			if reference_list_offset > 0xffff:
				raise RecoverError("The recovered resource map is too large (reference list offset exceeds 16 bits)")
			type_list_parts.append(struct.pack(">4sHH", resource_type, len(type_resources) - 1, reference_list_offset))
			reference_list_offset += _REFERENCE_SIZE * len(type_resources)
		type_list = b"".join(type_list_parts)

	name_list_offset = _MAP_HEADER_SIZE + len(type_list) + _REFERENCE_SIZE * len(resources)
	if name_list_offset > _MAX_NAME_OFFSET:
		raise RecoverError("The recovered resource map is too large (name list offset exceeds 16 bits)")

	name_offsets: typing.Dict[bytes, int] = {}
	name_list_parts = []

	reference_list_parts = []
	for resource_type, type_resources in resources_by_type.items():
		for key, name, attributes, data_offset in type_resources:
			if data_offset > _MAX_DATA_OFFSET:
				raise RecoverError(f"The recovered resource data is too large (data offset for {key} exceeds 24 bits)")

			if name is None:
				name_offset = 0xffff
			else:
				if name in name_offsets:
					name_offset = name_offsets[name]
				else:
					name_offset = sum(len(part) for part in name_list_parts)
					if name_offset > _MAX_NAME_OFFSET:
						raise RecoverError("The recovered resource map is too large (resource name offset exceeds 16 bits)")
					if len(name) > 255:
						raise RecoverError(f"Resource name for {key} is too long ({len(name)} bytes, maximum is 255)")
					name_offsets[name] = name_offset
					name_list_parts.append(bytes([len(name)]) + name)

			attributes_and_data_offset = (attributes << 24) | data_offset
			reference_list_parts.append(struct.pack(">hHI4x", key.id, name_offset, attributes_and_data_offset))

	reference_list = b"".join(reference_list_parts)
	name_list = b"".join(name_list_parts)

	map_header = api.STRUCT_RESOURCE_MAP_HEADER.pack(0, _MAP_HEADER_SIZE, name_list_offset)

	map_length = len(map_header) + len(type_list) + len(reference_list) + len(name_list)

	out.seek(map_offset)
	out.write(map_header)
	out.write(type_list)
	out.write(reference_list)
	out.write(name_list)

	return map_length


def recover(
	backups: typing.Any,
	groups: typing.Any,
	output_path: typing.Optional[typing.Union[str, bytes, os.PathLike]] = None,
	*,
	output: typing.Optional[typing.Union[str, bytes, os.PathLike]] = None,
	fork: str = "auto",
) -> RecoveryResult:
	"""Recover resource groups from several backup resource files.

	``backups`` is a sequence of local ``.rsrc`` file paths, in priority order. Each group is
	recovered from the first backup in which all of the group's resources are present and can
	be read completely (including full decompression and length validation).

	``groups`` describes the resource groups. It can be a mapping from group name to an iterable
	of members, or a sequence of ``(name, members)`` pairs. Each member is a ``(type, id)`` pair
	(where ``type`` is a four-byte bytes object or a four-character string, and ``id`` is a signed
	16-bit integer), a :class:`ResourceKey`, or a mapping with ``type`` and ``id`` keys.

	``output_path`` is the path of the ``.rsrc`` file to create. It is a regular, uncompressed
	resource file containing all resources of the successfully recovered groups. Groups that
	cannot be recovered from any backup are omitted entirely; the remaining groups are still
	written. The output file is always created, even if no groups could be recovered (in which
	case it is a valid, empty resource file).

	``fork`` selects the fork of the backup files that is read, and has the same meaning as the
	argument of the same name on :meth:`ResourceFile.open`. The default (``"auto"``) reads the
	resource fork if it exists and contains valid resource data, and falls back to the data fork
	otherwise.

	The return value is a :class:`RecoveryResult` describing which backup was used for each group
	and listing every failure that was encountered, including decode failures from backups that
	were rejected before a usable copy was found. Decode failures are also kept when a later
	backup is used successfully.
	"""

	if output_path is None:
		output_path = output
	elif output is not None:
		raise TypeError("The output_path and output parameters cannot be used together")

	if output_path is None:
		raise TypeError("Missing required argument: output_path")

	backup_paths = _normalize_backups(backups)
	group_specs = _normalize_groups(groups)

	output_path_str = os.fsdecode(os.fspath(output_path))

	failures: typing.List[RecoveryFailure] = []
	group_results: typing.List[GroupResult] = []

	# Resource file objects are opened lazily and kept open for the duration of the call. This
	# keeps the backup contents stable (as required) and avoids repeatedly parsing resource maps.
	open_backups: typing.Dict[int, api.ResourceFile] = {}
	open_errors: typing.Dict[int, BaseException] = {}

	def get_backup(index: int) -> typing.Optional[api.ResourceFile]:
		if index in open_backups:
			return open_backups[index]
		if index in open_errors:
			return None
		try:
			rf = api.ResourceFile.open(backup_paths[index], fork=fork)
		except (OSError, api.InvalidResourceFileError) as e:
			# A backup that cannot be opened is only unusable, not an error in the request itself.
			open_errors[index] = e
			return None
		open_backups[index] = rf
		return rf

	try:
		# Opening the output file is not wrapped in a per-group exception handler below, so a
		# failure here (e.g. because the containing directory does not exist or is not writable)
		# propagates to the caller as a regular OSError. That is a problem with the request
		# itself, not with any backup.
		out = open(output_path_str, "w+b")

		with out:
			# Reserve space for the resource file header. It is filled in at the very end,
			# once the data and map lengths are known.
			out.write(bytes(_FILE_HEADER_SIZE))

			# All successfully recovered resources, in output order.
			output_resources: typing.List[typing.Tuple[ResourceKey, typing.Optional[bytes], int, int]] = []

			for group_spec in group_specs:
				group_failures: typing.List[RecoveryFailure] = []
				recovered_group: typing.Optional[GroupResult] = None

				for backup_index, backup_path in enumerate(backup_paths):
					rf = get_backup(backup_index)
					if rf is None:
						e = open_errors[backup_index]
						failure = RecoveryFailure(
							backup=backup_path,
							backup_index=backup_index,
							group=group_spec.name,
							resource_type=None,
							resource_id=None,
							kind=RecoveryFailure.BACKUP_OPEN,
							reason=f"could not open backup as a resource file: {_describe_exception(e)}",
						)
						failures.append(failure)
						group_failures.append(failure)
						continue

					group_start = out.tell()
					members: typing.List[typing.Tuple[ResourceKey, typing.Optional[bytes], int, int]] = []
					group_byte_count = 0
					current_key: typing.Optional[ResourceKey] = None

					try:
						for key in group_spec.resources:
							current_key = key
							res = _lookup_resource(rf, key)

							# Resource names must be readable for the source backup to be usable,
							# because the recovered resource file should preserve the original name.
							try:
								name = res.name
							except Exception as e:
								raise _MemberFailure(
									RecoveryFailure.NAME,
									f"could not read the resource name: {_describe_exception(e)}",
								)

							attributes = res.attributes

							data_start = out.tell()
							out.write(bytes(api.STRUCT_RESOURCE_DATA_HEADER.size))
							length = _copy_member(out, rf, key, res, attributes)
							end = out.tell()

							# Fill in the four-byte resource data length header.
							out.seek(data_start)
							out.write(api.STRUCT_RESOURCE_DATA_HEADER.pack(length))
							out.seek(end)

							# The data offset field in the resource map is only 24 bits wide, so
							# this resource can only be included if its data block starts within
							# the first 16 MiB of the data section. Fail the current candidate
							# cleanly if this limit would be exceeded.
							data_offset = data_start - _FILE_HEADER_SIZE
							if data_offset > _MAX_DATA_OFFSET:
								raise _MemberFailure(
									RecoveryFailure.TOO_LARGE,
									f"recovered resource file would exceed the 16 MiB resource data offset limit (at resource {key})",
								)

							# The compression flag is removed, because the output data is stored uncompressed.
							attribute_value = attributes.value & ~api.ResourceAttrs.resCompressed.value

							members.append((key, name, attribute_value, data_offset))
							group_byte_count += length
							current_key = None

					except _MemberFailure as e:
						# This backup's copy of the group cannot be used. Roll back any partial data
						# that was written for it and try the next backup.
						out.seek(group_start)
						out.truncate()

						failure = RecoveryFailure(
							backup=backup_path,
							backup_index=backup_index,
							group=group_spec.name,
							resource_type=current_key.type if current_key is not None else None,
							resource_id=current_key.id if current_key is not None else None,
							kind=e.kind,
							reason=e.reason,
							message=e.message,
						)
						failures.append(failure)
						group_failures.append(failure)
						current_key = None
						continue

					except RecoverError:
						# Problems with the recovery request itself are not specific to a backup,
						# so they abort the whole request.
						out.seek(group_start)
						out.truncate()
						raise

					except Exception as e:
						# Unexpected error while reading this backup. Treat it like a failed
						# candidate rather than aborting the whole recovery request.
						out.seek(group_start)
						out.truncate()

						failure = RecoveryFailure(
							backup=backup_path,
							backup_index=backup_index,
							group=group_spec.name,
							resource_type=current_key.type if current_key is not None else None,
							resource_id=current_key.id if current_key is not None else None,
							kind=RecoveryFailure.IO,
							reason=f"could not read resource group from backup: {_describe_exception(e)}",
						)
						failures.append(failure)
						group_failures.append(failure)
						current_key = None
						continue

					# All members of the group were read and validated from this backup.
					output_resources.extend(members)
					recovered_group = GroupResult(
						name=group_spec.name,
						resources=group_spec.resources,
						backup=backup_path,
						backup_index=backup_index,
						recovered=True,
						reason=None,
						failures=tuple(group_failures),
						byte_count=group_byte_count,
					)
					break

				if recovered_group is None:
					if group_failures:
						reason = "no backup contains a complete, readable copy of all resources in this group"
					else:
						reason = "no backups were available"
					recovered_group = GroupResult(
						name=group_spec.name,
						resources=group_spec.resources,
						backup=None,
						backup_index=None,
						recovered=False,
						reason=reason,
						failures=tuple(group_failures),
						byte_count=0,
					)

				group_results.append(recovered_group)

			data_length = out.tell() - _FILE_HEADER_SIZE
			map_offset = _FILE_HEADER_SIZE + data_length

			map_length = _write_map(out, map_offset, output_resources)

			_write_file_header(out, map_offset, data_length, map_length)
			out.flush()
	finally:
		for rf in open_backups.values():
			rf.close()

	return RecoveryResult(
		output_path=output_path_str,
		groups=tuple(group_results),
		errors=tuple(failures),
		backup_paths=backup_paths,
	)

# Convenience aliases with more explicit names.
recover_resources = recover
recover_groups = recover
restore = recover
restore_resources = recover

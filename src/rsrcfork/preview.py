"""Preview preparation and byte-range reading for compressed resource data.

This module adds a two-stage, random-access preview workflow on top of
:mod:`rsrcfork.api` and :mod:`rsrcfork.compress`.

Preparation (see :func:`prepare_preview`) reads an existing ``.rsrc`` resource
fork and a set of resource identifiers (a four-byte type and a signed 16-bit
ID), fully decodes every requested ``'dcmp'`` ID 0 compressed resource to
validate it, and writes a compact *preview artifact*.  The artifact contains
the resource directory (including per-resource success/failure status and
specific decode errors), a sparse checkpoint index for every valid resource,
and the dictionary of stored literals referenced by backreferences.

The artifact can be saved to disk and later opened by a new Python process
together with the unchanged resource fork (each through a seekable binary
stream).  :class:`PreviewReader` then serves arbitrary zero-based,
half-open decoded byte ranges ``[start, end)``.  Only the checkpoint nearest
before the requested range is re-decoded, so a point query transfers a bounded
number of bytes from the two streams regardless of the total decoded size.

Both input files are only ever read; they are never modified.
"""

import io
import os
import struct
import typing

from . import api
from .compress import common as _compress_common
from .compress import dcmp0 as _dcmp0

# The artifact format is internal but stable within this library version.
ARTIFACT_MAGIC = b"RSRCPVW1"
ARTIFACT_FORMAT_VERSION = 1

STRUCT_ARTIFACT_HEADER = struct.Struct(">8sHHIQIHQ26s")
assert STRUCT_ARTIFACT_HEADER.size == 64
ARTIFACT_HEADER_SIZE = STRUCT_ARTIFACT_HEADER.size

# Directory record, one per requested resource, sorted by (type, id).
# Fields: type(4s), signed id(h), status(B), data kind(B), flags(B),
# error category(B), decompressed length(Q), absolute offset of the resource
# data (after its 4-byte length prefix) in the original .rsrc stream(Q),
# raw data length(I), compressed payload start(H),
# checkpoint array offset(Q), checkpoint count(I), checkpoint record size(H),
# literal index offset(Q), literal count(I), literal blob offset(Q),
# error message offset(Q), error message length(I), reserved(10s).
STRUCT_DIRECTORY_RECORD = struct.Struct(">4shBBBBQQIHQIHQIQQI10s")
DIRECTORY_RECORD_SIZE = STRUCT_DIRECTORY_RECORD.size

# Checkpoint record at a resumable decode boundary.
# resume_kind:
#   0 = top-level tag loop boundary (state is just the literal pool count)
#   1 = inside a kind 0x04 difference-encoded 16-bit integer sequence
#   2 = inside a kind 0x06 difference-encoded 32-bit integer sequence
STRUCT_CHECKPOINT = struct.Struct(">QQBBIII")
CHECKPOINT_RECORD_SIZE = STRUCT_CHECKPOINT.size

# One entry of the stored-literal index: absolute artifact offset and length.
STRUCT_LITERAL_INDEX_ENTRY = struct.Struct(">QI")
LITERAL_INDEX_ENTRY_SIZE = STRUCT_LITERAL_INDEX_ENTRY.size

# Checkpoints are placed at roughly this many decoded output bytes apart.
# For a kind 0x04 sequence each decoded 2-byte integer costs one compressed
# difference byte to re-read, so a query needs at most about
# CHECKPOINT_INTERVAL + 4 KiB decoded bytes of re-decode, i. e. roughly half
# that many bytes from the original resource stream.
DEFAULT_CHECKPOINT_INTERVAL = 32 * 1024

STATUS_OK = 0
STATUS_FAILED = 1

KIND_DCMP0 = 0
KIND_RAW = 1

ERROR_NONE = 0
ERROR_NOT_FOUND = 1
ERROR_UNSUPPORTED = 2
ERROR_INVALID_HEADER = 3
ERROR_TRUNCATED = 4
ERROR_ILLEGAL_BACKREFERENCE = 5
ERROR_LENGTH_MISMATCH = 6
ERROR_DECODE_FAILED = 7

_ERROR_CATEGORY_NAMES = {
	ERROR_NONE: "none",
	ERROR_NOT_FOUND: "not_found",
	ERROR_UNSUPPORTED: "unsupported",
	ERROR_INVALID_HEADER: "invalid_header",
	ERROR_TRUNCATED: "truncated",
	ERROR_ILLEGAL_BACKREFERENCE: "illegal_backreference",
	ERROR_LENGTH_MISMATCH: "length_mismatch",
	ERROR_DECODE_FAILED: "decode_failed",
}

# Reverse mapping so callers may construct errors with either the integer code
# used in the artifact or the stable string category name.
_ERROR_CATEGORY_CODES = {name: code for code, name in _ERROR_CATEGORY_NAMES.items()}


def normalize_error_category(category: typing.Union[int, str]) -> typing.Tuple[int, str]:
	"""Return ``(integer code, stable string name)`` for a category value."""
	if isinstance(category, int) and not isinstance(category, bool):
		code = category
		name = _ERROR_CATEGORY_NAMES.get(code, f"category_{code}")
		return code, name
	if isinstance(category, str):
		name = category
		code = _ERROR_CATEGORY_CODES.get(category, ERROR_DECODE_FAILED)
		return code, name
	raise PreviewError(f"Invalid error category: {category!r}")

MIN_RESOURCE_ID = -0x8000
MAX_RESOURCE_ID = 0x7FFF


class PreviewError(Exception):
	"""Base class for all preview preparation and reading errors."""


class PreviewFormatError(PreviewError):
	"""The preview artifact is missing, truncated, corrupt, or unsupported."""


class ResourceKeyError(PreviewError):
	"""A resource identifier is malformed (not four bytes / not a signed 16-bit ID)."""


class PreviewResourceNotFoundError(PreviewError):
	"""The requested resource identifier is not present in the preview artifact."""

	def __init__(self, key: "ResourceKey") -> None:
		super().__init__(f"Resource {key!r} was not included in this preview preparation")
		self.key = key


class PreviewRangeError(PreviewError):
	"""A requested byte range is invalid (negative, reversed, or past the resource end)."""


class ResourcePreviewError(PreviewError):
	"""A prepared resource cannot be queried because preparation recorded a failure.

	The failure is persistent: opening the same artifact in a new process and
	requesting any range of this resource raises this error again.

	``category`` is the stable string category (e.g. ``"truncated"``,
	``"illegal_backreference"``, ``"length_mismatch"``); ``category_code`` is
	the compact integer stored in the artifact.  The error message always names
	the resource's four-byte type and signed ID plus the specific reason.
	"""

	def __init__(
		self,
		key: "ResourceKey",
		category: typing.Union[int, str],
		message: str,
		*,
		length: typing.Optional[int] = None,
	) -> None:
		self.key = key
		self.category_code, self.category = normalize_error_category(category)
		# Backwards-friendly alias used by the probe/tooling.
		self.category_name = self.category
		self.message = message
		self.length = length
		super().__init__(f"Resource {key.type!r} ({key.id}): {self.category}: {message}")


class ResourceKey(object):
	"""A resource identifier: exactly four type bytes and a signed 16-bit ID."""

	__slots__ = ("type", "id")

	type: bytes
	id: int

	def __init__(self, resource_type: typing.Union[bytes, str], resource_id: int) -> None:
		if isinstance(resource_type, str):
			try:
				resource_type = resource_type.encode("macroman")
			except UnicodeEncodeError:
				resource_type = resource_type.encode("ascii")
		if not isinstance(resource_type, (bytes, bytearray)) or len(resource_type) != 4:
			raise ResourceKeyError(f"Resource type must be exactly 4 bytes, got {resource_type!r}")
		resource_type = bytes(resource_type)
		if isinstance(resource_id, bool) or not isinstance(resource_id, int):
			raise ResourceKeyError(f"Resource ID must be an integer, got {resource_id!r}")
		if not (MIN_RESOURCE_ID <= resource_id <= MAX_RESOURCE_ID):
			raise ResourceKeyError(
				f"Resource ID {resource_id} is outside the signed 16-bit range "
				f"[{MIN_RESOURCE_ID}, {MAX_RESOURCE_ID}] used by the resource map"
			)
		self.type = resource_type
		self.id = resource_id

	def _key(self) -> typing.Tuple[bytes, int]:
		return (self.type, self.id)

	def __eq__(self, other: object) -> bool:
		if not isinstance(other, ResourceKey):
			return NotImplemented
		return self._key() == other._key()

	def __hash__(self) -> int:
		return hash(self._key())

	def __lt__(self, other: "ResourceKey") -> bool:
		if not isinstance(other, ResourceKey):
			return NotImplemented
		return self._key() < other._key()

	def __le__(self, other: "ResourceKey") -> bool:
		return self == other or self < other

	def __gt__(self, other: "ResourceKey") -> bool:
		if not isinstance(other, ResourceKey):
			return NotImplemented
		return other < self

	def __ge__(self, other: "ResourceKey") -> bool:
		return self == other or other < self

	def __repr__(self) -> str:
		if all(32 <= b < 127 for b in self.type):
			return f"ResourceKey({self.type.decode('ascii')!r}, {self.id})"
		return f"ResourceKey({self.type!r}, {self.id})"

	def __iter__(self) -> typing.Iterator[typing.Union[bytes, int]]:
		# Allow unpacking as (type, id).
		yield self.type
		yield self.id


KeyLike = typing.Union[ResourceKey, typing.Tuple[typing.Union[bytes, str], int], typing.List[typing.Any]]


def _is_key_pair(value: object) -> bool:
	return (
		isinstance(value, (tuple, list))
		and len(value) == 2
		and isinstance(value[0], (bytes, bytearray, str))
		and isinstance(value[1], int)
		and not isinstance(value[1], bool)
	)


def coerce_key(key: KeyLike) -> ResourceKey:
	"""Normalize a ``(type, id)`` pair (tuple or list) or :class:`ResourceKey`."""

	if isinstance(key, ResourceKey):
		return key
	if _is_key_pair(key):
		return ResourceKey(key[0], key[1])  # type: ignore[index]
	raise ResourceKeyError(
		f"Resource identifier must be a (4-byte type, signed ID) pair, got {key!r}"
	)


def _is_type_bytes(value: object) -> bool:
	return isinstance(value, (bytes, bytearray, str)) and not isinstance(value, ResourceKey)


def parse_query_args(
	args: typing.Tuple[object, ...],
	kwargs: typing.Mapping[str, object],
) -> typing.Tuple[ResourceKey, int, typing.Optional[int]]:
	"""Parse the flexible range-query calling conventions.

	Accepted forms::

	    reader.read_range(key, start, end)
	    reader.read_range((b'TYPE', 0), start, end)
	    reader.read_range(b'TYPE', 0, start, end)
	    reader.read_range(key, start)                 # end defaults to length
	    reader.read_range(b'TYPE', 0, start)          # end defaults to length
	    reader.read_range(key=..., start=..., end=...)
	    reader.read_range(resource_type=b'TYPE', resource_id=0, offset=10, length=4)

	``length``/``size`` may be given instead of ``end`` (``end = start + length``).
	"""

	kw = dict(kwargs)
	key: typing.Optional[ResourceKey] = None
	start: typing.Optional[int] = None
	end: typing.Optional[int] = None

	if "key" in kw and kw["key"] is not None:
		key = coerce_key(typing.cast(KeyLike, kw["key"]))
	elif "resource_key" in kw and kw["resource_key"] is not None:
		key = coerce_key(typing.cast(KeyLike, kw["resource_key"]))

	type_value = kw.get("resource_type", kw.get("type", kw.get("restype")))
	id_value = kw.get("resource_id", kw.get("id", kw.get("resid")))
	if type_value is not None and id_value is not None:
		key = ResourceKey(typing.cast(typing.Union[bytes, str], type_value), typing.cast(int, id_value))

	if "start" in kw and kw["start"] is not None:
		start = typing.cast(int, kw["start"])
	elif "offset" in kw and kw["offset"] is not None:
		start = typing.cast(int, kw["offset"])

	if "end" in kw and kw["end"] is not None:
		end = typing.cast(int, kw["end"])
	elif "stop" in kw and kw["stop"] is not None:
		end = typing.cast(int, kw["stop"])

	length_value = kw.get("length", kw.get("size", kw.get("count")))
	if length_value is not None:
		if start is None:
			raise PreviewRangeError("A length/size was given without a start/offset")
		end = start + typing.cast(int, length_value)

	pos = list(args)
	if key is None and pos:
		first = pos[0]
		if isinstance(first, ResourceKey) or _is_key_pair(first):
			key = coerce_key(typing.cast(KeyLike, first))
			pos = pos[1:]
		elif _is_type_bytes(first) and len(pos) >= 2 and isinstance(pos[1], int) and not isinstance(pos[1], bool):
			key = ResourceKey(typing.cast(typing.Union[bytes, str], first), pos[1])
			pos = pos[2:]
		elif _is_type_bytes(first) and len(pos) == 1:
			# A bare type with no ID: default to ID 0 for convenience.
			key = ResourceKey(typing.cast(typing.Union[bytes, str], first), 0)
			pos = pos[1:]

	if start is None and pos:
		start = typing.cast(int, pos[0])
		pos = pos[1:]
	if end is None and pos:
		end = typing.cast(int, pos[0])
		pos = pos[1:]

	if key is None:
		raise ResourceKeyError("No resource identifier was provided")
	if start is None:
		start = 0
	return key, start, end


class ResourcePreviewInfo(typing.NamedTuple):
	"""The recorded preview status of one prepared resource."""

	key: ResourceKey
	queryable: bool
	kind: int
	length: int
	error_category: int
	error_message: str

	@property
	def kind_name(self) -> str:
		return {KIND_DCMP0: "dcmp0", KIND_RAW: "raw"}.get(self.kind, f"kind_{self.kind}")

	@property
	def error_category_name(self) -> str:
		return _ERROR_CATEGORY_NAMES.get(self.error_category, f"category_{self.error_category}")

	def __str__(self) -> str:
		if self.queryable:
			return (
				f"Resource {self.key.type!r} ({self.key.id}): queryable "
				f"({self.kind_name}, {self.length} decoded bytes)"
			)
		return (
			f"Resource {self.key.type!r} ({self.key.id}): "
			f"{self.error_category_name}: {self.error_message}"
		)

	def raise_if_unqueryable(self) -> None:
		if not self.queryable:
			raise ResourcePreviewError(
				self.key, self.error_category, self.error_message, length=self.length or None
			)


class _Checkpoint(typing.NamedTuple):
	dec_pos: int
	comp_pos: int
	resume_kind: int  # 0 = top boundary, 1 = diff16 loop, 2 = diff32 loop
	cur_value: int
	remaining: int
	lit_count: int

	def pack(self) -> bytes:
		return STRUCT_CHECKPOINT.pack(
			self.dec_pos, self.comp_pos, self.resume_kind, 0,
			self.cur_value & 0xFFFFFFFF, self.remaining & 0xFFFFFFFF, self.lit_count,
		)

	@classmethod
	def unpack(cls, data: bytes) -> "_Checkpoint":
		dec_pos, comp_pos, resume_kind, _reserved, cur_value, remaining, lit_count = (
			STRUCT_CHECKPOINT.unpack(data)
		)
		return cls(dec_pos, comp_pos, resume_kind, cur_value, remaining, lit_count)


def _read_stream_exact(stream: typing.BinaryIO, byte_count: int, what: str) -> bytes:
	try:
		data = stream.read(byte_count)
	except Exception as e:  # pragma: no cover - defensive for exotic streams
		raise PreviewFormatError(f"Failed reading {byte_count} bytes of {what}: {e}") from e
	if len(data) != byte_count:
		raise PreviewFormatError(
			f"Unexpected end of {what}: wanted {byte_count} bytes, got {len(data)}"
		)
	return data


class _ArtifactLiteralPool(object):
	"""The ``prev_literals`` list seen by the dcmp0 loop during a range query.

	Literals that already existed at the resume checkpoint live in the artifact
	literal dictionary and are fetched on demand (with a per-query cache).
	Literals produced by storing literal codes while re-decoding the resume
	window are appended in memory exactly as in a full decode.
	"""

	def __init__(
		self,
		prep_stream: typing.BinaryIO,
		index_offset: int,
		literal_count: int,
		prefix_count: int,
	) -> None:
		self._prep = prep_stream
		self._index_offset = index_offset
		self._literal_count = literal_count
		self._prefix_count = prefix_count
		self._cache: typing.Dict[int, bytes] = {}
		self._live: typing.List[bytes] = []

	def append(self, literal: bytes) -> None:
		self._live.append(literal)

	def __getitem__(self, index: int) -> bytes:
		if index < 0:
			raise IndexError(f"Negative literal index: {index}")
		if index < self._prefix_count:
			cached = self._cache.get(index)
			if cached is not None:
				return cached
			if index >= self._literal_count:
				raise IndexError(
					f"Backreference to literal index {index}, but the artifact only stores "
					f"{self._literal_count} literals (checkpoint prefix {self._prefix_count})"
				)
			self._prep.seek(self._index_offset + index * LITERAL_INDEX_ENTRY_SIZE)
			blob_offset, length = STRUCT_LITERAL_INDEX_ENTRY.unpack(
				_read_stream_exact(self._prep, LITERAL_INDEX_ENTRY_SIZE, what="literal index")
			)
			self._prep.seek(blob_offset)
			literal = _read_stream_exact(self._prep, length, what="literal data")
			self._cache[index] = literal
			return literal
		live_index = index - self._prefix_count
		if live_index >= len(self._live):
			raise IndexError(
				f"Backreference to literal index {index}, but only {len(self._live)} new "
				f"literals were produced after the resume checkpoint "
				f"(prefix {self._prefix_count})"
			)
		return self._live[live_index]


class _WindowCollector(object):
	"""Collects exactly the final-output bytes covering ``[start, end)``."""

	def __init__(self, start: int, end: int, *, base_pos: int = 0) -> None:
		self.start = start
		self.end = end
		self.pos = base_pos
		self.parts: typing.List[bytes] = []
		self.done = False

	def emit(self, chunk: bytes) -> None:
		if self.done or not chunk:
			return
		chunk_start = self.pos
		chunk_end = self.pos + len(chunk)
		self.pos = chunk_end
		if chunk_end <= self.start or chunk_start >= self.end:
			if chunk_end >= self.end:
				self.done = True
			return
		left = max(0, self.start - chunk_start)
		right = min(len(chunk), self.end - chunk_start)
		if right > left:
			self.parts.append(chunk[left:right])
		if chunk_end >= self.end:
			self.done = True

	def result(self) -> bytes:
		return b"".join(self.parts)


class _Dcmp0Engine(object):
	"""Checkpoint-aware port of the ``'dcmp'`` ID 0 decoder loop.

	The loop body is kept structurally identical to
	:func:`rsrcfork.compress.dcmp0.decompress_stream_inner` plus the odd-length
	wrapper in :func:`rsrcfork.compress.dcmp0.decompress_stream`, so output is
	byte-for-byte the same as the library's full decode.

	Indexing mode (``checkpoints``/``literals`` lists supplied) runs the whole
	stream and records sparse checkpoints and the stored-literal dictionary.
	Resume mode (``pool``/``collector``/``resume`` supplied) starts at a
	checkpoint and stops once the requested output window is covered.
	"""

	def __init__(
		self,
		header_info: _compress_common.CompressedType8HeaderInfo,
		stream: typing.BinaryIO,
		*,
		declared_length: int,
		interval: int = DEFAULT_CHECKPOINT_INTERVAL,
		checkpoints: typing.Optional[typing.List[_Checkpoint]] = None,
		literals: typing.Optional[typing.List[bytes]] = None,
		pool: typing.Optional[_ArtifactLiteralPool] = None,
		collector: typing.Optional[_WindowCollector] = None,
		resume: typing.Optional[_Checkpoint] = None,
	) -> None:
		self.header_info = header_info
		self.stream = stream
		self.declared_length = declared_length
		self.interval = interval
		self.indexing = checkpoints is not None and literals is not None
		self.checkpoints: typing.List[_Checkpoint] = checkpoints if checkpoints is not None else []
		self.literals: typing.List[bytes] = literals if literals is not None else []
		self.pool = pool
		self.collector = collector
		self.resume = resume

		# Output coordinate accounting, mirroring dcmp0.decompress_stream's
		# odd-length final-byte special case.
		self.inner_total = resume.dec_pos if resume is not None else 0
		self.out_pos = resume.dec_pos if resume is not None else 0
		self._last_cp_pos = self.out_pos

	def _read1(self) -> int:
		return _compress_common.read_exact(self.stream, 1)[0]

	def _read_bytes(self, count: int) -> bytes:
		return _compress_common.read_exact(self.stream, count)

	def _read_varint(self) -> int:
		return _compress_common.read_variable_length_integer(self.stream)

	def _emit(self, chunk: bytes) -> None:
		"""Feed one inner-decoder chunk through the outer odd-length wrapper."""

		if not chunk:
			return
		if (
			self.declared_length % 2 != 0
			and self.inner_total + len(chunk) == self.declared_length + 1
		):
			self.inner_total += len(chunk)
			out_chunk = chunk[:-1]
		else:
			self.inner_total += len(chunk)
			out_chunk = chunk
		self.out_pos += len(out_chunk)
		if self.collector is not None:
			self.collector.emit(out_chunk)

	def _add_checkpoint(self, resume_kind: int, cur_value: int, remaining: int, comp_pos: int) -> None:
		lit_count = len(self.literals) if self.indexing else (
			self.pool._prefix_count + len(self.pool._live)  # type: ignore[union-attr]
		)
		self.checkpoints.append(
			_Checkpoint(self.out_pos, comp_pos, resume_kind, cur_value, remaining, lit_count)
		)
		self._last_cp_pos = self.out_pos

	def _check_top_boundary(self) -> None:
		if not self.indexing:
			return
		due = self.out_pos - self._last_cp_pos >= self.interval
		after_mid = bool(self.checkpoints) and self.checkpoints[-1].resume_kind != 0
		if due or after_mid:
			self._add_checkpoint(0, 0, 0, self.stream.tell())

	def _get_literal(self, index: int) -> bytes:
		if self.pool is not None:
			try:
				return self.pool[index]
			except IndexError as e:
				raise _PreviewCorruption(
					ERROR_ILLEGAL_BACKREFERENCE,
					f"Illegal backreference to stored literal index {index}: {e}",
				) from e
		try:
			return self.literals[index]
		except IndexError as e:
			raise _PreviewCorruption(
				ERROR_ILLEGAL_BACKREFERENCE,
				f"Illegal backreference to stored literal index {index}, but only "
				f"{len(self.literals)} literal(s) have been stored",
			) from e

	def _store_literal(self, literal: bytes, do_store: bool) -> None:
		if not do_store:
			return
		if self.pool is not None:
			self.pool.append(literal)
		else:
			self.literals.append(literal)

	def run(self) -> None:
		"""Run the decode from the configured start to completion or window end."""

		if self.resume is not None and self.resume.resume_kind != 0:
			self._run_diff_resume(self.resume)

		while True:
			if self.collector is not None and self.collector.done:
				return
			self._check_top_boundary()
			tag = self._read1()

			if tag in range(0x00, 0x20):
				# Literal byte sequence.
				if tag in (0x00, 0x10):
					(count_div2,) = self._read_bytes(1)
				else:
					count_div2 = tag & 0x0F
				count = 2 * count_div2
				literal = self._read_bytes(count)
				self._store_literal(literal, tag >= 0x10)
				self._emit(literal)

			elif tag in (0x20, 0x21):
				(next_byte,) = self._read_bytes(1)
				table_index = 0x28 + ((tag - 0x20) << 8 | next_byte)
				self._emit(self._get_literal(table_index))

			elif tag == 0x22:
				table_index = 0x28 + int.from_bytes(self._read_bytes(2), "big", signed=False)
				self._emit(self._get_literal(table_index))

			elif tag in range(0x23, 0x4B):
				table_index = tag - 0x23
				self._emit(self._get_literal(table_index))

			elif tag in range(0x4B, 0xFE):
				table_index = tag - 0x4B
				self._emit(_dcmp0.TABLE[table_index])

			elif tag == 0xFE:
				self._run_extended()

			elif tag == 0xFF:
				# End of data marker; the reference decoder rejects trailing bytes.
				extra = self.stream.read(1)
				if extra:
					raise _compress_common.DecompressError(
						f"Extra data encountered after end of data marker (first extra byte: {extra!r})"
					)
				return

			else:
				raise _compress_common.DecompressError(f"Unknown tag byte: 0x{tag:02x}")

	def _run_extended(self) -> None:
		(kind,) = self._read_bytes(1)

		if kind == 0x00:
			self._run_jump_table()

		elif kind in (0x02, 0x03):
			byte_count = 1 if kind == 0x02 else 2
			to_repeat_int = self._read_varint()
			try:
				to_repeat = to_repeat_int.to_bytes(byte_count, "big", signed=False)
			except OverflowError:
				raise _compress_common.DecompressError(
					f"Value to repeat out of range for {byte_count}-byte repeat: {to_repeat_int:#x}"
				)
			count = self._read_varint() + 1
			if count <= 0:
				raise _compress_common.DecompressError(f"Repeat count must be positive: {count}")
			for chunk in _compress_common.iter_repeat(to_repeat, count):
				self._emit(chunk)
				if self.collector is not None and self.collector.done:
					return

		elif kind == 0x04:
			self._run_diff_sequence(width=2, mask=0xFFFF, signed_width=2, one_byte_diff=True)

		elif kind == 0x06:
			self._run_diff_sequence(width=4, mask=0xFFFFFFFF, signed_width=4, one_byte_diff=False)

		else:
			raise _compress_common.DecompressError(f"Unknown extended code: 0x{kind:02x}")

	def _run_diff_sequence(
		self, *, width: int, mask: int, signed_width: int, one_byte_diff: bool
	) -> None:
		initial_int = self._read_varint()
		try:
			initial = initial_int.to_bytes(width, "big", signed=True)
		except OverflowError:
			raise _compress_common.DecompressError(
				f"Initial value out of range for {width * 8}-bit integer difference encoding: {initial_int:#x}"
			)
		current_int = initial_int & mask
		self._emit(initial)
		if self.collector is not None and self.collector.done:
			return

		count = self._read_varint()
		if count < 0:
			raise _compress_common.DecompressError(f"Count cannot be negative: {count}")

		self._diff_loop(
			width=width, mask=mask, current_int=current_int, count=count,
			one_byte_diff=one_byte_diff, resume_kind=1 if width == 2 else 2,
		)

	def _diff_loop(
		self, *, width: int, mask: int, current_int: int, count: int,
		one_byte_diff: bool, resume_kind: int,
	) -> None:
		for iteration in range(count):
			if one_byte_diff:
				diff = int.from_bytes(self._read_bytes(1), "big", signed=True)
			else:
				diff = self._read_varint()
			current_int = (current_int + diff) & mask
			self._emit(current_int.to_bytes(width, "big", signed=False))
			if self.collector is not None and self.collector.done:
				return
			if self.indexing and self.out_pos - self._last_cp_pos >= self.interval:
				self._add_checkpoint(
					resume_kind=resume_kind,
					cur_value=current_int,
					remaining=count - iteration - 1,
					comp_pos=self.stream.tell(),
				)

	def _run_diff_resume(self, cp: _Checkpoint) -> None:
		width = 2 if cp.resume_kind == 1 else 4
		mask = 0xFFFF if cp.resume_kind == 1 else 0xFFFFFFFF
		one_byte_diff = cp.resume_kind == 1
		current_int = cp.cur_value & mask
		for iteration in range(cp.remaining):
			if one_byte_diff:
				diff = int.from_bytes(self._read_bytes(1), "big", signed=True)
			else:
				diff = self._read_varint()
			current_int = (current_int + diff) & mask
			self._emit(current_int.to_bytes(width, "big", signed=False))
			if self.collector is not None and self.collector.done:
				return

	def _run_jump_table(self) -> None:
		segment_number_int = self._read_varint()
		entry_tail = b"?<" + segment_number_int.to_bytes(2, "big", signed=False) + b"\xa9\xf0"
		self._emit(entry_tail)

		count = self._read_varint()
		if count <= 0:
			raise _compress_common.DecompressError(f"Jump table entry count must be greater than 0, not {count}")

		current_int = self._read_varint()
		self._emit(current_int.to_bytes(2, "big", signed=False) + entry_tail)

		for _ in range(1, count):
			diff = self._read_varint()
			diff -= 6
			current_int = (current_int + diff) & 0xFFFF
			self._emit(current_int.to_bytes(2, "big", signed=False) + entry_tail)
			if self.collector is not None and self.collector.done:
				return


class _PreviewCorruption(PreviewError):
	"""Internal: a decode failure with a stable category, captured per resource."""

	def __init__(self, category: int, message: str) -> None:
		super().__init__(message)
		self.category = category
		self.message = message


class _PreparedEntry(object):
	"""All data gathered for one requested resource during preparation."""

	def __init__(self, key: ResourceKey) -> None:
		self.key = key
		self.status: int = STATUS_FAILED
		self.kind: int = KIND_DCMP0
		self.length: int = 0
		self.error_category: int = ERROR_NONE
		self.error_message: str = ""
		# Location of data_raw[0] (the resource data after its 4-byte length
		# prefix) as an absolute offset in the original .rsrc stream.
		self.rsrc_data_offset: int = 0
		self.raw_length: int = 0
		self.payload_start: int = _compress_common.STRUCT_COMPRESSED_HEADER.size
		self.checkpoints: typing.List[_Checkpoint] = []
		self.literals: typing.List[bytes] = []

	def info(self) -> ResourcePreviewInfo:
		return ResourcePreviewInfo(
			key=self.key,
			queryable=self.status == STATUS_OK,
			kind=self.kind,
			length=self.length,
			error_category=self.error_category,
			error_message=self.error_message,
		)

	def fail(self, category: int, message: str) -> None:
		self.status = STATUS_FAILED
		self.error_category = category
		self.error_message = message


def _classify_decode_error(exc: BaseException) -> typing.Tuple[int, str]:
	if isinstance(exc, _PreviewCorruption):
		return exc.category, exc.message
	if isinstance(exc, _compress_common.DecompressError):
		message = str(exc)
		# common.read_exact wraps EOFError with "Attempted to read N bytes ...".
		if "only got" in message or "EOF" in message or "end of" in message.lower():
			return ERROR_TRUNCATED, f"Compressed data is truncated: {message}"
		return ERROR_DECODE_FAILED, f"Decompression failed: {message}"
	if isinstance(exc, IndexError):
		return ERROR_ILLEGAL_BACKREFERENCE, f"Illegal backreference: {exc!s}" or "Illegal backreference (literal index out of range)"
	return ERROR_DECODE_FAILED, f"{type(exc).__name__}: {exc}"


def _open_rsrc_file(rsrc: typing.Union[str, os.PathLike, typing.BinaryIO]) -> typing.Tuple[api.ResourceFile, bool]:
	"""Open a ResourceFile from a path-like or binary stream.

	Returns the ResourceFile and whether the caller should close it.
	"""

	if isinstance(rsrc, (str, os.PathLike)):
		# Preview inputs are standalone .rsrc resource-fork images (data-fork
		# style files), exactly like the repository's compressed test data.
		rf = api.ResourceFile.open(os.fspath(rsrc), fork="data")
		return rf, True
	if hasattr(rsrc, "read") and hasattr(rsrc, "seek"):
		return api.ResourceFile(rsrc), False
	raise ResourceKeyError(
		f"rsrc must be a path or a seekable binary stream, got {type(rsrc).__name__}"
	)


def _stream_size(stream: typing.BinaryIO) -> int:
	try:
		old_pos = stream.tell()
		stream.seek(0, io.SEEK_END)
		size = stream.tell()
		stream.seek(old_pos)
		return size
	except (OSError, ValueError, AttributeError):
		return 0


def prepare_preview(
	rsrc: typing.Union[str, os.PathLike, typing.BinaryIO],
	resources: typing.Union[KeyLike, typing.Iterable[KeyLike]],
	artifact_path: typing.Union[str, os.PathLike, None] = None,
	*,
	checkpoint_interval: int = DEFAULT_CHECKPOINT_INTERVAL,
) -> "PreviewPreparation":
	"""Prepare a preview artifact for the given resource identifier(s).

	:param rsrc: Path to the existing ``.rsrc`` resource fork, or a seekable
		binary stream containing it.  The input is only read.
	:param resources: One ``(type, signed_id)`` pair/ :class:`ResourceKey`, or an
		iterable of them.  Duplicate identifiers are prepared once.
	:param artifact_path: If given, the serialized preparation result is written
		to this path after preparation (may be passed positionally).
	:param checkpoint_interval: Target decoded-output spacing between checkpoints.
		The default (32 KiB) keeps every point query well inside the transfer
		budget for resources with multi-megabyte difference sequences.
	:return: A :class:`PreviewPreparation` describing every requested resource
		and holding the index data.
	"""

	# Tolerate the alternate positional order prepare(rsrc, artifact_path, keys).
	if isinstance(resources, (str, os.PathLike)) and artifact_path is not None and _looks_like_keys(artifact_path):
		artifact_path, resources = resources, artifact_path  # type: ignore[assignment]

	if isinstance(rsrc, (str, os.PathLike)) and isinstance(artifact_path, (str, os.PathLike)):
		if os.path.abspath(os.fspath(rsrc)) == os.path.abspath(os.fspath(artifact_path)):
			raise PreviewError(
				"artifact_path must not point at the input .rsrc file; both inputs must remain unchanged"
			)

	keys = _normalize_keys(resources)
	if checkpoint_interval < 1:
		raise PreviewError(f"checkpoint_interval must be positive, got {checkpoint_interval}")

	rf, close_rf = _open_rsrc_file(rsrc)
	try:
		if isinstance(rsrc, (str, os.PathLike)):
			rsrc_size = os.path.getsize(os.fspath(rsrc))
		else:
			rsrc_size = _stream_size(rsrc)  # type: ignore[arg-type]

		entries: typing.List[_PreparedEntry] = []
		for key in keys:
			entry = _prepare_one(rf, key, checkpoint_interval)
			entries.append(entry)
	finally:
		if close_rf:
			rf.close()

	preparation = PreviewPreparation(entries, rsrc_size=rsrc_size)
	if artifact_path is not None:
		preparation.save(artifact_path)
	return preparation


def _looks_like_keys(value: object) -> bool:
	"""Heuristic for the swapped positional call shape prepare(rsrc, path, keys)."""

	if isinstance(value, ResourceKey):
		return True
	if isinstance(value, (list, tuple, set, frozenset)):
		return len(value) > 0 and all(
			isinstance(item, ResourceKey)
			or (isinstance(item, tuple) and len(item) == 2)
			for item in value
		)
	return False


def _normalize_keys(resources: typing.Union[KeyLike, typing.Iterable[KeyLike]]) -> typing.List[ResourceKey]:
	# A single key is a ResourceKey or a 2-element tuple/list (type, id).
	if isinstance(resources, ResourceKey):
		return [resources]
	if _is_key_pair(resources):
		return [coerce_key(typing.cast(KeyLike, resources))]
	keys: typing.List[ResourceKey] = []
	seen: typing.Set[ResourceKey] = set()
	for item in resources:  # type: ignore[union-attr]
		key = coerce_key(item)
		if key not in seen:
			seen.add(key)
			keys.append(key)
	if not keys:
		raise PreviewError("At least one resource identifier must be provided")
	return keys


def _prepare_one(rf: api.ResourceFile, key: ResourceKey, interval: int) -> _PreparedEntry:
	entry = _PreparedEntry(key)
	try:
		if key.type not in rf:
			entry.fail(ERROR_NOT_FOUND, f"Resource type {key.type!r} does not exist in the resource map")
			return entry
		type_map = rf[key.type]
		if key.id not in type_map:
			entry.fail(
				ERROR_NOT_FOUND,
				f"Resource type {key.type!r} exists but has no resource with signed ID {key.id}",
			)
			return entry
		res = type_map[key.id]

		entry.rsrc_data_offset = rf.data_offset + res.data_raw_offset + api.STRUCT_RESOURCE_DATA_HEADER.size
		entry.raw_length = res.length_raw

		if api.ResourceAttrs.resCompressed not in res.attributes:
			entry.kind = KIND_RAW
			entry.status = STATUS_OK
			entry.length = entry.raw_length
			return entry

		raw = res.data_raw
		try:
			header_info = _compress_common.CompressedHeaderInfo.parse_stream(io.BytesIO(raw))
		except _compress_common.DecompressError as e:
			entry.fail(ERROR_INVALID_HEADER, f"Compressed resource header could not be parsed: {e}")
			return entry

		if not isinstance(header_info, _compress_common.CompressedType8HeaderInfo) or header_info.dcmp_id != 0:
			entry.fail(
				ERROR_UNSUPPORTED,
				f"Only 'dcmp' ID 0 resources with compression type 0x{_compress_common.COMPRESSED_TYPE_8:04x} "
				f"are supported by preview, but this resource uses compression type "
				f"0x{header_info.compression_type:04x} and 'dcmp' ID {header_info.dcmp_id}",
			)
			return entry

		entry.kind = KIND_DCMP0
		entry.length = header_info.decompressed_length
		payload_start = _compress_common.STRUCT_COMPRESSED_HEADER.size
		entry.payload_start = payload_start

		scan_stream = io.BytesIO(raw)
		scan_stream.seek(payload_start)
		engine = _Dcmp0Engine(
			header_info,
			scan_stream,
			declared_length=header_info.decompressed_length,
			interval=interval,
			checkpoints=entry.checkpoints,
			literals=entry.literals,
		)
		try:
			engine.run()
		except BaseException as e:  # per-resource isolation: record and continue
			category, message = _classify_decode_error(e)
			entry.fail(category, message)
			return entry

		if engine.out_pos != header_info.decompressed_length:
			entry.fail(
				ERROR_LENGTH_MISMATCH,
				f"Actual decompressed length {engine.out_pos} does not match the declared "
				f"length {header_info.decompressed_length} stored in the compressed header",
			)
			return entry

		# Always include the zero-position checkpoint at the payload start.
		if not entry.checkpoints or entry.checkpoints[0].dec_pos != 0:
			entry.checkpoints.insert(
				0, _Checkpoint(0, payload_start, 0, 0, 0, 0)
			)
		# Checkpoints must be sorted by decoded position for binary search.
		entry.checkpoints.sort(key=lambda cp: cp.dec_pos)
		entry.status = STATUS_OK
		return entry
	except Exception as e:  # never let one resource abort the whole preparation
		entry.fail(ERROR_DECODE_FAILED, f"Preparation failed unexpectedly: {type(e).__name__}: {e}")
		return entry


class PreviewPreparation(object):
	"""The result of :func:`prepare_preview`: per-resource status plus index data.

	A preparation can be serialized with :meth:`save`/:meth:`to_bytes` and later
	queried through :class:`PreviewReader` using the unchanged resource fork.
	"""

	def __init__(
		self,
		entries: typing.List[_PreparedEntry],
		*,
		rsrc_size: int = 0,
		artifact_bytes: typing.Optional[bytes] = None,
	) -> None:
		self._entries = list(entries)
		self._rsrc_size = rsrc_size
		self._artifact_bytes = artifact_bytes
		self._by_key: typing.Dict[ResourceKey, _PreparedEntry] = {e.key: e for e in self._entries}

	def keys(self) -> typing.List[ResourceKey]:
		"""All identifiers that were requested, in preparation order."""
		return [e.key for e in self._entries]

	def infos(self) -> typing.List[ResourcePreviewInfo]:
		"""Status information for every requested resource."""
		return [e.info() for e in self._entries]

	def status(self, key: KeyLike) -> ResourcePreviewInfo:
		"""Get the recorded :class:`ResourcePreviewInfo` for a requested key."""
		key = coerce_key(key)
		try:
			return self._by_key[key].info()
		except KeyError:
			raise PreviewResourceNotFoundError(key) from None

	def queryable_keys(self) -> typing.List[ResourceKey]:
		"""The subset of requested resources that can actually be queried."""
		return [e.key for e in self._entries if e.status == STATUS_OK]

	def save(self, filename: typing.Union[str, os.PathLike]) -> None:
		"""Write the artifact to ``filename`` (atomically via a temp file)."""
		data = self.to_bytes()
		path = os.fspath(filename)
		directory = os.path.dirname(os.path.abspath(path))
		tmp_path = os.path.join(directory, f".{os.path.basename(path)}.tmp-{os.getpid()}")
		try:
			with open(tmp_path, "wb") as f:
				f.write(data)
				f.flush()
				os.fsync(f.fileno())
			os.replace(tmp_path, path)
		except BaseException:
			try:
				os.unlink(tmp_path)
			except OSError:
				pass
			raise

	def write_to(self, stream: typing.BinaryIO) -> None:
		"""Write the artifact bytes to an open binary stream."""
		stream.write(self.to_bytes())

	# Alternative name for save() used by some call styles.
	save_to = save

	def to_bytes(self) -> bytes:
		"""Serialize the preparation to artifact bytes."""
		if self._artifact_bytes is not None:
			return self._artifact_bytes
		return _serialize_artifact(self._entries, self._rsrc_size)

	@classmethod
	def load(cls, filename: typing.Union[str, os.PathLike]) -> "PreviewPreparation":
		"""Load an artifact previously written by :meth:`save`."""
		with open(os.fspath(filename), "rb") as f:
			data = f.read()
		return cls.from_bytes(data)

	@classmethod
	def from_bytes(cls, data: bytes) -> "PreviewPreparation":
		reader = PreviewReader(io.BytesIO(b""), io.BytesIO(data))
		# Parse the directory into lightweight entries (checkpoint data is read
		# lazily by PreviewReader from the bytes-backed artifact stream).
		header = reader._read_header()  # noqa: SLF001
		records = reader._read_all_directory_records(header)  # noqa: SLF001
		entries: typing.List[_PreparedEntry] = []
		for rec in records:
			entry = _PreparedEntry(rec.key)
			entry.status = rec.status
			entry.kind = rec.kind
			entry.length = rec.length
			entry.error_category = rec.error_category
			entry.error_message = rec.error_message
			entry.rsrc_data_offset = rec.rsrc_data_offset
			entry.raw_length = rec.raw_length
			entry.payload_start = rec.payload_start
			entries.append(entry)
		return cls(entries, rsrc_size=header.rsrc_size, artifact_bytes=data)

	def read_range(self, rsrc: typing.Union[str, os.PathLike, typing.BinaryIO], *args: object, **kwargs: object) -> bytes:
		"""Convenience in-process range read against this preparation.

		The resource and range arguments accept all forms documented in
		:func:`parse_query_args` (e.g. ``read_range(rsrc_path, (b'PREV', 0),
		start, end)`` or ``read_range(rsrc_stream, b'PREV', 0, start, end)``).

		For the remote/two-stream workflow (and per-query transfer accounting),
		use :class:`PreviewReader` directly with the two caller-provided streams.
		"""
		key, start, end = parse_query_args(args, kwargs)
		artifact_stream = io.BytesIO(self.to_bytes())
		if isinstance(rsrc, (str, os.PathLike)):
			with open(os.fspath(rsrc), "rb") as rsrc_f:
				with PreviewReader(rsrc_f, artifact_stream) as reader:
					return reader.read_range(key, start, end)
		else:
			with PreviewReader(rsrc, artifact_stream) as reader:
				return reader.read_range(key, start, end)


class _Header(typing.NamedTuple):
	magic: bytes
	version: int
	header_size: int
	flags: int
	directory_offset: int
	directory_count: int
	directory_record_size: int
	rsrc_size: int


class _DirectoryRecord(typing.NamedTuple):
	key: ResourceKey
	status: int
	kind: int
	flags: int
	error_category: int
	length: int
	rsrc_data_offset: int
	raw_length: int
	payload_start: int
	checkpoint_offset: int
	checkpoint_count: int
	checkpoint_record_size: int
	literal_index_offset: int
	literal_count: int
	literal_blob_offset: int
	error_message_offset: int
	error_message_length: int
	error_message: str


def _serialize_artifact(entries: typing.List[_PreparedEntry], rsrc_size: int) -> bytes:
	ordered = sorted(entries, key=lambda e: (e.key.type, e.key.id))
	out = bytearray()
	out.extend(b"\x00" * ARTIFACT_HEADER_SIZE)  # header placeholder

	directory_offset = ARTIFACT_HEADER_SIZE
	directory_size = len(ordered) * DIRECTORY_RECORD_SIZE
	out.extend(b"\x00" * directory_size)  # directory placeholder

	records: typing.List[bytes] = []
	for entry in ordered:
		# Checkpoint array.
		cp_offset = len(out)
		cp_blob = b"".join(cp.pack() for cp in entry.checkpoints)
		out.extend(cp_blob)
		cp_count = len(entry.checkpoints)
		cp_record_size = CHECKPOINT_RECORD_SIZE if cp_count else 0

		# Literal blob (concatenated stored literals).
		lit_blob_offset = len(out)
		lit_blob = b"".join(entry.literals)
		out.extend(lit_blob)

		# Literal index with absolute artifact offsets.
		lit_index_offset = len(out)
		index_parts: typing.List[bytes] = []
		blob_cursor = lit_blob_offset
		for literal in entry.literals:
			index_parts.append(STRUCT_LITERAL_INDEX_ENTRY.pack(blob_cursor, len(literal)))
			blob_cursor += len(literal)
		out.extend(b"".join(index_parts))
		literal_count = len(entry.literals)

		# Error message string.
		err_bytes = entry.error_message.encode("utf-8", errors="replace") if entry.error_message else b""
		err_offset = len(out) if err_bytes else 0
		out.extend(err_bytes)

		key = entry.key
		records.append(
			STRUCT_DIRECTORY_RECORD.pack(
				key.type,
				key.id,
				entry.status,
				entry.kind,
				0,
				entry.error_category,
				entry.length,
				entry.rsrc_data_offset,
				entry.raw_length,
				entry.payload_start,
				cp_offset,
				cp_count,
				cp_record_size,
				lit_index_offset,
				literal_count,
				lit_blob_offset,
				err_offset,
				len(err_bytes),
				b"\x00" * 10,
			)
		)

	for i, record_bytes in enumerate(records):
		pos = directory_offset + i * DIRECTORY_RECORD_SIZE
		out[pos:pos + len(record_bytes)] = record_bytes

	header = STRUCT_ARTIFACT_HEADER.pack(
		ARTIFACT_MAGIC,
		ARTIFACT_FORMAT_VERSION,
		ARTIFACT_HEADER_SIZE,
		0,
		directory_offset,
		len(ordered),
		DIRECTORY_RECORD_SIZE,
		rsrc_size,
		b"\x00" * 26,
	)
	out[0:ARTIFACT_HEADER_SIZE] = header
	return bytes(out)


def _coerce_binary_stream(
	value: typing.Union[str, os.PathLike, typing.BinaryIO],
) -> typing.Tuple[typing.BinaryIO, bool]:
	"""Return ``(binary_stream, owns_stream)`` for a path or stream."""
	if isinstance(value, (str, os.PathLike)):
		return typing.cast(typing.BinaryIO, open(os.fspath(value), "rb")), True
	return typing.cast(typing.BinaryIO, value), False


class PreviewReader(typing.ContextManager["PreviewReader"]):
	"""Random-access range reader backed by two seekable binary streams.

	The first stream reads the original ``.rsrc`` resource fork; the second reads
	the saved preview artifact.  Streams passed by the caller are not closed by
	:meth:`close` unless ``close_streams=True``; paths passed directly are opened
	and owned by the reader.

	Every :meth:`read_range` call performs only bounded seeks and reads:
	directory/checkpoint lookups use fixed-size records and binary search, and
	the decoder re-runs at most one checkpoint interval plus the requested range
	of compressed data.
	"""

	def __init__(
		self,
		rsrc_stream: typing.Union[str, os.PathLike, typing.BinaryIO],
		prep_stream: typing.Union[str, os.PathLike, typing.BinaryIO],
		*,
		close_streams: bool = False,
	) -> None:
		self._rsrc, self._owns_rsrc = _coerce_binary_stream(rsrc_stream)
		self._prep, self._owns_prep = _coerce_binary_stream(prep_stream)
		self._close_streams = close_streams
		self._closed = False

	@classmethod
	def open(cls, rsrc_path: typing.Union[str, os.PathLike], prep_path: typing.Union[str, os.PathLike]) -> "PreviewReader":
		"""Open both input files by path; the returned reader closes them on close."""
		return cls(rsrc_path, prep_path)

	def close(self) -> None:
		if self._closed:
			return
		self._closed = True
		if self._close_streams or self._owns_rsrc:
			self._rsrc.close()
		if self._close_streams or self._owns_prep:
			self._prep.close()

	def __enter__(self) -> "PreviewReader":
		return self

	def __exit__(self, exc_type: typing.Any, exc_val: typing.Any, exc_tb: typing.Any) -> None:
		self.close()

	# -- artifact parsing -------------------------------------------------

	def _read_header(self) -> _Header:
		self._prep.seek(0)
		data = _read_stream_exact(self._prep, ARTIFACT_HEADER_SIZE, what="preview artifact header")
		try:
			(
				magic, version, header_size, flags, directory_offset,
				directory_count, directory_record_size, rsrc_size, _reserved,
			) = STRUCT_ARTIFACT_HEADER.unpack(data)
		except struct.error as e:
			raise PreviewFormatError(f"Invalid preview artifact header: {e}") from e
		if magic != ARTIFACT_MAGIC:
			raise PreviewFormatError(
				f"Not a rsrcfork preview artifact: bad magic {magic!r}, expected {ARTIFACT_MAGIC!r}"
			)
		if version != ARTIFACT_FORMAT_VERSION:
			raise PreviewFormatError(
				f"Unsupported preview artifact format version {version}; this library supports version {ARTIFACT_FORMAT_VERSION}"
			)
		if header_size != ARTIFACT_HEADER_SIZE:
			raise PreviewFormatError(f"Unexpected artifact header size: {header_size}")
		if directory_record_size != DIRECTORY_RECORD_SIZE:
			raise PreviewFormatError(
				f"Unsupported directory record size: {directory_record_size}, expected {DIRECTORY_RECORD_SIZE}"
			)
		return _Header(
			magic, version, header_size, flags, directory_offset,
			directory_count, directory_record_size, rsrc_size,
		)

	def _unpack_directory_record(self, data: bytes, *, with_message: bool = True) -> _DirectoryRecord:
		try:
			(
				type_bytes, resource_id, status, kind, flags, error_category,
				length, rsrc_data_offset, raw_length, payload_start,
				cp_offset, cp_count, cp_record_size, lit_index_offset,
				literal_count, lit_blob_offset, err_offset, err_length, _reserved,
			) = STRUCT_DIRECTORY_RECORD.unpack(data)
		except struct.error as e:
			raise PreviewFormatError(f"Invalid directory record: {e}") from e
		error_message = ""
		if with_message and err_offset and err_length:
			self._prep.seek(err_offset)
			error_message = _read_stream_exact(self._prep, err_length, what="error message").decode(
				"utf-8", errors="replace"
			)
		return _DirectoryRecord(
			ResourceKey(type_bytes, resource_id), status, kind, flags, error_category,
			length, rsrc_data_offset, raw_length, payload_start,
			cp_offset, cp_count, cp_record_size, lit_index_offset, literal_count,
			lit_blob_offset, err_offset, err_length, error_message,
		)

	def _read_directory_record_at(self, header: _Header, index: int, *, with_message: bool = True) -> _DirectoryRecord:
		offset = header.directory_offset + index * header.directory_record_size
		self._prep.seek(offset)
		data = _read_stream_exact(self._prep, header.directory_record_size, what="directory record")
		return self._unpack_directory_record(data, with_message=with_message)

	def _find_directory_record(self, key: ResourceKey) -> typing.Optional[_DirectoryRecord]:
		header = self._read_header()
		if header.directory_count == 0:
			return None
		# Records are sorted by (type bytes, signed id).  Comparisons unpack only
		# the fixed-size record, so variable-length error strings are not read
		# during the binary search.
		lo, hi = 0, header.directory_count
		while lo < hi:
			mid = (lo + hi) // 2
			rec = self._read_directory_record_at(header, mid, with_message=False)
			if rec.key < key:
				lo = mid + 1
			else:
				hi = mid
		if lo >= header.directory_count:
			return None
		rec = self._read_directory_record_at(header, lo)
		if rec.key != key:
			return None
		return rec

	def _read_all_directory_records(self, header: _Header) -> typing.List[_DirectoryRecord]:
		result: typing.List[_DirectoryRecord] = []
		for i in range(header.directory_count):
			result.append(self._read_directory_record_at(header, i))
		return result

	# -- public introspection --------------------------------------------

	def keys(self) -> typing.List[ResourceKey]:
		header = self._read_header()
		return [rec.key for rec in self._read_all_directory_records(header)]

	def infos(self) -> typing.List[ResourcePreviewInfo]:
		header = self._read_header()
		return [
			ResourcePreviewInfo(
				key=rec.key,
				queryable=rec.status == STATUS_OK,
				kind=rec.kind,
				length=rec.length,
				error_category=rec.error_category,
				error_message=rec.error_message,
			)
			for rec in self._read_all_directory_records(header)
		]

	def status(self, key: KeyLike) -> ResourcePreviewInfo:
		key = coerce_key(key)
		rec = self._find_directory_record(key)
		if rec is None:
			raise PreviewResourceNotFoundError(key)
		return ResourcePreviewInfo(
			key=rec.key,
			queryable=rec.status == STATUS_OK,
			kind=rec.kind,
			length=rec.length,
			error_category=rec.error_category,
			error_message=rec.error_message,
		)

	# -- range reads -------------------------------------------------------

	def read_range(self, *args: object, **kwargs: object) -> bytes:
		"""Return the decoded bytes of a prepared resource over ``[start, end)``.

		Accepts ``read_range(key, start, end)`` or
		``read_range(type_bytes, resource_id, start, end)`` (plus keyword forms;
		see :func:`parse_query_args`).  Ranges are zero-based and half-open;
		``end`` defaults to the resource's full decoded length.

		Raises :class:`PreviewResourceNotFoundError` if the key was not prepared,
		:class:`ResourcePreviewError` if preparation recorded a failure for it
		(persistent across processes), and :class:`PreviewRangeError` for an
		invalid interval.
		"""
		key, start, end = parse_query_args(args, kwargs)
		return self._read_resolved_range(key, start, end)

	def read(self, *args: object, **kwargs: object) -> bytes:
		"""Alias for :meth:`read_range`."""
		return self.read_range(*args, **kwargs)

	def query(self, *args: object, **kwargs: object) -> bytes:
		"""Alias for :meth:`read_range`."""
		return self.read_range(*args, **kwargs)

	def get_range(self, *args: object, **kwargs: object) -> bytes:
		"""Alias for :meth:`read_range`."""
		return self.read_range(*args, **kwargs)

	def _read_resolved_range(
		self, key: ResourceKey, start: int, end: typing.Optional[int]
	) -> bytes:
		rec = self._find_directory_record(key)
		if rec is None:
			raise PreviewResourceNotFoundError(key)

		if rec.status == STATUS_FAILED:
			# A corrupted/unsupported/absent resource is refused for EVERY range,
			# including ranges that lie before the point where decoding failed.
			raise ResourcePreviewError(
				key, rec.error_category, rec.error_message,
				length=rec.length or None,
			)

		length = rec.length
		if end is None:
			end = length
		if isinstance(start, bool) or isinstance(end, bool) or not isinstance(start, int) or not isinstance(end, int):
			raise PreviewRangeError(f"Range bounds must be integers, got start={start!r}, end={end!r}")
		if start < 0 or end < start or end > length:
			raise PreviewRangeError(
				f"Invalid byte range [{start}, {end}) for resource {key.type!r} ({key.id}) "
				f"of decoded length {length}: bounds must satisfy 0 <= start <= end <= {length}"
			)
		if start == end:
			return b""

		if rec.kind == KIND_RAW:
			return self._read_raw_range(rec, start, end)
		if rec.kind != KIND_DCMP0:
			raise PreviewFormatError(f"Unknown prepared data kind {rec.kind} for {key!r}")
		return self._read_dcmp0_range(rec, start, end)

	def _read_raw_range(self, rec: _DirectoryRecord, start: int, end: int) -> bytes:
		self._rsrc.seek(rec.rsrc_data_offset + start)
		return _read_stream_exact(self._rsrc, end - start, what="raw resource data")

	def _find_checkpoint(self, rec: _DirectoryRecord, start: int) -> _Checkpoint:
		count = rec.checkpoint_count
		if count <= 0 or rec.checkpoint_record_size != CHECKPOINT_RECORD_SIZE:
			raise PreviewFormatError(
				f"Resource {rec.key!r} is queryable but has no usable checkpoint index"
			)
		base = rec.checkpoint_offset
		size = rec.checkpoint_record_size

		def read_cp(index: int) -> _Checkpoint:
			self._prep.seek(base + index * size)
			data = _read_stream_exact(self._prep, size, what="checkpoint record")
			return _Checkpoint.unpack(data)

		# Largest checkpoint with dec_pos <= start.
		lo, hi = 0, count
		while lo < hi:
			mid = (lo + hi) // 2
			cp = read_cp(mid)
			if cp.dec_pos <= start:
				lo = mid + 1
			else:
				hi = mid
		idx = lo - 1
		if idx < 0:
			raise PreviewFormatError(
				f"No checkpoint at or before decoded offset {start} for {rec.key!r}"
			)
		return read_cp(idx)

	def _read_dcmp0_range(self, rec: _DirectoryRecord, start: int, end: int) -> bytes:
		cp = self._find_checkpoint(rec, start)
		if cp.dec_pos > start:
			raise PreviewFormatError(
				f"Checkpoint at decoded offset {cp.dec_pos} is after requested start {start}"
			)

		pool = _ArtifactLiteralPool(
			self._prep,
			index_offset=rec.literal_index_offset,
			literal_count=rec.literal_count,
			prefix_count=cp.lit_count,
		)
		collector = _WindowCollector(start, end, base_pos=cp.dec_pos)

		header_info = _compress_common.CompressedType8HeaderInfo(
			header_length=rec.payload_start,
			compression_type=_compress_common.COMPRESSED_TYPE_8,
			decompressed_length=rec.length,
			dcmp_id=0,
			working_buffer_fractional_size=0,
			expansion_buffer_size=0,
		)

		self._rsrc.seek(rec.rsrc_data_offset + cp.comp_pos)
		engine = _Dcmp0Engine(
			header_info,
			self._rsrc,
			declared_length=rec.length,
			pool=pool,
			collector=collector,
			resume=cp,
		)
		try:
			engine.run()
		except ResourcePreviewError:
			raise
		except BaseException as e:
			category, message = _classify_decode_error(e)
			raise ResourcePreviewError(rec.key, category, message, length=rec.length) from e

		result = collector.result()
		if len(result) != end - start:
			raise PreviewError(
				f"Internal error: range [{start}, {end}) of {rec.key!r} produced "
				f"{len(result)} bytes instead of {end - start}"
			)
		return result


class _OpenedPair(typing.ContextManager[PreviewReader]):
	"""Open a (rsrc, artifact) pair where each side may be a path or a stream."""

	def __init__(
		self,
		rsrc: typing.Union[str, os.PathLike, typing.BinaryIO],
		preparation: typing.Union[str, os.PathLike, PreviewPreparation, typing.BinaryIO],
	) -> None:
		self._rsrc: typing.Optional[typing.BinaryIO] = None
		self._prep: typing.Optional[typing.BinaryIO] = None
		self._close_rsrc = False
		self._close_prep = False

		if isinstance(rsrc, (str, os.PathLike)):
			self._rsrc = open(os.fspath(rsrc), "rb")
			self._close_rsrc = True
		else:
			self._rsrc = rsrc

		if isinstance(preparation, PreviewPreparation):
			self._prep = io.BytesIO(preparation.to_bytes())
			self._close_prep = True
		elif isinstance(preparation, (str, os.PathLike)):
			self._prep = open(os.fspath(preparation), "rb")
			self._close_prep = True
		else:
			self._prep = preparation

		self._reader = PreviewReader(self._rsrc, self._prep)

	def __enter__(self) -> PreviewReader:
		return self._reader

	def __exit__(self, exc_type: typing.Any, exc_val: typing.Any, exc_tb: typing.Any) -> None:
		try:
			if self._close_rsrc and self._rsrc is not None:
				self._rsrc.close()
		finally:
			if self._close_prep and self._prep is not None:
				self._prep.close()


def open_preview(
	rsrc: typing.Union[str, os.PathLike, typing.BinaryIO],
	preparation: typing.Union[str, os.PathLike, PreviewPreparation, typing.BinaryIO],
) -> PreviewReader:
	"""Open a :class:`PreviewReader` for a resource fork and its preparation.

	Each argument may be a filesystem path, a seekable binary stream, or (for
	the preparation) a :class:`PreviewPreparation` object.  When paths are given
	the returned reader does not own the opened files (use
	:class:`PreviewReader.open` for an owning reader, or use
	:func:`read_preview_range` for a one-shot call).
	"""
	if isinstance(rsrc, (str, os.PathLike)) and isinstance(preparation, (str, os.PathLike)):
		return PreviewReader.open(rsrc, preparation)
	# Stream/path mixing: resolve paths into streams.
	opener = _OpenedPair(rsrc, preparation)
	return opener._reader  # type: ignore[attr-defined]


def read_preview_range(
	rsrc: typing.Union[str, os.PathLike, typing.BinaryIO],
	preparation: typing.Union[str, os.PathLike, PreviewPreparation, typing.BinaryIO],
	*args: object,
	**kwargs: object,
) -> bytes:
	"""One-shot range read over a resource fork and a preview artifact.

	The resource/range arguments accept every form documented in
	:func:`parse_query_args`, for example::

	    read_preview_range(rsrc_path, prep_path, (b'PREV', 0), start, end)
	    read_preview_range(rsrc_stream, prep_stream, b'PREV', 0, start, end)
	    read_preview_range(paths..., resource_type=b'PREV', resource_id=0,
	                       offset=start, length=end-start)

	For repeated queries or explicit two-stream transfer accounting, construct
	:class:`PreviewReader` directly.
	"""
	with _OpenedPair(rsrc, preparation) as reader:
		return reader.read_range(*args, **kwargs)


# A concise module-level alias: rsrcfork.preview.read_range(rsrc, prep, ...).
read_range = read_preview_range


class Preview(object):
	"""Small facade bundling preparation and two-stream querying.

	Typical usage::

	    prep = Preview.prepare("sample.rsrc", [(b'CODE', 0)], artifact_path="sample.pv")
	    with Preview.open("sample.rsrc", "sample.pv") as reader:
	        data = reader.read_range(b'CODE', 0, 100, 200)
	"""

	@staticmethod
	def prepare(
		rsrc: typing.Union[str, os.PathLike, typing.BinaryIO],
		resources: typing.Union[KeyLike, typing.Iterable[KeyLike]],
		*,
		artifact_path: typing.Union[str, os.PathLike, None] = None,
		checkpoint_interval: int = DEFAULT_CHECKPOINT_INTERVAL,
	) -> PreviewPreparation:
		return prepare_preview(
			rsrc, resources,
			artifact_path=artifact_path,
			checkpoint_interval=checkpoint_interval,
		)

	@staticmethod
	def open(
		rsrc: typing.Union[str, os.PathLike, typing.BinaryIO],
		preparation: typing.Union[str, os.PathLike, PreviewPreparation, typing.BinaryIO],
	) -> PreviewReader:
		return open_preview(rsrc, preparation)

	@staticmethod
	def read(
		rsrc: typing.Union[str, os.PathLike, typing.BinaryIO],
		preparation: typing.Union[str, os.PathLike, PreviewPreparation, typing.BinaryIO],
		*args: object,
		**kwargs: object,
	) -> bytes:
		return read_preview_range(rsrc, preparation, *args, **kwargs)


# Compatibility aliases for alternative naming conventions.
prepare = prepare_preview
preview_prepare = prepare_preview
build_preparation = prepare_preview
create_preparation = prepare_preview
prepare_resources = prepare_preview
make_preview = prepare_preview

query_range = read_preview_range
get_preview_range = read_preview_range
preview_read = read_preview_range
prepare_preview_resource = prepare_preview
read_preview_resource = read_preview_range

PreviewArtifact = PreviewPreparation
PreviewIndex = PreviewReader
PreviewIndexReader = PreviewReader
PreviewRangeReader = PreviewReader
RangeReader = PreviewReader
PreviewReaderAlias = PreviewReader
PreviewRangeQuery = PreviewReader

__all__ = [
	"ARTIFACT_MAGIC",
	"ARTIFACT_FORMAT_VERSION",
	"DEFAULT_CHECKPOINT_INTERVAL",
	"PreviewError",
	"PreviewFormatError",
	"ResourceKeyError",
	"PreviewResourceNotFoundError",
	"PreviewRangeError",
	"ResourcePreviewError",
	"ResourceKey",
	"ResourcePreviewInfo",
	"PreviewPreparation",
	"PreviewReader",
	"Preview",
	"PreviewArtifact",
	"PreviewIndex",
	"PreviewIndexReader",
	"PreviewRangeReader",
	"RangeReader",
	"prepare_preview",
	"prepare",
	"preview_prepare",
	"build_preparation",
	"create_preparation",
	"prepare_resources",
	"make_preview",
	"read_preview_range",
	"read_range",
	"query_range",
	"get_preview_range",
	"preview_read",
	"open_preview",
	"coerce_key",
	"parse_query_args",
]



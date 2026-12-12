# `rsrcfork`

A pure Python, cross-platform library/tool for reading Macintosh resource data,
as stored in resource forks and `.rsrc` files.

Resource forks were an important part of the Classic Mac OS,
where they provided a standard way to store structured file data, metadata and application resources.
This usage continued into Mac OS X (now called macOS) for backward compatibility,
but over time resource forks became less commonly used in favor of simple data fork-only formats, application bundles, and extended attributes.

As of OS X 10.8 and the deprecation of the Carbon API,
macOS no longer provides any officially supported APIs for using and manipulating resource data.
Despite this, parts of macOS still support and use resource forks,
for example to store custom file and folder icons set by the user.

## Features

* Pure Python, cross-platform - no native Mac APIs are used.
* Provides both a Python API and a command-line tool.
* Resource data can be read from either the resource fork or the data fork.

  * On Mac systems, the correct fork is selected automatically when reading a file.
    This allows reading both regular resource forks and resource data stored in data forks (as with `.rsrc` and similar files).
  * On non-Mac systems, resource forks are not available, so the data fork is always used.

* Compressed resources (supported by System 7 through Mac OS 9) are automatically decompressed.

  * Only the standard System 7.0 resource compression methods are supported.
    Resources that use non-standard decompressors cannot be decompressed.

* Object `repr`s are REPL-friendly:
  all relevant information is displayed,
  and long data is truncated to avoid filling up the screen by accident.

## Requirements

Python 3.6 or later.
No other libraries are required.

## Installation

`rsrcfork` is available [on PyPI](https://pypi.org/project/rsrcfork/) and can be installed using `pip`: 

```sh
$ python3 -m pip install rsrcfork
```

Alternatively you can download the source code manually,
and run this command in the source code directory to install it:

```sh
$ python3 -m pip install .
```

## Examples

### Simple example

```python-repl
>>> import rsrcfork
>>> rf = rsrcfork.open("/Users/Shared/Test.textClipping")
>>> rf
<rsrcfork.ResourceFile at 0x1046e6048, attributes ResourceFileAttrs.0, containing 4 resource types: [b'utxt', b'utf8', b'TEXT', b'drag']>
>>> rf[b"TEXT"]
<Resource map for type b'TEXT', containing one resource: <Resource type b'TEXT', id 256, name None, attributes ResourceAttrs.0, data b'Here is some text'>>
```

### Automatic selection of data/resource fork

```python-repl
>>> import rsrcfork
>>> datarf = rsrcfork.open("/System/Library/Fonts/Monaco.dfont") # Resources in data fork
>>> datarf._stream
<_io.BufferedReader name='/System/Library/Fonts/Monaco.dfont'>
>>> resourcerf = rsrcfork.open("/Users/Shared/Test.textClipping") # Resources in resource fork
>>> resourcerf._stream
<_io.BufferedReader name='/Users/Shared/Test.textClipping/..namedfork/rsrc'>
```

### Recovering resource groups from several backups

`rsrcfork.recover` builds a new resource file from one or more backup `.rsrc` files.
The caller specifies named groups of resources (for example an image and its color table)
that must come from the same backup, and the backups are tried in priority order.
Each group is taken from the highest-priority backup that contains a complete, readable copy
of all of the group's members; different groups may come from different backups.
Groups that cannot be recovered from any backup are omitted, while all other groups are
still written.

```python-repl
>>> import rsrcfork
>>> result = rsrcfork.recover(
...     ["Backup 1.rsrc", "Backup 2.rsrc"],
...     {"image": [("PICT", 128), ("clut", 128)]},
...     "Recovered.rsrc",
... )
>>> result
<RecoveryResult output 'Recovered.rsrc', 1/1 groups recovered, 0 errors>
>>> result.group("image").backup
'Backup 1.rsrc'
```

The output file is a standard, uncompressed resource file that can be opened independently of
all backups. Resource names and attributes are preserved (except for the compression flag,
because the recovered data is stored uncompressed).

If a compressed resource in a backup has a truncated header, truncated data, or a decompressed
length that does not match the declared length, that group is not used from that backup.
The failure is reported in the result (including the backup, group, resource type/ID, and a
specific reason) and the next backup is tried. Decode errors remain in the result even when a
later backup succeeds.

```python-repl
>>> result.errors[0]
<RecoveryFailure backup 'Backup 1.rsrc' (index 0), group 'image', resource b'PICT' (128), compressed_header: truncated compressed resource header: resource contains only 10 bytes, but the header requires 18 bytes>
```

### Preview preparation and byte-range reads

`rsrcfork.preview` adds a two-stage workflow for previewing large compressed resources without
decompressing the whole resource for every small range request.

1. **Prepare** a compact *preview artifact* from an existing `.rsrc` file and the resource
   identifiers to preview (four-byte type and signed ID). Preparation fully decodes each
   requested `'dcmp'` ID 0 resource once to validate it and writes a sparse checkpoint index,
   the stored-literal dictionary used by backreferences, and a per-resource status directory.
   The artifact is typically only a few kilobytes even for multi-megabyte resources.
2. **Query** arbitrary zero-based, half-open decoded byte ranges `[start, end)` from a new
   Python process, passing the unchanged resource fork and the artifact as two seekable binary
   streams (for example over a remote/object store). The reader binary-searches the checkpoint
   nearest before the requested offset and re-decodes at most one checkpoint interval plus
   the requested window, so a small point query transfers a bounded number of bytes from the
   two streams regardless of the total decoded size.

```python
import rsrcfork
from rsrcfork import preview

# Preparation (local batch step); the artifact can be saved and distributed.
prep = preview.prepare_preview(
    "Finder.rsrc",
    [(b"CODE", 0)],
    artifact_path="finder-code0.preview.rsrc",
)
prep.status((b"CODE", 0))      # ResourcePreviewInfo(key=ResourceKey('CODE', 0), queryable=True, ...)

# Later, in another process, with the two inputs as seekable binary streams:
with open("Finder.rsrc", "rb") as rsrc_f, open("finder-code0.preview.rsrc", "rb") as prep_f:
    reader = preview.PreviewReader(rsrc_f, prep_f)
    last_32 = reader.read_range(b"CODE", 0, 17904 - 32, 17904)
```

The returned bytes are identical to slicing the complete correct decompression
(`resource.data[start:end]`). Ranges may be split at any byte position. Out-of-range intervals
and unknown identifiers raise `PreviewRangeError` / `PreviewResourceNotFoundError`.

If preparation finds truncated compressed data, an illegal backreference, or a decompressed
length mismatch, that resource is recorded as failed with its type/ID and a specific category
and message. The failure is stored in the artifact: any later process opening it refuses
**every** range of that resource (even ranges before the corruption), while other resources in
the same artifact stay queryable, including after an error in the same process.

The same workflow is available from the command line:

```sh
$ rsrcfork preview prepare Finder.rsrc --key CODE:0 -o finder-code0.preview.rsrc
  'CODE' (0): queryable (dcmp0, 17904 decoded bytes)
$ rsrcfork preview read-range Finder.rsrc finder-code0.preview.rsrc --key CODE:0 \
    --start 17872 --end 17904 --format hex
08ec3f3c00c2a9f008fa3f3c00c2a9f009083f3c00c2a9f009163f3c00c2a9f0
```

The repository includes `scripts/preview_acceptance.py`, which builds a small-directory
resource fork with a ~6 MiB compressed / ~12 MiB decoded `'dcmp'` ID 0 resource (a multi-MiB
varying-difference sequence followed by backreferences to earlier literals) and a
tail-corrupted sibling, and verifies in fresh processes that every ≤ 4 KiB probe (including
the middle/late sequence and the backreference boundary) matches the full decode and reads at
most 256 KiB from the two counting streams, with an artifact under 8 MiB.

### Revision workspaces

`rsrcfork.workspace` adds a local, versioned editing workspace for resource files.
A workspace is initialized from one valid (uncompressed) `.rsrc` file and then
becomes self-contained: the source can be moved or deleted, and every later
process only needs the workspace directory.

```python
import io
import rsrcfork
from rsrcfork import workspace

ws = workspace.create_workspace("Archive.ws", "Archive.rsrc")
# "Archive.rsrc" may now be moved away; reopen the workspace in any process:
ws = workspace.open_workspace("Archive.ws")

with ws.transaction() as txn:
    txn.set((b"STR ", 128), b"new contents", name=b"Edited")
    txn.add((b"STR ", 200), b"a new resource")
    txn.delete((b"STR ", 130))
# The transaction is committed atomically on exit; all other resources keep
# their data, names and attributes. Readers never see a half-applied commit.

ws.snapshot("before-cleanup")          # retain the current committed state
ws.commit(set={(b"STR ", 128): b"later edit"})
ws.export(open("current.rsrc", "wb"))  # a standard .rsrc, readable by any reader
ws.export_snapshot("before-cleanup", open("old.rsrc", "wb"))

ws = workspace.open_workspace("Archive.ws")   # e.g. in another process
print(ws.list_snapshots())             # ["before-cleanup"]
ws.release_snapshot("before-cleanup")
ws.compact()                           # reclaim disk space
```

Resource values are uncompressed bytes plus an optional name and one-byte
attribute set; resources are identified by a four-byte type and a signed 16-bit
ID. Every legal transaction is checked against the resource file format's size
limits before it is committed, so an accepted transaction can always be
exported as a normal `.rsrc` file.

Transactions from different processes are serialized by an exclusive lock and
take effect in one well-defined order. Snapshots are named, survive reopening,
and can be released when no longer needed. Exports fix the selected version
when they start and stream from immutable, content-addressed data, releasing
the writer lock immediately; a slow destination never blocks other processes'
commits or compaction, and a lease protects the exported data until the export
finishes. All persistent metadata is published by atomic file replacement, so a
process killed mid-write leaves either the previous or the new committed state,
never a corrupted one.

### Command-line interface

```sh
$ rsrcfork list /Users/Shared/Test.textClipping
4 resource types:
'TEXT': 1 resources:
(256): 17 bytes

'drag': 1 resources:
(128): 64 bytes

'utf8': 1 resources:
(256): 17 bytes

'utxt': 1 resources:
(256): 34 bytes

$ rsrcfork read /Users/Shared/Test.textClipping "'TEXT' (256)"
Resource 'TEXT' (256): 17 bytes:
00000000  48 65 72 65 20 69 73 20  73 6f 6d 65 20 74 65 78  |Here is some tex|
00000010  74                                                |t|
00000011
```

## Limitations

This library only understands the resource file's general structure,
i. e. the type codes, IDs, attributes, and data of the resources stored in the file.
The data of individual resources is provided in raw bytes form and is not processed further -
the format of this data is specific to each resource type.

Definitions of common resource types can be found inside Carbon and related frameworks in Apple's macOS SDKs as `.r` files,
a format roughly similar to C struct definitions,
which is used by the `Rez` and `DeRez` command-line tools to de/compile resource data.
There doesn't seem to be an exact specification of this format,
and most documentation on it is only available inside old manuals for MPW (Macintosh Programmer's Workshop) or similar development tools for old Mac systems.
Some macOS text editors, such as BBEdit/TextWrangler and TextMate support syntax highlighting for `.r` files.

Writing resource data is not supported by `rsrcfork.open`/`ResourceFile`; use
:mod:`rsrcfork.workspace` to edit resources in a versioned workspace and export them.

## Further info on resource files

For technical info and documentation about resource files and resources,
see the ["resource forks" section of the mac_file_format_docs repo](https://github.com/dgelessus/mac_file_format_docs/blob/master/README.md#resource-forks).

## Changelog

### Version 1.8.1 (next version)

* Added `open` and `open_raw` methods to `Resource` objects,
  for stream-based access to resource data.
* Added `rsrcfork.recover`, an entry point for recovering groups of resources
  from several backup `.rsrc` files with priority ordering.
  Each group is taken from the highest-priority backup with a complete copy,
  groups with no usable copy are omitted, and decode errors are reported
  (with the backup, group, resource type/ID, and a specific reason)
  even if a later backup is used successfully.
* Decompression of the repeat codes used by `'dcmp'` (0) and `'dcmp'` (1)
  now yields data in bounded chunks instead of one potentially huge allocation,
  keeping memory usage low for large compressed resources.
* Fixed reading of compressed resource headers with the header length field incorrectly set to 0
  (because real Mac OS apparently accepts this).
* Added `rsrcfork.workspace`, local revision workspaces with atomic multi-resource
  transactions, named snapshots, standard `.rsrc` export to any seekable stream,
  crash-safe persistence, safe concurrent use from multiple processes, and
  space-reclaiming compaction.
* Added `rsrcfork.preview`, a preview preparation and byte-range reading interface for
  `'dcmp'` ID 0 compressed resources (and uncompressed resources). Preparation validates each
  requested resource once and writes a compact checkpoint/literal-dictionary artifact; a new
  process can then read arbitrary zero-based half-open decoded ranges through two seekable
  streams with bounded per-query transfer (checkpointed resume inside multi-megabyte
  difference sequences and across backreference boundaries). Corrupt resources are recorded
  with their type/ID and a specific error and remain refused by any later reader, while valid
  siblings stay queryable. Added the `rsrcfork preview prepare` and
  `rsrcfork preview read-range` CLI subcommands.

### Version 1.8.0

* Removed the old (non-subcommand-based) CLI syntax.
* Added filtering support to the `list` subcommand.
* Added a `resource-info` subcommand to display technical information about resources
  (more detailed than what is displayed by `list` and `read`).
* Added a `raw-compress-info` subcommand to display technical header information about standalone compressed resource data.
* Made the library PEP 561-compliant by adding a py.typed file.
* Fixed an incorrect `AssertionError` when using the `--no-decompress` command-line options.

### Version 1.7.0

* Added a `raw-decompress` subcommand to decompress compressed resource data stored in a standalone file rather than as a resource.
* Optimized lazy loading of `Resource` objects.
  Previously, resource data would be read from disk whenever a `Resource` object was looked up,
  even if the data itself is never used.
  Now the resource data is only loaded once the `data` (or `data_raw`) attribute is accessed.
  
  * The same optimization applies to the `name` attribute,
    although this is unlikely to make a difference in practice.
  * As a result, it is no longer possible to construct `Resource` objects without a resource file.
    This was previously possible, but had no practical use.

* Fixed a small error in the `'dcmp' (0)` decompression implementation.

### Version 1.6.0

* Added a new subcommand-based command-line syntax to the `rsrcfork` tool,
  similar to other CLI tools such as `git` or `diskutil`.
  
  * This subcommand-based syntax is meant to replace the old CLI options,
    as the subcommand structure is easier to understand and more extensible in the future.
  * Currently there are three subcommands:
    `list` to list resources in a file,
    `read` to read/display resource data,
    and `read-header` to read a resource file's header data.
    These subcommands can be used to perform all operations that were also available with the old CLI syntax.
  * The old CLI syntax is still supported for now,
    but it will be removed soon.
  * The new syntax no longer supports reading CLI arguments from a file (using `@args_file.txt`),
    abbreviating long options (e. g. `--no-d` instead of `--no-decompress`),
    or the short option `-f` instead of `--fork`.
    If you have a need for any of these features,
    please open an issue.

### Version 1.5.0

* Added stream-based decompression methods to the `rsrcfork.compress` module.
  
  * The internal decompressor implementations have been refactored to use streams.
  * This allows for incremental decompression of compressed resource data.
    In practice this has no noticeable effect yet,
    because the main `rsrcfork` API doesn't support incremental reading of resource data.

* Fixed the command line tool always displaying an incorrect error "Cannot specify an explicit fork when reading from stdin" when using `-` (stdin) as the input file.

### Version 1.4.0

* Added `length` and `length_raw` attributes to `Resource`.
  These attributes are equivalent to the `len` of `data` and `data_raw` respectively,
  but may be faster to access.
  
  * Currently, the only optimized case is `length` for compressed resources,
    but more optimizations may be added in the future.

* Added a `compressed_info` attribute to `Resource` that provides access to the header information of compressed resources.
* Improved handling of compressed resources when listing resource files with the command line tool.
  
  * Metadata of compressed resources is now displayed even if no decompressor implementation is available
    (as long as the compressed data header can be parsed).
  * Performance has been improved -
    the data no longer needs to be fully decompressed to get its length,
    this information is now read from the header.
  * The `'dcmp'` ID used to decompress each resource is displayed.

* Fixed an incorrect `options.packages` in `setup.cfg`,
  which made the library unusable except when installing from source using `--editable`.
* Fixed `ResourceFile.__enter__` returning `None`,
  which made it impossible to use `ResourceFile` properly in a `with` statement.
* Fixed various minor errors reported by type checking with `mypy`.

### Version 1.3.0.post1

* Fixed an incorrect `options.packages` in `setup.cfg`,
  which made the library unusable except when installing from source using `--editable`.

### Version 1.2.0.post1

* Fixed an incorrect `options.packages` in `setup.cfg`,
  which made the library unusable except when installing from source using `--editable`.

### Version 1.3.0

* Added a `--group` command line option to group resources in list format by type (the default), ID, or with no grouping.
* Added a `dump-text` output format to the command line tool.
  This format is identical to `dump`,
  but instead of a hex dump,
  it outputs the resource data as text.
  The data is decoded as MacRoman and classic Mac newlines (`\r`) are translated.
  This is useful for examining resources that contain mostly plain text.
* Changed the command line tool to sort resources by type and ID,
  and added a `--no-sort` option to disable sorting and output resources in file order
  (which was the previous behavior).
* Renamed the `rsrcfork.Resource` attributes `resource_type` and `resource_id` to `type` and ``id``, respectively.
  The old names have been deprecated and will be removed in the future,
  but are still supported for now.
* Changed `--format=dump` output to match `hexdump -C`'s format -
  spacing has been adjusted,
  and multiple subsequent identical lines are collapsed into a single `*`.

### Version 1.2.0

* Added support for compressed resources.
  
  * Compressed resource data is automatically decompressed,
    both in the Python API and on the command line.
  * This is technically a breaking change,
    since in previous versions the compressed resource data was returned directly.
    However, this change will not affect end users negatively,
    unless one has already implemented custom handling for compressed resources.
  * Currently, only the three standard System 7.0 compression formats (`'dcmp'` IDs 0, 1, 2) are supported.
    Attempting to access a resource compressed in an unsupported format results in a `DecompressError`.
  * To access the raw resource data as stored in the file,
    without automatic decompression,
    use the `res.data_raw` attribute (for the Python API),
    or the `--no-decompress` option (for the command-line interface).
    This can be used to read the resource data in its compressed form,
    even if the compression format is not supported.

* Improved automatic data/resource fork selection for files whose resource fork contains invalid data.
  
  * This fixes reading certain system files with resource data in their data fork
    (such as HIToolbox.rsrc in HIToolbox.framework, or .dfont fonts)
    on recent macOS versions (at least macOS 10.14, possibly earlier).
    Although these files have no resource fork,
    recent macOS versions will successfully open the resource fork and return garbage data for it.
    This behavior is now detected and handled by using the data fork instead.

* Replaced the `rsrcfork` parameter of `rsrcfork.open`/`ResourceFork.open` with a new `fork` parameter.
  `fork` accepts string values (like the command line `--fork` option) rather than `rsrcfork`'s hard to understand `None`/`True`/`False`.
  
  * The old `rsrcfork` parameter has been deprecated and will be removed in the future,
    but for now it still works as before.

* Added an explanatory message when a resource filter on the command line doesn't match any resources in the resource file.
  Previously there would either be no output or a confusing error,
  depending on the selected `--format`.
* Changed resource type codes and names to be displayed in MacRoman instead of escaping all non-ASCII characters.
* Cleaned up the resource descriptions in listings and dumps to improve readability.
  Previously they included some redundant or unnecessary information -
  for example, each resource with no attributes set would be explicitly marked as "no attributes".
* Unified the formats of resource descriptions in listings and dumps,
  which were previously slightly different from each other.
* Improved error messages when attempting to read multiple resources using `--format=hex` or `--format=raw`.
* Fixed reading from non-seekable streams not working for some resource files.
* Removed the `allow_seek` parameter of `ResourceFork.__init__` and the `--read-mode` command line option.
  They are no longer necessary,
  and were already practically useless before due to non-seekable stream reading being broken.

### Version 1.1.3.post1

* Fixed a formatting error in the README.rst to allow upload to PyPI.

### Version 1.1.3

**Note: This version is not available on PyPI, see version 1.1.3.post1 changelog for details.**

* Added a setuptools entry point for the command-line interface.
  This allows calling it using just `rsrcfork` instead of `python3 -m rsrcfork`.
* Changed the default value of `ResourceFork.__init__`'s `close` keyword argument from `True` to `False`.
  This matches the behavior of classes like `zipfile.ZipFile` and `tarfile.TarFile`.
* Fixed `ResourceFork.open` and `ResourceFork.__init__` not closing their streams in some cases.
* Refactored the single `rsrcfork.py` file into a package.
  This is an internal change and should have no effect on how the `rsrcfork` module is used.

### Version 1.1.2

* Added support for the resource file attributes "Resources Locked" and "Printer Driver MultiFinder Compatible" from ResEdit.
* Added more dummy constants for resource attributes with unknown meaning,
  so that resource files containing such attributes can be loaded without errors.

### Version 1.1.1

* Fixed overflow issue with empty resource files or empty resource type entries
* Changed `_hexdump` to behave more like `hexdump -C`

### Version 1.1.0

* Added a command-line interface - run `python3 -m rsrcfork --help` for more info

### Version 1.0.0

* Initial version

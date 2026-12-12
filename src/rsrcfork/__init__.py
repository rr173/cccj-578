"""A pure Python, cross-platform library/tool for reading Macintosh resource data, as stored in resource forks and ``.rsrc`` files."""

# To release a new version:
# * Remove the .dev suffix from the version number in this file.
# * Update the changelog in the README.md (rename the "next version" section to the correct version number).
# * Remove the ``dist`` directory (if it exists) to clean up any old release files.
# * Run ``python3 setup.py sdist bdist_wheel`` to build the release files.
# * Run ``python3 -m twine check dist/*`` to check the release files.
# * Fix any errors reported by the build and/or check steps.
# * Commit the changes to master.
# * Tag the release commit with the version number, prefixed with a "v" (e. g. version 1.2.3 is tagged as v1.2.3).
# * Fast-forward the release branch to the new release commit.
# * Push the master and release branches.
# * Upload the release files to PyPI using ``python3 -m twine upload dist/*``.
# * On the GitHub repo's Releases page, edit the new release tag and add the relevant changelog section from the README.md.

# After releasing:
# * (optional) Remove the build and dist directories from the previous release as they are no longer needed.
# * Bump the version number in this file to the next version and add a .dev suffix.
# * Add a new empty section for the next version to the README.md changelog.
# * Commit and push the changes to master.

__version__ = "1.8.1.dev"

__all__ = [
	"Resource",
	"ResourceAttrs",
	"ResourceFile",
	"ResourceFileAttrs",
	"compress",
	"open",
	"preview",
	"prepare_preview",
	"read_preview_range",
	"open_preview",
	"PreviewPreparation",
	"PreviewReader",
	"Preview",
	"PreviewArtifact",
	"PreviewIndex",
	"PreviewIndexReader",
	"PreviewRangeReader",
	"RangeReader",
	"ResourceKey",
	"ResourcePreviewInfo",
	"PreviewError",
	"PreviewFormatError",
	"ResourceKeyError",
	"PreviewResourceNotFoundError",
	"PreviewRangeError",
	"ResourcePreviewError",
	"recover",
	"recovery",
	"workspace",
	"Workspace",
	"RevisionWorkspace",
	"create_workspace",
	"create_workspace_from",
	"open_workspace",
	"init_workspace",
	"initialize_workspace",
	"is_workspace",
]

from .api import Resource, ResourceAttrs, ResourceFile, ResourceFileAttrs
from . import compress
from . import recovery
from .recovery import recover
from . import preview
from . import workspace
from .preview import (
	prepare_preview,
	read_preview_range,
	open_preview,
	PreviewPreparation,
	PreviewReader,
	Preview,
	PreviewArtifact,
	PreviewIndex,
	PreviewIndexReader,
	PreviewRangeReader,
	RangeReader,
	ResourceKey,
	ResourcePreviewInfo,
	PreviewError,
	PreviewFormatError,
	ResourceKeyError,
	PreviewResourceNotFoundError,
	PreviewRangeError,
	ResourcePreviewError,
)

from .workspace import (
	Workspace,
	RevisionWorkspace,
	create_workspace,
	init_workspace,
	open_workspace,
	initialize_workspace,
	create,
	open_workspace_directory,
	is_workspace,
)

# A descriptive module-level alias for creating a workspace from a source file.
create_workspace_from = create_workspace

# noinspection PyShadowingBuiltins
open = ResourceFile.open

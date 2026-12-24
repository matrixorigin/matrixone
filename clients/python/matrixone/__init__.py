# Copyright 2021 - 2022 Matrix Origin
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
MatrixOne Python SDK

A high-level Python SDK for MatrixOne that provides SQLAlchemy-like interface
for database operations, snapshot management, PITR, restore operations,
table cloning, and mo-ctl integration.
"""

from .account import Account, AccountManager, Grant, Role, User
from .async_client import AsyncClient, AsyncResultSet
from .client import Client
from .session import Session, AsyncSession
from .exceptions import (
    AccountError,
    CloneError,
    BranchError,
    ConfigurationError,
    ConnectionError,
    MatrixOneError,
    MoCtlError,
    PitrError,
    PubSubError,
    QueryError,
    RestoreError,
    SnapshotError,
    SnapshotNotFound,
    VersionError,
)
from .load_data import (
    LoadDataManager,
    AsyncLoadDataManager,
    LoadDataFormat,
    CompressionFormat,
    JsonDataStructure,
)
from .export import (
    ExportManager,
    AsyncExportManager,
)
from .moctl import MoCtlManager
from .pitr import Pitr, PitrManager
from .pubsub import Publication, PubSubManager, Subscription
from .restore import RestoreManager
from .snapshot import Snapshot, SnapshotLevel, SnapshotManager
from .clone import CloneManager
from .branch import BranchManager, AsyncBranchManager, DiffOutput, MergeConflictStrategy
from .branch_builder import (
    create_table_branch,
    create_database_branch,
    delete_table_branch,
    delete_database_branch,
    diff_table_branch,
    merge_table_branch,
    DiffOutputOption,
)
from .clone_builder import (
    clone_table,
    clone_database,
)
from .stage import Stage, StageManager, AsyncStageManager
from .cdc import CDCTaskInfo, CDCWatermarkInfo, CDCManager, AsyncCDCManager, build_mysql_uri
from .ivf_rank import IVFRankMode, IVFRankOptions

# Import SQLAlchemy extensions
from .sqlalchemy_ext import (
    FulltextAlgorithmType,
    FulltextFilter,
    FulltextIndex,
    FulltextModeType,
    FulltextParserType,
    FulltextSearchBuilder,
    MatrixOneDialect,
    Vectorf32,
    Vectorf64,
    VectorIndex,
    VectorIndexType,
    VectorOpType,
    VectorPrecision,
    VectorTableBuilder,
    VectorType,
    VectorTypeDecorator,
    boolean_match,
    create_document_vector_table,
    create_fulltext_index,
    create_hnsw_index,
    create_ivfflat_index,
    create_product_vector_table,
    create_vector_index_table,
    create_vector_table,
    enable_hnsw_indexing,
    enable_ivf_indexing,
    fulltext_search_builder,
    group,
    natural_match,
)

from .version import FeatureRequirement, VersionInfo, VersionManager, requires_version

# Import SQLAlchemy 2.0 select support
from .sqlalchemy_select import select, compile_select_to_sql
from .sqlalchemy_ext.snapshot import with_snapshot, enable_snapshot_method


def _package_version():
    from importlib.metadata import PackageNotFoundError, version
    from pathlib import Path

    distribution = "matrixone-python-sdk"
    # A source checkout can shadow an older installed wheel. In that case
    # report the checkout's own static project metadata, not the other install.
    manifest = Path(__file__).resolve().parents[1] / "pyproject.toml"
    if manifest.is_file():
        import re

        fields = {}
        in_project = False
        try:
            with manifest.open(encoding="utf-8") as source:
                for raw in source:
                    line = raw.strip()
                    if line.startswith("["):
                        if in_project:
                            break
                        in_project = line.split("#", 1)[0].strip() == "[project]"
                    elif in_project:
                        # These are the single-line fields in our manifest;
                        # core Python 3.8 does not have a TOML reader.
                        field = re.fullmatch(r"""(name|version)\s*=\s*(["'])([^"']+)\2\s*(?:#.*)?""", line)
                        if field:
                            fields[field[1]] = field[3]
        except (OSError, UnicodeError):
            pass
        if fields.get("name") == distribution and fields.get("version"):
            return fields["version"]
    try:
        return version(distribution)
    except PackageNotFoundError:
        return "0+unknown"


__version__ = _package_version()
__all__ = [
    "with_snapshot",
    "enable_snapshot_method",
    "Client",
    "Session",
    "AsyncClient",
    "AsyncSession",
    "AsyncResultSet",
    "MatrixOneError",
    "ConnectionError",
    "QueryError",
    "ConfigurationError",
    "SnapshotError",
    "SnapshotNotFound",
    "CloneError",
    "BranchError",
    "MoCtlError",
    "RestoreError",
    "PitrError",
    "PubSubError",
    "Snapshot",
    "SnapshotManager",
    "CloneManager",
    "BranchManager",
    "AsyncBranchManager",
    "DiffOutput",
    "MergeConflictStrategy",
    "create_table_branch",
    "create_database_branch",
    "delete_table_branch",
    "delete_database_branch",
    "diff_table_branch",
    "merge_table_branch",
    "DiffOutputOption",
    "clone_table",
    "clone_database",
    "SnapshotLevel",
    "MoCtlManager",
    "RestoreManager",
    "PitrManager",
    "Pitr",
    "PubSubManager",
    "Publication",
    "Subscription",
    "AccountError",
    "AccountManager",
    "Account",
    "User",
    "Role",
    "Grant",
    "LoadDataManager",
    "AsyncLoadDataManager",
    "LoadDataFormat",
    "CompressionFormat",
    "JsonDataStructure",
    "ExportManager",
    "AsyncExportManager",
    "VersionError",
    "VersionManager",
    "VersionInfo",
    "FeatureRequirement",
    "requires_version",
    "Stage",
    "StageManager",
    "AsyncStageManager",
    "CDCTaskInfo",
    "CDCWatermarkInfo",
    "CDCManager",
    "AsyncCDCManager",
    "build_mysql_uri",
    # IVF Rank Options
    "IVFRankMode",
    "IVFRankOptions",
    # SQLAlchemy extensions
    "VectorType",
    "Vectorf32",
    "Vectorf64",
    "VectorTypeDecorator",
    "MatrixOneDialect",
    "VectorTableBuilder",
    "create_vector_table",
    "create_vector_index_table",
    "create_document_vector_table",
    "create_product_vector_table",
    "VectorIndex",
    "VectorIndexType",
    "VectorOpType",
    "VectorPrecision",
    "create_hnsw_index",
    "create_ivfflat_index",
    "enable_hnsw_indexing",
    "enable_ivf_indexing",
    "FulltextIndex",
    "FulltextAlgorithmType",
    "FulltextModeType",
    "FulltextParserType",
    "FulltextSearchBuilder",
    "FulltextFilter",
    "boolean_match",
    "natural_match",
    "group",
    "create_fulltext_index",
    "fulltext_search_builder",
    # SQLAlchemy 2.0 select support
    "select",
    "compile_select_to_sql",
]

"""ZCode 0.18.4 shared-SQLite session adapter.

ZCode (Z.ai's OpenCode-derived harness) keeps every local conversation in one
``~/.zcode/cli/db/db.sqlite``.  A session is therefore identified by
``(database path, session.id)``, not by a transcript path.  Messages and parts
use the OpenCode V1 table lineage with ZCode additions: ``sess_<uuid>`` IDs,
``task_type``/``parent_id`` lineage, ``modelSelection`` plus frozen legacy
model fields, and plain-string tool outputs with their times inside
``state.time``.

The desktop task list is a second store at ``~/.zcode/v2/tasks-index.sqlite``.
Its ``tasks`` row is what makes a session visible, and ``provider`` must be
``"glm"`` or the list filters the row out.  The write contract here follows
ZCode's official ``restore-legacy-sessions`` plugin: the serialized artifact is
a bounded JSON bundle, :func:`install_native_bytes` inserts it into an already
initialized store, and refuses to replace an existing native identity.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import sqlite3
import stat
import tempfile
import uuid
from collections import Counter
from collections.abc import Iterator, Mapping
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

from session_migrate.errors import SessionMigrateError
from session_migrate.formats.common import portable_data_image, string, valid_rfc3339
from session_migrate.model import AgentFormat, Event, EventKind, Provenance, Role, Session

PINNED_ZCODE_VERSION = "0.18.4"
ZCODE_BUNDLE_SCHEMA = "session-migrate.zcode.v1"
ZCODE_PROVIDER = "glm"
ZCODE_AGENT = "zcode-agent"
ZCODE_DATABASE_FILENAME = "db.sqlite"
ZCODE_ARTIFACT_SCHEME = "zcode-artifact://"
ZCODE_IMAGE_MEDIA_TYPES = {"image/gif", "image/jpeg", "image/png", "image/webp"}
ZCODE_DOCUMENT_MEDIA_TYPES = {"text/plain"}
ZCODE_MIGRATIONS: tuple[tuple[str, str], ...] = (
    ("0001_base_session_store", "60e2d6a38ab36f31417c4f92c02690c96c7dcaaa0b6abe1741117d62a55c6462"),
    ("0002_local_setting", "22a6ada9325c9ad55a00a1f0ecf72332c63c1e89fc3d91fec8d155bb0058b465"),
    (
        "0003_backfill_permission_local_setting",
        "bd880375ba7b948c8bcda847e7eb52bc568d065bcba48190f6c3bfb14d11b7dc",
    ),
    ("0004_session_target", "df670752991c78e38e2f25b0a003abc0e9689bc8d4894351358f2f83335a3ae1"),
    (
        "0005_session_target_accounting",
        "6138ed4562dfdd5b571d39d3b62266c55dd9eb8f2f41948e046441a0e4a954cc",
    ),
    (
        "0006_input_history_attachments",
        "a2eab98649d738e15bdae27de7c5c114713f7777c55aa4111b19e03ee5ced54f",
    ),
    (
        "0007_workflow_script_runtime",
        "0068fc4bcaffe4de4669442a62eee227726e0e8e81b61c7458213a20ac596009",
    ),
    (
        "0008_workflow_definition_scope",
        "f7ee304e4005c291fb8883cfc180005263e6c6b2f94077487443f2c17a71d3eb",
    ),
    (
        "0009_session_title_metadata",
        "3855cf957177ae6319ae91866cdff59e946ca07a10b36b5b59689818bd13fe00",
    ),
    (
        "0010_usage_observability",
        "36918b0a98f465fe844097aa60c65ef73ea9c62cc266f02742bf3fc2cedf860b",
    ),
    (
        "0011_session_target_summary_title",
        "2b7723479426a4e7a1ed9901ed817495c1bbf63e9547eb1c63cd9e24bf9305f8",
    ),
    ("0012_session_trace_id", "9dcef90998dd00c8ed1b22a2170e180eb15471b93947e65ebe101d41e96bdb60"),
    (
        "0013_session_target_active_run_accounting",
        "7ab185540ebb7d26c5403ca52a50de6cf161c79cb93ccd47ff1b43b87415fe1c",
    ),
    (
        "0014_message_part_sequence",
        "66b45c45e4d3a1a60829f193f38d865dcdbd3de2eb78aa79ba954fe7ef1aab08",
    ),
    (
        "0015_message_part_sequence_backfill_and_guard",
        "da3046bf061ebb5ba253bb772f0fc9e4d1f2856dac4cdbc4cc0a65aae00e8511",
    ),
    (
        "0016_session_input_ledger",
        "18d51ae3f5e1425dc1e5c809282129fdc7430cacb6b1ce517b412ddbc34be790",
    ),
    (
        "0017_session_input_start_now_delivery",
        "8c2da5985ecdf342438a2df713c9e18114276a0e85ce6f2e4f79bdf1596b52f8",
    ),
    (
        "0018_session_input_failed_status",
        "a4d1a7b7c5d4af426b695769ed0f3a031efac8aa7af1f6412a85292c42b5d15b",
    ),
    ("0019_dwf_journal", "1c8da5568d2357f25c392be486fae80e1f3ad3ebc830dab1bee941634573e8ba"),
    (
        "0020_provider_model_selection",
        "681180b4fcb497e13289b6970021678f24c975efdf3538777541105c5b2b444e",
    ),
    (
        "0021_official_glm_selection",
        "433a8da454682406e962b043f2e0f412e9801bf7e4641ff25760aa16625ebafe",
    ),
    (
        "0022_backfilled_session_reasoning",
        "aee472fe499e9c25d2e71df0fbc68d92e462b30d1d02919ca35d540bf133c99a",
    ),
    (
        "0023_session_soft_delete_outcome",
        "999cc9840e30c94f8a6628440f3e729c24e7ee839720f3e76099b3c3127a8bd8",
    ),
    (
        "0024_session_database_identity",
        "3eb41922313d66d492544ac05e0b314d55cdccbfc49f118768c0b4b0121e18b3",
    ),
    (
        "0025_session_permanent_deletion",
        "608f3ea3aad458679a4b377968413575749f2231c88133765a088564fc20691e",
    ),
    (
        "0026_dwf_run_parent_session_index",
        "6d69a28db682619252975fb1113fefb22a5499efefe1249da4b04190830ff48d",
    ),
    (
        "0027_session_owner_project_path",
        "ea9866cacfe9ee4712a4f4fbf2abcdc01d9b4699570cf101e7a4294aa5714947",
    ),
)
MAX_BUNDLE_BYTES = 256 * 1024 * 1024
MAX_DATABASE_BYTES = 16 * 1024 * 1024 * 1024
MAX_NATIVE_MESSAGES = 1_000_000
MAX_NATIVE_PARTS = 4_000_000
MAX_MESSAGE_BYTES = 64 * 1024 * 1024
MAX_CHAIN_BYTES = 256 * 1024 * 1024
MAX_IMAGE_BYTES = 64 * 1024 * 1024
MAX_ATTACHMENT_BYTES = 1024 * 1024
MAX_JSON_DEPTH = 96
MAX_JSON_NODES = 1_000_000
MAX_SEARCHABLE_BYTES = 20_000
_TOOL_CALL_INDEX_KEY = "session_migrate_call_index"
_TOOL_RESULT_INDEX_KEY = "session_migrate_result_index"
_MAX_TOOL_SOURCE_INDEX = MAX_NATIVE_MESSAGES + MAX_NATIVE_PARTS

_ZCODE_SESSION_ID = re.compile(r"sess_[A-Za-z0-9._-]{1,192}")
_PROJECT_SLUG = re.compile(r"[^a-z0-9._-]+")
_ARTIFACT_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
_WINDOWS_DEVICE_NAMES = frozenset(
    {"con", "prn", "aux", "nul"}
    | {f"com{index}" for index in range(1, 10)}
    | {f"lpt{index}" for index in range(1, 10)}
)

_TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    "session": (
        "id",
        "project_id",
        "workspace_id",
        "parent_id",
        "slug",
        "directory",
        "path",
        "title",
        "version",
        "share_url",
        "summary_additions",
        "summary_deletions",
        "summary_files",
        "summary_diffs",
        "revert",
        "permission",
        "time_created",
        "time_updated",
        "time_compacting",
        "time_archived",
        "task_type",
        "title_source",
        "title_message_id",
        "time_title_updated",
        "trace_id",
        "time_deleted",
        "last_outcome",
        "owner_project_path",
    ),
    "message": ("id", "session_id", "time_created", "time_updated", "data", "sequence"),
    "part": ("id", "message_id", "session_id", "time_created", "time_updated", "data", "sequence"),
    "schema_migration": ("id", "checksum", "app_version", "time_applied"),
}
# The tasks index is versioned separately (``tasks_schema_migration``) and only
# gains columns across releases, so installs verify the columns the official
# restore plugin writes rather than the full table shape.
_TASKS_REQUIRED_COLUMNS = frozenset(
    {
        "workspace_key",
        "workspace_path",
        "workspace_identity",
        "task_id",
        "title",
        "task_status",
        "provider",
        "mode",
        "model",
        "migration_source",
        "forked_from_task_id",
        "created_at",
        "updated_at",
        "unread_at",
        "meta_json",
        "searchable_text",
    }
)
_SESSION_TASK_TYPES = {
    "interactive",
    "subagent_child",
    "selection_side_chat",
    "fork",
    "workflow_child",
    "nested_workflow_child",
    "workflow_parent",
}
_SESSION_TITLE_SOURCES = {"default", "first_input", "generated", "custom"}
# The official ZCode store keeps one expression index over a JSON payload.
# Older SQLite builds treat ``json_extract`` as an unsafe schema function and
# cannot read even ``sqlite_schema`` while ``trusted_schema=OFF``.  The adapter
# therefore enables trust first for the metadata-only schema inventory, rejects
# every schema unless the complete table/index/trigger set matches reviewed
# official rows, and only then touches user objects.
_OFFICIAL_JSON_EXPRESSION_INDEX = (
    "index",
    "dwf_event_artifact_idx",
    "dwf_event",
    "CREATE INDEX dwf_event_artifact_idx\n"
    "        on dwf_event(run_id, json_extract(payload_json, '$.artifactId'), sequence)",
)
# SHA-256 digests of ``"\\0".join((type, name, tbl_name, sql))`` for every
# reviewed official table, index, and trigger other than the JSON-expression
# index pinned verbatim above.  Tables are pinned too so an attacker-planted
# schema object can never ride on ``trusted_schema=ON``.  The final digest is
# the fresh 0.18.4 ``schema_migration`` variant from the pinned CLI's
# ``storage-migrate``.
_OFFICIAL_SCHEMA_OBJECT_DIGESTS = frozenset(
    line.strip()
    for line in """
    f9f28df20faae01f8ba5cce34f706378a34332e9f6ac7401ed1e595995373250
    7573fe0842a2c8736c660642717851dab13f45e97a5b7518ceadcb648bccae85
    cd0f9685060373969117e845c229201e393aabf5c51af53a7d4a3928141077ee
    4e950df78f1a3e04f069b8f487becccded293b321435381cba6786823c1d6dcf
    05585fa053cc712a376721e7ce951205f7f117dea810ffaa984d20bc5474a808
    b0188606922d6a4e8ea8d01ba2f3ef7373a23e7509afce2e26ebb72dabf0b1ef
    753c60423e783f69e13cca53a159ab7e61b173165163b2afb79df8d17a5ab97f
    05ca393f155fff770fe61e2fb85f0b30318c1a2f4ad20b48922eb78bfb90b065
    a47b6c41055615a472c5800aea78ed82a1bff7b4455a03443629394869761db4
    6ce7da787813febede39145ffe96c646f1576df7473a504b27f6b27cf7aed0a9
    7f620e6a1507775dc69bce86774310f38441c288f4e3c74fcf1a284f75defd1a
    fc633392336ece34e378c03d730c41ce5fe4f16d0689a1d0fd3b8cba66a386e5
    34d8f1fd9633534431829c5230b849acade444a4871671783a78f38988dc36e1
    28e56d38c83279742ecfcabf43573adc957a9d0f69405881a723c33fd9e28a2a
    645847d3bca0bc1d0abaa98199ba802cad313f0335d17b8a08fb0eb08845e232
    9bdb9b242c35817b6aab3c8999e0edaa8982d47dc5e9b0ba9c31da7509a13a55
    8d00ccdbc58a96cf0a95ecc64df75a61b86da0f2ab7c1f507bdbcd0f1e13d2c1
    b4a175d15f8de4fe726686a2d63176e58dd4a11d86163a63c7ee13a1d5d52819
    f3a2180653802a9e03c5fbd4f442fe7d8f39d299f658c70d4e13280b0305d474
    e8b2ca3b08ee4aa1bc4b12a7ff3c70c06271bb94e08c86063da7837e77acab3b
    4607618b40628ad363e8bf3ac0ec0fe5f5c442b3bce69ad70a1e4040ae0b7725
    ce376e0259ab88f405e7ce6eb2198069597906cf4f11427608c4d15344e05571
    d8f1af69b5221c02758bc8d70adb0b31c9f1ad2ee731ea1339ac35ff149522a9
    685b33d1db872f0a1b9228f394c0d42188578ab66bc45a6238f5ffa258994e03
    f7f39057489b5bc54b1d4270952ef7b76964d3a3310d5aed32edab1f0ee651fb
    803070a32775dd66dea1991201a8dab4cfe61e6be7cc3441cee4d95794d3707b
    51b67caf7ee9279957bf11611929fc79629eefa6a7df5adc615f03120b8ce372
    ac48485dd008c2b4644fde4bd54178b314d3abecbf4bb363187e6937e984c6ae
    49543d85b8fdbf86bc61ae0fe0ff4b90a2cd2bed30f3a0a42c1eb6a6ea6da936
    4ca3ffaf4ec3202be01364680a2f05a02d6bc6cc55738e92e846093c633e5851
    7cd191311d1e13080fdd9efa79bc956c3904205b53dff471b59433c7843b8060
    d19179cf91e58eba86c9f99b263756463bd912c4c85c211816fd46d8e5761c4f
    b57e23dff7bf7b5c50e4ace5f6a23ef8c6c0b585024ac9d08d6f6869eea82ae2
    12637ca72a3acf584889d4308a7e928c6f494d6cbb6ccfcde007fcde8e354ab2
    9c4bed608f8dbc9137d8401e14d1487898a1387d55ba82f19dacee20a9e3dd67
    4267235fed6b3368ae9ba9d18ba92afcec81b0672107590696443a8ae66bb966
    37baaff73939f11bcb7b1feec78830b9ef6995f0ffd835311898dc2837cdf68b
    ccdadc9ec0a58df8a91168417c706bd039767704706269e88b11e442f6331ca7
    467c587c040fb0df97afe28bd8b0af6ca9bad330afd3df4c5fff307e8b24380b
    ee85e91da27e35e45f5fae4e6491d636e646210cfaa9eea6ca71979e60915f87
    7e15f61ac243e35a16e4d418a32b3012fda4d6c8294e0406edff36d4a374036e
    b782e163414d2f14920b327a86b29dba674c26255cdaa6f570435d62546d6d54
    d9dc63519cce6a364ce6483f3a20c296a26347b0fac2b4aedd05e1063b37998d
    109398a81b5b89a09bfb4a224dfaa47390352c3ae1371e105cce00ed07f9331d
    09adbc9dd21b8f2f5df5227f123b0c54693db82551576794bede6a4d65ef2a5b
    9699c6dc67c269b7597f5dca790b40a795cd579f79f26502419de2aebb94decd
    1b7da7be0c0065d9cc0aaae126efabf5e7d7a34f1b688dc997a68e1623e5ed02
    e28e6fe7e2b9004c783ddf47906d297c89db8b7cb1675d7397334f5b02b99027
    8c9b8ad1a298a14de4a1e94fa1356a251dc83dc773a81155ff343d1550914e73
    b29128290c9e61a0cfba7291183aa84b237380558a7957c401683fde2a59e2f0
    16f4501117a7c0b65e3d7c253d2aa6497f46cdc6567e64f326e9585a2d0dbc99
    e544b1d06e4d611eaee04b050b0b9f0fac8667ce007684da4b9a34e771a6dc17
    b4d7103f0bd8716b778950be436a85039335ed5ca82973045c02d0822e5cb752
    93a2bdb87c46748d8faf04acb8d79ca794e382199737a57010045449fe775df6
    f1044e614f014864164066e60243d592a0f34a6d8137dfd78a69f743300d245f
    52333985cdebeb9ea0fc19828a0ed59a4d3794b6c9ba25782c038f75eec1dfc1
    08ce5656074fbc17b746409d862855466ba6da4501e8c6605db90e414b15aab9
    474afb395c5a01778f210e53e698f4c8b7b148f70bf31ed625fcdf808c566b5f
    b5c3545221439fd3d882d023981616914d05d6d583b1fa3ae5fecb03a5b278ab
    d74ed3e195efc091cd906ed0c640b9c60c03739770f4b1bdf90d82c83d786430
    a4772cda7d7f796fe4e797ff69f01a4ce0ef20280f6bc2ba9eca447ac0888d34
    cbc4dd45d21f717ca7fb8213564a9e95a9fd36479c0eb0b467a3d31b597cc56d
    341a51be8873a8c8cf40f8c4fd585010ed03103e1fa1ea7bd49d5805106bb0b8
    381955626fcb615fcd4cff86abe5d2c3d88be5a211f881056efa6629e8b2ab0d
    ca30337f2be22ce96fcc6c6d1a7223a379174d22301d2eb6bfc302234480e67f
    cc29d447d240f931f2e2097218b8479ab94555d2a25bb73689017f561053190b
    fe24547214d30f050eaf5bcae7873dc8a1b45b2e35121967b37be65c33998824
    5148a8781deacc4ab3a72ad45d06f10ee02e9878f403eb08992f2e1d71f2cbdf
    48fac8f638a5bd0fc620885ac14bb13b59e9d304504f7fb4123b0b2156b1db4e
    d884bf4677cc7276d51a8b3199cd8a50588b8bdad666ce1a8050a3ad8b6aaa3f
    bfec0ad1f761c7174c9884fe7e46cc482b890a04aebb5e8d02c44c990834c0ab
    a98f560f77419a100324f88b52db762df45e2be78c89b1ac4b19d4aac61bf981
    7078a2ebc780800c7992d7cdc847956467a39b62935b2e07d85d93a93193546e
    e50dc0a770c8b4c32b75c1577645cc16f45f4f01a8f3df4e50c89818b17ecd27
    acea1b4214b4e57876b708ce48f7d1882abc05dc9670f99c60acb1f241a6c5c6
    0a1cf304aaf7a51007f42170086a62b4ab924adef694acfa728856f4d9ee304a
    67cf675d3d771e08feb5b1af4342eedeff462ed40cb2067e5d71ce816e2079de
    dece872d3308a5f4bb98947565d11eeaee6f30ac791bda8a396a548eba18bada
    78949e8276a0636e01f8b37eadabf2e5232af6e9848734b7ef64c21524ea64f6
    02e07c57196fefef6142970ab8c38d6f93d71039aa5dcde70465cd98e74fe8d4
    d3f89646ff37d8993eea098b06dded5bea7418453b37e2b6bb0e655dfeb9315a
    f68b47e205f61119b7c76f770413a8db23c4b4ff2b668392e2c22d7c91c7d19d
    7b43ff5830fb1b2fdac61031c9f219f49459e2f5410da6556791330db5317b5b
    92e3a211a608ea4d0274e947b1415fe1d830c532098294dbdc40ff834519c96d
    68c9062c4df4eadecb50f6a87f0f45e95fde59647226e9fbb4f295bab51ca2f7
    33d83a77f034a2561f8159ac4b9328dcee1ef98c321aed2d42ca71041c97be98
    7c4978a19f8c31409a9363c3c3f996fc7df2c31101dc7977d4f2fd3b44dea409
    89fb5c4725e7804e352c875ae30529578bc36a4fbf37be8bc96acdfe3aaab8b6
    daf5caa85fb01fe81a777415f6b719e27a8a2ccea9c9f5597c1f03e1faaeba6a
    c7ac391878f4c55c6f13b51fc837008d2b30915bbdc27428eba20aab515b8eff
    87f26add71bb94bc88e6a5d2ceb9be1efdb7051b60bb22f19cd1a3dee5547a09
    eea3a3d257dc2b783d238ca10a236aa7df014632db6b7e14410266b419e226e5
    a7b88f86ae481bba6ac4c86f5feaf1742cd325fc05bd430eabfdd2ab61d68a41
    24f1b705cc9d65aff50b03f3f05d8d984752af7dbca6d51bf977fe4b7e0e97de
    61acdb90e4672a7212d2229ef9f19d2f030ea85346ad20df02166d4303208cc2
    1b5a7d769677a385566e544034823fd6af8a4c0ad5c24ed487011d19de05292f
    ddb902f93f1dc832bb878f2d92d8e8cc8e0ea8dcd132ef6064a65644f985afbd
    dd56c4ec9bd58497c5744b0d896bd5b7601ec509e989947832546f226c5121c0
    f092b2fbf8c3d0fc6aa9b99b73e3ed031d3d6605e185c76484ebe89b0dc62816
    138ef178a94c014ca8bc3941668f4b4c15e1085e81c4f635c386999f6ac54cc2
    e1ef85a255cb1d04be6db9d4d9fbec56e6dcbc9ab1fca0549f78e20f572b0dea
    fe2e0e9c5cbac389b4a2d526d3eb861050ff5293b1a56b9b7f8ec9a8674b8b8b
    3464ede29869701cb861192c1ec3df12331ab9eb4c4fcf2452568da9f4a2da97
    1c220c245472e543fb75b77dd91c26dec5410d9518479f5470a12ea3bb57f2bf
    89d668ff0482bb8de57a3b829fa0e21f68946fa8eccbcc5ea5a943c43a654758
    97c7783f3eafc151aa7c6ecaf18ab7d06d01ca8b02b0c8290a4838daa74a19c8
    4f5c8e5e8ff37400506a4f15c9496cb07cc996e37b5907502e557f8ed68f73f6
    b78a502d86d4f4df6696a5e57f794429b29089f22445e1db826b06d7c0a90ba2
    dff7ea9cbab98420fc695fe8fbdb74a50b718188e0f1115e5dd1e5a6988e852b
    c5991869c97c5a8c51120a1b9321762f25dcf08a2b6ca9d8dbce5f84dbde8804
    e33cb2f89313b02a1b824d6119fe06735d4bd513929892420040a49bb0c0cf3b
    34cf98eb00edeb354b0b425ab05a0cf93bad1d0178c250f59bf2aad7dda08bd0
    47e0ecc409e31b5a68980f104289eb0f98e7f343a3640715bc58216686163331
    30b101481112d63b4b06700babb0a52c8077c25600a81b3c82e566cbe6d12eb1
    f21e07e761299243e78bb02ebcbf56a31701ffefddcc5ee80451b85166639b8a
    3cc6fa737ec470115192f7195f01a50734840804692249b7af302e25a47ee0e0
    cda35f2b33210e7ffd125bdc61dfa5da4886287553084d086848a1a6864b2f30
    23e1e0bd19d399a8a5b6909e15e41017acbc3b0becd3d4daf9309d7a3dd37d8f
    bcf6f7ef52a8a5ed338b29a5774ed156dc41e824ce0ee9a54f2df301cf6e86f6
    a6a901171b1056950019946fc7a9d26afc6fa5d2f15b063605b65c76c7b91adf
    804e6e89f573cc111937c144105dad7aa94dd2fcf09b6f10782c9fc04351000d
    6d2f6fd1423c3a63d066da6e0611977e327764999d372b83aaf7bec7c1248550
    006a77467dd9ecaccc1ed55660c28b9b86fcae534e478f1ffb0116016c5bab2c
    1499b885acd5a402798e120a3948ddc5e8f0d45278edbcb7ec385c0ab5c9a75a
    e07bbfb21c02f5364dffabc6d92e6303ba38f0675496396be9cade8e8b3a45f8
    5cfcc59903a021511fc83315c629b3211daa5aa43d01514a520f468e144ae4e3
    0cac29f3eb893220a6012f7853766f524602f49a2ef7645d1d1a3fbdd0f89183
    8bfa191eade7d9539ff76fa0c7bcc9dbf18a2d374c87cc6b3e180779499da3c6
    997cf0cb21a89dddd9d7e518d3ad3b764749d7250cf8b2370d6d18a16b5dd2aa
    3dc21b1560b4acf175b08ad819ce8145572b81be2b371c0ca0c5b89eaeb5368b
    cdcb5de87ff77ea5089096da9196dc4e451054d2d2df17676f51db2a98c902dd
    540e8156ef4be706175b3968ac4929fc0e54826178a46983963737cca9f7faea
    92af586580aa2e4b012b342a22f99d0abe507e8def928a736c98440df5ed825e
    37c35d39533bcf4be247038146880e09ec672af575b7ba3b2ba329e86dbe41ef
    111c8faeb6a9302701fe60d30f22136a8462109fc7db20eecf59ce21bbaeb9ad
    f68d41936bf5c971372bc47932e27a0ceffdde81cec948827ac6e3ee01b55761
    e2f1432ae586081cd3ee43ee67b03f8f2e445ff87a2db47971ab503e3948508d
    273c11e4275f2ecf5c53ed1e82843517346008ff1adb9408c191a6c21fb4075c
    4dc5c783ccb3fbee4d439a1eec6f2e7082c3bb7be43801f8df3c31565f6faeb5
    57436cbebaf4879daa10c7f62556917dbb6c37d9da3cddf04c02a1b8311b7f66
    bbc1fa9a1b8cb5dfea7d46ef9cdeff5e7bd45e9fbbbdd29d1c157133c811f1d0
    5bda38bde24dc409c27330c3d5f5a3cdfdebf56e931dce119d367e5dd4863999
    532f39be4d58aab63586a2196e82551e869ba53fbb4f8dac1deb255e20ab855a
    4492c95d8baaee41a95d12e21e0b87fe39ee387a946df6bd3da2e6a10f04943e
    8df2cef721938b2f8802bb1e5053270939a9766c7e32ef948dc158d98ce8fc8c
    d91ce8ababe71b1fa96911da07b3c5ab11e164f45b8c2b0892a99914dcf213dc
    8c27035f107c254dcceb2570f68f564d1ec0829d1ce76e0b259c8d6fdfe503b7
    91dbde37dd3439ad5f64da56018c9af71e420dad89962c61432729088f1320a0
    b831f8af1170be1f4b454c84c2910bf078e55e48f3e0f8e2a109bb4d1762f422
""".splitlines()
    if line.strip()
)


@dataclass(frozen=True, slots=True)
class ZcodeSessionSummary:
    """Content-free catalog metadata for one visible native identity."""

    session_id: str
    title: str | None
    cwd: Path | None
    started_at: str | None
    cli_version: str | None
    updated_ns: int | None
    records: int | None


@dataclass(frozen=True, slots=True)
class ParsedZcodeBundle:
    """Validated install payload for one native session."""

    cli_version: str
    session: dict[str, Any]
    task: dict[str, Any]
    messages: tuple[dict[str, Any], ...]
    artifacts: tuple[dict[str, Any], ...]


@dataclass(frozen=True, slots=True)
class _NativeSession:
    session_id: str
    cwd: Path
    title: str | None
    created_ms: int
    updated_ms: int
    cli_version: str | None
    task_type: str
    parent_id: str | None
    message_rows: tuple[tuple[str, int, int, dict[str, Any]], ...]
    part_rows: tuple[tuple[str, str, int, dict[str, Any]], ...]
    null_sequence_messages: int
    null_sequence_parts: int
    snapshot_sha256: str


def normalized_session_id(value: str) -> str:
    """Validate a native ``sess_...`` ID or a bare UUID and canonicalize it.

    Root sessions are ``sess_<uuid>``; ZCode also mints slugs such as
    ``sess_subagent_agent_<uuid>`` for child tasks, so any native
    ``sess_<safe-slug>`` identity is accepted verbatim.
    """

    if not isinstance(value, str) or not _ZCODE_SESSION_ID.fullmatch(value):
        if isinstance(value, str):
            with suppress(ValueError):
                return f"sess_{uuid.UUID(value)}"
        raise SessionMigrateError("source ZCode session ID must be sess_<uuid> or a UUID")
    try:
        return f"sess_{uuid.UUID(value.removeprefix('sess_'))}"
    except ValueError:
        return value


def native_session_id(value: str) -> str:
    """Create a valid ZCode session ID from a portable UUID string."""

    try:
        canonical = str(uuid.UUID(value.removeprefix("sess_")))
    except ValueError as exc:
        raise SessionMigrateError("ZCode target session ID is not a valid UUID") from exc
    return f"sess_{canonical}"


def data_home(
    home: Path | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> Path:
    """Return the ``.zcode`` data root without creating it."""

    values = os.environ if environ is None else environ
    configured = values.get("ZCODE_HOME")
    if configured:
        return _absolute(Path(configured))
    return _absolute((home or Path.home()) / ".zcode")


def home_root(path: Path) -> Path:
    """Resolve a ``.zcode`` root, or the root containing a session-DB path."""

    expanded = _absolute(path)
    if expanded.name == ZCODE_DATABASE_FILENAME:
        return expanded.parent.parent.parent
    return expanded


def database_path(root: Path) -> Path:
    """Resolve either a ``.zcode`` root or an explicit ``db.sqlite`` path."""

    expanded = _absolute(root)
    if expanded.name == ZCODE_DATABASE_FILENAME:
        return expanded
    return expanded / "cli" / "db" / ZCODE_DATABASE_FILENAME


def tasks_index_path(root: Path) -> Path:
    return home_root(root) / "v2" / "tasks-index.sqlite"


def artifacts_root(root: Path) -> Path:
    return home_root(root) / "cli" / "artifacts"


def project_id_from_directory(directory: Path) -> str:
    """Mirror the CLI's slug-based project identity for a workspace directory."""

    slug = _PROJECT_SLUG.sub("-", str(directory).lower()).strip("-")
    return f"proj_{slug[:80] or 'default'}"


def resume_command(session_id: str) -> tuple[str, ...]:
    """Return the official native resume command arguments."""

    return ("zcode", "--resume", normalized_session_id(session_id))


def serialize(
    session: Session,
    *,
    session_id: str,
    cwd: Path,
    cli_version: str = PINNED_ZCODE_VERSION,
    model: str | None = None,
    timestamp: str | None = None,
    title: str | None = None,
) -> tuple[bytes, dict[str, int]]:
    """Serialize portable history as one transaction-ready ZCode bundle."""

    canonical_id = native_session_id(session_id)
    workspace = _absolute(cwd)
    started_text = valid_rfc3339(timestamp) or valid_rfc3339(session.started_at) or _utc_now()
    fallback_ms = _epoch_ms(started_text)
    target_model = model or session.model or "GLM-5.2"
    dropped: Counter[str] = Counter()
    # Message rows keep live references to their part payloads so a buffered
    # tool call can be completed in place when its result event arrives.
    messages: list[dict[str, Any]] = []
    artifacts: list[dict[str, Any]] = []
    message_texts: list[str] = []
    latest_user_id: str | None = None
    last_message_ms = -1
    seen_tool_call_ids: set[str] = set()
    buffered_calls: dict[str, dict[str, Any]] = {}

    def ordered_message_ms(message_timestamp: str | None) -> int:
        nonlocal last_message_ms
        observed = _epoch_ms(message_timestamp) if valid_rfc3339(message_timestamp) else fallback_ms
        ordered = max(observed, last_message_ms)
        if ordered != observed:
            dropped["timestamp:native_order_adjusted"] += 1
        last_message_ms = ordered
        return ordered

    def append_message(
        role: str,
        data: dict[str, Any],
        parts: list[tuple[dict[str, Any], int | None]],
        created_ms: int,
    ) -> dict[str, Any]:
        nonlocal latest_user_id
        message_id = f"msg_zm_{canonical_id}_{len(messages)}"
        data["time"] = (
            {"created": created_ms, "completed": created_ms}
            if role == "assistant"
            else {"created": created_ms}
        )
        if role == "user":
            latest_user_id = message_id
        else:
            if latest_user_id is None:
                data["parentID"] = f"msg_zm_root_{uuid.uuid4().hex}"
                dropped["assistant:missing_parent"] += 1
            else:
                data["parentID"] = latest_user_id
            data["finish"] = (
                "tool-calls" if any(part["type"] == "tool" for part, _ms in parts) else "stop"
            )
        row = {
            "id": message_id,
            "sequence": len(messages),
            "time_created": created_ms,
            "time_updated": created_ms,
            "data": data,
            "parts": [],
        }
        for part_index, (part, part_ms) in enumerate(parts):
            final_ms = part_ms if part_ms is not None else created_ms
            if part.get("type") in {"text", "compaction"} and "time" not in part:
                part["time"] = {"start": final_ms, "end": final_ms}
            row["parts"].append(
                {
                    "id": f"{message_id}_{part_index:04d}",
                    "sequence": part_index,
                    "time_created": final_ms,
                    "time_updated": final_ms,
                    "data": part,
                }
            )
        messages.append(row)
        return row

    def user_data(extra: dict[str, Any] | None = None) -> dict[str, Any]:
        data: dict[str, Any] = {
            "role": "user",
            "agent": ZCODE_AGENT,
            # The legacy ``model`` object only has to exist for old readers;
            # the current contract carries model identity in ``modelSelection``
            # alone, exactly like the official restore plugin.
            "modelSelection": {"providerId": ZCODE_PROVIDER, "modelId": target_model},
            "model": {},
        }
        if extra:
            data.update(extra)
        return data

    def assistant_data() -> dict[str, Any]:
        return {
            "role": "assistant",
            "agent": ZCODE_AGENT,
            "modelId": target_model,
            "providerId": ZCODE_PROVIDER,
            "mode": "build",
            "path": {"cwd": str(workspace), "root": str(workspace)},
            "cost": 0,
            "tokens": {
                "input": 0,
                "output": 0,
                "reasoning": 0,
                "cache": {"read": 0, "write": 0},
            },
        }

    def trailing_assistant() -> dict[str, Any] | None:
        return messages[-1] if messages and messages[-1]["data"]["role"] == "assistant" else None

    for source_event_index, event in enumerate(session.events):
        if (
            event.kind == EventKind.MESSAGE
            and event.text
            and event.role
            in {
                Role.USER,
                Role.ASSISTANT,
            }
        ):
            if event.payload.get("ui_only_projection") is True:
                dropped["message:ui_only_projection"] += 1
            message_texts.append(event.text)
            part = ({"type": "text", "text": event.text}, None)
            created_ms = ordered_message_ms(event.timestamp)
            if event.role == Role.USER:
                append_message("user", user_data(), [part], created_ms)
            else:
                append_message("assistant", assistant_data(), [part], created_ms)
            continue

        if event.kind == EventKind.CONTEXT and event.role == Role.USER:
            if event.payload.get("block_type") != "image":
                dropped["context"] += 1
                continue
            image = portable_data_image(event.payload.get("image_url"))
            if image is None:
                dropped["context:image"] += 1
                continue
            media_type, encoded = image
            if len(encoded) > (MAX_IMAGE_BYTES * 4 // 3 + 4):
                dropped["context:image_oversized"] += 1
                continue
            artifact_id = f"img-{len(artifacts) + 1:04d}"
            artifact_url = f"{ZCODE_ARTIFACT_SCHEME}{canonical_id}/{artifact_id}"
            artifacts.append({"id": artifact_id, "mime": media_type, "data": encoded})
            append_message(
                "user",
                user_data(),
                [(_file_part(artifact_url, media_type, len(encoded)), None)],
                ordered_message_ms(event.timestamp),
            )
            continue

        if event.kind == EventKind.TOOL_CALL:
            call_id = event.tool_call_id or f"call_session_migrate_{uuid.uuid4().hex}"
            if not event.tool_call_id:
                dropped["tool_call:missing_id"] += 1
            tool_name = event.tool_name or "unknown_tool"
            if not event.tool_name:
                dropped["tool_call:missing_name"] += 1
            if call_id in seen_tool_call_ids:
                dropped["tool_call:duplicate_id"] += 1
                call_id = f"{call_id}__session_migrate_{uuid.uuid4().hex}"
            seen_tool_call_ids.add(call_id)
            arguments = event.payload.get("input", {})
            if not isinstance(arguments, dict):
                arguments = {"input": arguments}
                dropped["tool_call:non_object_input"] += 1
            message = trailing_assistant()
            if message is None:
                message = append_message(
                    "assistant", assistant_data(), [], ordered_message_ms(event.timestamp)
                )
            call_ms = ordered_message_ms(event.timestamp)
            state = {
                "status": "running",
                "input": arguments,
                "title": tool_name,
                "metadata": {_TOOL_CALL_INDEX_KEY: source_event_index},
                # Tool times must live inside state.time; the app-server
                # session reader fails on parts that carry them elsewhere.
                "time": {"start": call_ms, "end": call_ms},
            }
            part = {"type": "tool", "callID": call_id, "tool": tool_name, "state": state}
            message["parts"].append(
                {
                    "id": f"{message['id']}_{len(message['parts']):04d}",
                    "sequence": len(message["parts"]),
                    "time_created": call_ms,
                    "time_updated": call_ms,
                    "data": part,
                }
            )
            message["data"]["finish"] = "tool-calls"
            buffered_calls[call_id] = state
            continue

        if event.kind == EventKind.TOOL_RESULT:
            state = buffered_calls.pop(event.tool_call_id, None) if event.tool_call_id else None
            if state is None:
                dropped["tool_result:orphan_id"] += 1
                continue
            blocks = event.payload.get("content_blocks")
            if isinstance(blocks, list):
                dropped["tool_result:non_text_content"] += sum(
                    1
                    for block in blocks
                    if not isinstance(block, dict) or block.get("type") != "text"
                )
            state["time"]["end"] = ordered_message_ms(event.timestamp)
            state["metadata"][_TOOL_RESULT_INDEX_KEY] = source_event_index
            if event.payload.get("is_error") is True:
                state["status"] = "error"
                state.pop("title", None)
                state["error"] = event.text or "Tool failed"
            else:
                state["status"] = "completed"
                state["output"] = event.text or ""
            continue

        if event.kind == EventKind.COMPACTION and event.text:
            if event.payload.get("has_boundary_metadata") is True:
                dropped["compaction:boundary_metadata"] += 1
            message_texts.append(event.text)
            summary_ms = ordered_message_ms(event.timestamp)
            append_message(
                "user",
                user_data(
                    {
                        "summary": {
                            "title": "Compact summary",
                            "body": event.text,
                            "diffs": [],
                        }
                    }
                ),
                [
                    (
                        {"type": "text", "text": event.text, "synthetic": True},
                        summary_ms,
                    ),
                    ({"type": "compaction", "auto": True}, summary_ms),
                ],
                summary_ms,
            )
            continue

        if event.kind == EventKind.THINKING:
            dropped["thinking:private"] += 1
            if event.payload.get("signature") or event.payload.get("encrypted_content"):
                dropped["thinking:provider_payload"] += 1
            continue

        if event.kind == EventKind.MESSAGE and event.role == Role.SYSTEM:
            dropped["system:runtime"] += 1
            continue

        dropped[_omission_key(event)] += 1

    if not any(message["data"]["role"] == "user" for message in messages):
        raise SessionMigrateError("ZCode target requires at least one portable user message")

    session_row = {
        "id": canonical_id,
        "project_id": project_id_from_directory(workspace),
        "workspace_id": None,
        "slug": canonical_id,
        "directory": str(workspace),
        "path": str(workspace),
        "title": title or session.title or "Imported session",
        "version": cli_version,
        "time_created": fallback_ms,
        "time_updated": max(fallback_ms, *(message["time_created"] for message in messages)),
        "task_type": "interactive",
        "title_source": "first_input",
        "trace_id": f"zcode-{canonical_id}",
    }
    task_row = {
        "workspace_key": str(workspace),
        "workspace_path": str(workspace),
        "workspace_identity": None,
        "task_id": canonical_id,
        "title": session_row["title"],
        "task_status": None,
        "provider": ZCODE_PROVIDER,
        "mode": "build",
        "model": target_model,
        "forked_from_task_id": None,
        "created_at": session_row["time_created"],
        "updated_at": session_row["time_updated"],
        "unread_at": None,
        "meta_json": json.dumps(
            {
                "taskId": canonical_id,
                "traceId": session_row["trace_id"],
                "title": session_row["title"],
                "workspacePath": str(workspace),
                "createdAt": session_row["time_created"],
                "updatedAt": session_row["time_updated"],
                "mode": "build",
                "model": target_model,
                "provider": ZCODE_PROVIDER,
                "messageCount": len(messages),
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ),
        "searchable_text": "\n".join(message_texts)[:MAX_SEARCHABLE_BYTES],
    }
    bundle = {
        "schema": ZCODE_BUNDLE_SCHEMA,
        "cli_version": cli_version,
        "session": session_row,
        "task": task_row,
        "messages": messages,
        "artifacts": artifacts,
    }
    data = (
        json.dumps(bundle, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode()
    validate_native_bytes(data, canonical_id)
    return data, dict(sorted((key, count) for key, count in dropped.items() if count))


def validate_native_bytes(data: bytes, session_id: str) -> ParsedZcodeBundle:
    """Decode and strictly validate one generated import bundle."""

    expected_id = native_session_id(session_id)
    value = _decode_bundle(data)
    if value.get("schema") != ZCODE_BUNDLE_SCHEMA:
        raise SessionMigrateError("ZCode bundle has an unsupported schema")
    cli_version = string(value.get("cli_version"))
    if cli_version != PINNED_ZCODE_VERSION:
        raise SessionMigrateError("ZCode bundle CLI version does not match the pinned writer")
    session_row = value.get("session")
    task_row = value.get("task")
    messages = value.get("messages")
    artifacts = value.get("artifacts")
    if not isinstance(session_row, dict) or not isinstance(task_row, dict):
        raise SessionMigrateError("ZCode bundle session or task metadata is missing")
    if not isinstance(messages, list) or not messages or len(messages) > MAX_NATIVE_MESSAGES:
        raise SessionMigrateError("ZCode bundle has an invalid message list")
    if not isinstance(artifacts, list) or len(artifacts) > MAX_NATIVE_PARTS:
        raise SessionMigrateError("ZCode bundle has an invalid artifact list")
    _validate_session_row(session_row, expected_id, cli_version)
    _validate_task_row(task_row, session_row)
    file_urls = _validate_generated_messages(messages, session_row)
    _validate_artifacts(artifacts, session_row, file_urls)
    return ParsedZcodeBundle(
        cli_version=cli_version,
        session=dict(session_row),
        task=dict(task_row),
        messages=tuple(dict(message) for message in messages),
        artifacts=tuple(dict(artifact) for artifact in artifacts),
    )


def native_record_count(data: bytes) -> int:
    """Count the native session, message, and part records in a bundle."""

    value = _decode_bundle(data)
    messages = value.get("messages")
    if not isinstance(messages, list):
        raise SessionMigrateError("ZCode bundle has an invalid message list")
    return (
        1
        + len(messages)
        + sum(
            len(message["parts"]) for message in messages if isinstance(message.get("parts"), list)
        )
    )


def list_sessions(path: Path) -> tuple[ZcodeSessionSummary, ...]:
    """List visible logical sessions without reading conversation bodies."""

    database = database_path(path)
    with _read_database(database) as db:
        rows = db.execute(
            """
            SELECT id, title, directory, version, time_created, time_updated
            FROM session
            WHERE time_deleted IS NULL
              AND NOT EXISTS(SELECT 1 FROM session_purge WHERE session_id = session.id)
            ORDER BY time_updated DESC, id
            """
        ).fetchall()
        records = dict(
            db.execute("SELECT session_id, COUNT(*) FROM message GROUP BY session_id").fetchall()
        )
        summaries: list[ZcodeSessionSummary] = []
        for row in rows:
            session_id = normalized_session_id(_required_text(row[0], "ZCode session ID"))
            created = _required_epoch(row[4], "ZCode session time_created")
            updated = _required_epoch(row[5], "ZCode session time_updated")
            summaries.append(
                ZcodeSessionSummary(
                    session_id=session_id,
                    title=string(row[1]),
                    cwd=Path(row[2]) if string(row[2]) else None,
                    started_at=_timestamp_text(created),
                    cli_version=string(row[3]),
                    updated_ns=updated * 1_000_000,
                    records=records.get(session_id),
                )
            )
        return tuple(summaries)


def parse_session(path: Path, session_id: str | None = None) -> Session:
    """Project one native ZCode session into the portable model."""

    database = database_path(path)
    with _snapshot_database(database) as snapshot, _read_database(snapshot) as db:
        selected_id = normalized_session_id(session_id) if session_id else _only_visible_id(db)
        native = _read_native_session(db, selected_id)
    parts_by_message: dict[str, list[tuple[str, int, dict[str, Any]]]] = {}
    for part_id, message_id, sequence, part_data in native.part_rows:
        parts_by_message.setdefault(message_id, []).append((part_id, sequence, part_data))

    events: list[Event] = []
    latest_model = None
    latest_provider = None
    started_timestamp = _timestamp_text(native.created_ms)
    if native.parent_id:
        events.append(
            _opaque_event(Provenance(0, "session"), started_timestamp, "zcode_parent_session")
        )
    for _ in range(native.null_sequence_messages):
        events.append(
            _opaque_event(
                Provenance(0, "session"), started_timestamp, "zcode_null_sequence_message"
            )
        )
    for _ in range(native.null_sequence_parts):
        events.append(
            _opaque_event(Provenance(0, "session"), started_timestamp, "zcode_null_sequence_part")
        )
    if native.task_type != "interactive":
        events.append(
            _opaque_event(
                Provenance(0, "session"),
                started_timestamp,
                f"zcode_task_type_{native.task_type}",
            )
        )

    for record_index, (message_id, _sequence, message_created, message_data) in enumerate(
        native.message_rows
    ):
        role = message_data.get("role")
        if role not in {"user", "assistant"}:
            raise SessionMigrateError("ZCode message has an unsupported role")
        timestamp = _timestamp_text(
            _message_created_ms(message_data, message_created, native.created_ms)
        )
        provenance = Provenance(record_index, f"message:{role}", message_id)
        if message_data.get("visibility") == "model-only":
            events.append(_opaque_event(provenance, timestamp, "zcode_model_only"))
            continue
        parts = parts_by_message.get(message_id, [])
        if role == "user":
            selection = message_data.get("modelSelection")
            if isinstance(selection, dict):
                latest_model = string(selection.get("modelId")) or latest_model
                latest_provider = string(selection.get("providerId")) or latest_provider
            frozen = message_data.get("model")
            if latest_model is None and isinstance(frozen, dict):
                latest_model = string(frozen.get("modelID")) or latest_model
                latest_provider = string(frozen.get("providerID")) or latest_provider
        else:
            latest_model = (
                string(message_data.get("modelId"))
                or string(message_data.get("modelID"))
                or latest_model
            )
            latest_provider = (
                string(message_data.get("providerId"))
                or string(message_data.get("providerID"))
                or latest_provider
            )
        has_compaction = role == "user" and any(
            part_data.get("type") == "compaction" for _pid, _seq, part_data in parts
        )
        compaction_emitted = False
        pending_tool_events: list[_PendingToolEvent] = []
        for part_index, (_part_id, _sequence, part_data) in enumerate(parts):
            part_provenance = Provenance(record_index, f"message:{role}", message_id, part_index)
            part_type = string(part_data.get("type"))
            part_timestamp = _part_timestamp(part_data, timestamp)
            if part_type == "tool" and role == "assistant":
                call_source_index, result_source_index = _tool_part_source_indices(part_data)
                for event_index, tool_event in enumerate(
                    _tool_part_events(part_data, part_provenance, part_timestamp)
                ):
                    if tool_event.kind == EventKind.TOOL_RESULT:
                        source_index = result_source_index
                    else:
                        source_index = call_source_index
                    pending_tool_events.append(
                        _PendingToolEvent(
                            tool_event,
                            part_index,
                            event_index,
                            source_index,
                        )
                    )
                continue
            _append_ordered_tool_events(events, pending_tool_events)
            if part_type == "text":
                if has_compaction:
                    continue
                text = string(part_data.get("text"))
                if text:
                    events.append(
                        Event(
                            EventKind.MESSAGE,
                            part_provenance,
                            role=Role.USER if role == "user" else Role.ASSISTANT,
                            text=text,
                            timestamp=part_timestamp,
                            payload={"synthetic": part_data.get("synthetic") is True},
                        )
                    )
                else:
                    events.append(
                        _opaque_event(part_provenance, part_timestamp, "zcode_empty_text")
                    )
            elif part_type == "reasoning" and role == "assistant":
                events.append(
                    Event(
                        EventKind.THINKING,
                        part_provenance,
                        role=Role.ASSISTANT,
                        text=string(part_data.get("text")),
                        timestamp=part_timestamp,
                        payload=_reasoning_payload(part_data),
                    )
                )
            elif part_type == "file" and role == "user":
                events.extend(
                    _file_part_events(
                        part_data, part_provenance, part_timestamp, database, native.session_id
                    )
                )
            elif part_type == "compaction":
                if role == "user" and has_compaction and not compaction_emitted:
                    summary = _compaction_text(message_data, parts)
                    if summary:
                        compaction_emitted = True
                        events.append(
                            Event(
                                EventKind.COMPACTION,
                                part_provenance,
                                role=Role.SYSTEM,
                                text=summary,
                                timestamp=part_timestamp,
                                payload={
                                    "source_subtype": "zcode_compaction_summary",
                                    "has_boundary_metadata": bool(
                                        string(part_data.get("tail_start_id"))
                                    ),
                                },
                            )
                        )
                        continue
                events.append(
                    _opaque_event(part_provenance, part_timestamp, "zcode_unpaired_compaction")
                )
            else:
                events.append(
                    _opaque_event(
                        part_provenance,
                        part_timestamp,
                        f"zcode_{part_type or 'unknown'}_part",
                    )
                )
        _append_ordered_tool_events(events, pending_tool_events)
        if not parts and not has_compaction:
            if message_data.get("summary") is not None:
                events.append(_opaque_event(provenance, timestamp, "zcode_summary_only_message"))
            elif message_data.get("error") is not None:
                events.append(_opaque_event(provenance, timestamp, "zcode_assistant_error"))
            else:
                events.append(_opaque_event(provenance, timestamp, "zcode_empty_message"))

    return Session(
        source_format=AgentFormat.ZCODE,
        source_path=Path(f"zcode:{native.session_id}"),
        source_sha256=native.snapshot_sha256,
        session_id=native.session_id,
        cwd=native.cwd,
        started_at=started_timestamp,
        cli_version=native.cli_version,
        model=latest_model,
        title=native.title,
        events=tuple(events),
        raw_record_count=1 + len(native.message_rows) + len(native.part_rows),
        model_provider=latest_provider,
    )


def install_native_bytes(
    data: bytes,
    target_root: Path,
    expected_session_id: str,
    *,
    dry_run: bool = False,
) -> Path:
    """Install one bundle into ZCode's shared stores.

    Both databases must already exist: ZCode creates and migrates them on
    first run, and this adapter never fabricates the other tables of a live
    store.  Every predictable collision is refused before the first write,
    the task index is then upserted with the official plugin's conflict
    handling, the session store is inserted under a strict new-identity
    guard, and partial writes to either store are compensated on failure
    (the prior task-index row is restored, or a newly created one removed).
    """

    parsed = validate_native_bytes(data, expected_session_id)
    home = home_root(target_root)
    database = database_path(home)
    tasks = tasks_index_path(home)
    artifacts_directory = artifacts_root(home) / parsed.session["id"]
    session_id = parsed.session["id"]
    _validate_database_file(database, "session database")
    _validate_database_file(tasks, "task index")

    if dry_run:
        _check_safe_existing_prefix(artifacts_root(home))
        with _read_database(database), _read_tasks_database(tasks):
            if _session_exists(database, session_id):
                raise SessionMigrateError("refusing to overwrite an existing ZCode session")
            if artifacts_directory.exists():
                raise SessionMigrateError("refusing to overwrite existing ZCode artifacts")
        return database

    # Refuse every predictable collision before the first write so the
    # install either fails fast or only fails through compensation.
    with _read_database(database), _read_tasks_database(tasks) as task_db:
        if _session_exists(database, session_id):
            raise SessionMigrateError("refusing to overwrite an existing ZCode session")
        if artifacts_directory.exists():
            raise SessionMigrateError(
                f"refusing to overwrite existing ZCode artifacts: {artifacts_directory}"
            )
        task_snapshot = _load_task_row(task_db, parsed.task)

    _ensure_private_directory(artifacts_root(home))
    _upsert_task_row(tasks, parsed.task)
    inserted = False
    artifact_files: list[Path] = []
    try:
        _insert_session_rows(database, parsed)
        inserted = True
        if parsed.artifacts:
            artifacts_directory.mkdir(mode=0o700)
            for artifact in parsed.artifacts:
                target = artifacts_directory / artifact["id"]
                artifact_files.append(target)
                target.write_bytes(base64.b64decode(artifact["data"], validate=True))
                os.chmod(target, 0o600)
            _fsync_directory(artifacts_directory)
    except BaseException as exc:
        for path in artifact_files:
            with suppress(OSError, ValueError):
                path.unlink()
        with suppress(OSError, ValueError):
            artifacts_directory.rmdir()
        if inserted:
            with suppress(SessionMigrateError):
                _delete_session_rows(database, session_id)
        with suppress(SessionMigrateError):
            _restore_task_row(tasks, parsed.task, task_snapshot)
        if inserted:
            raise SessionMigrateError(
                "ZCode import failed while publishing artifacts; the session and "
                f"task index entries for {session_id} were compensated where possible"
            ) from exc
        raise SessionMigrateError(
            "ZCode import failed while inserting the session; the task index "
            f"entry for {session_id} was compensated where possible"
        ) from exc
    return database


def _file_part(url: str, mime: str, size: int) -> dict[str, Any]:
    return {
        "type": "file",
        "mime": mime,
        "url": url,
        "metadata": {
            "image": {
                "width": 0,
                "height": 0,
                "originalWidth": 0,
                "originalHeight": 0,
                "maxDimension": 2000,
                "resized": False,
                "transformedSizeBytes": size,
            },
            "recoverability": "provider_ready",
            "sizeBytes": size,
            "storageKind": "artifact",
            "artifactUri": url,
        },
    }


def _decode_bundle(data: bytes) -> dict[str, Any]:
    if len(data) > MAX_BUNDLE_BYTES:
        raise SessionMigrateError("ZCode bundle exceeds the native artifact safety limit")
    try:
        value = json.loads(
            data,
            object_pairs_hook=_unique_object,
            parse_constant=_reject_json_constant,
        )
        _validate_json_shape(value)
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError, ValueError) as exc:
        raise SessionMigrateError("ZCode bundle is not valid UTF-8 JSON") from exc
    if not isinstance(value, dict):
        raise SessionMigrateError("ZCode bundle root is not a JSON object")
    return value


def _validate_session_row(value: dict[str, Any], expected_id: str, cli_version: str) -> None:
    if value.get("id") != expected_id:
        raise SessionMigrateError("ZCode bundle session ID does not match the target ID")
    if value.get("slug") != expected_id:
        raise SessionMigrateError("ZCode bundle session slug does not match its ID")
    if value.get("version") != cli_version:
        raise SessionMigrateError("ZCode bundle session version does not match its writer")
    directory = string(value.get("directory"))
    if not directory or not Path(directory).is_absolute() or "\x00" in directory:
        raise SessionMigrateError("ZCode bundle working directory is not absolute")
    if value.get("path") != directory:
        raise SessionMigrateError("ZCode bundle session path does not match its directory")
    if value.get("project_id") != project_id_from_directory(Path(directory)):
        raise SessionMigrateError("ZCode bundle project ID does not match its directory")
    if value.get("workspace_id") is not None:
        raise SessionMigrateError("ZCode bundle must not synthesize a workspace identity")
    if not string(value.get("title")) or not string(value.get("version")):
        raise SessionMigrateError("ZCode bundle session metadata is incomplete")
    if value.get("task_type") != "interactive":
        raise SessionMigrateError("ZCode bundle task type is unsupported")
    if value.get("title_source") not in _SESSION_TITLE_SOURCES:
        raise SessionMigrateError("ZCode bundle title source is invalid")
    if not _non_negative_int(value.get("time_created")) or not _non_negative_int(
        value.get("time_updated")
    ):
        raise SessionMigrateError("ZCode bundle session timestamps are invalid")
    if value["time_updated"] < value["time_created"]:
        raise SessionMigrateError("ZCode bundle session timestamps are out of order")
    if not string(value.get("trace_id")):
        raise SessionMigrateError("ZCode bundle session trace ID is missing")


def _validate_task_row(value: dict[str, Any], session_row: dict[str, Any]) -> None:
    if value.get("task_id") != session_row["id"]:
        raise SessionMigrateError("ZCode bundle task ID does not match its session")
    workspace = session_row["directory"]
    if value.get("workspace_key") != workspace or value.get("workspace_path") != workspace:
        raise SessionMigrateError("ZCode bundle task workspace does not match its session")
    if value.get("workspace_identity") is not None:
        raise SessionMigrateError("ZCode bundle must not synthesize a workspace identity")
    if value.get("provider") != ZCODE_PROVIDER:
        raise SessionMigrateError("ZCode bundle task provider must be glm to stay listed")
    if value.get("mode") != "build":
        raise SessionMigrateError("ZCode bundle task mode is unsupported")
    if value.get("task_status") is not None:
        raise SessionMigrateError("ZCode bundle must not synthesize a task status")
    if (
        value.get("created_at") != session_row["time_created"]
        or value.get("updated_at") != session_row["time_updated"]
    ):
        raise SessionMigrateError("ZCode bundle task timestamps do not match its session")
    raw = value.get("meta_json")
    if not isinstance(raw, str):
        raise SessionMigrateError("ZCode bundle task metadata is invalid")
    try:
        metadata = json.loads(raw, parse_constant=_reject_json_constant)
    except (json.JSONDecodeError, ValueError) as exc:
        raise SessionMigrateError("ZCode bundle task metadata is not valid JSON") from exc
    if not isinstance(metadata, dict) or metadata.get("taskId") != session_row["id"]:
        raise SessionMigrateError("ZCode bundle task metadata does not match its session")
    if not isinstance(value.get("searchable_text"), str):
        raise SessionMigrateError("ZCode bundle searchable text is invalid")


def _validate_generated_messages(messages: list[Any], session_row: dict[str, Any]) -> set[str]:
    known_ids: set[str] = set()
    known_part_ids: set[str] = set()
    seen_calls: set[str] = set()
    file_urls: set[str] = set()
    has_user = False
    total_part_bytes = 0
    for index, message in enumerate(messages):
        if not isinstance(message, dict):
            raise SessionMigrateError("ZCode bundle contains a non-object message")
        message_id = string(message.get("id"))
        if (
            not message_id
            or message.get("sequence") != index
            or message_id in known_ids
            or not _non_negative_int(message.get("time_created"))
            or not _non_negative_int(message.get("time_updated"))
        ):
            raise SessionMigrateError("ZCode bundle message chain is not contiguous")
        data = message.get("data")
        if not isinstance(data, dict):
            raise SessionMigrateError("ZCode bundle message has no data payload")
        role = string(data.get("role"))
        if role not in {"user", "assistant"}:
            raise SessionMigrateError("ZCode bundle message has an unsupported role")
        has_user = has_user or role == "user"
        encoded = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode()
        if len(encoded) > MAX_MESSAGE_BYTES:
            raise SessionMigrateError("ZCode bundle message exceeds the safety limit")
        parts = message.get("parts")
        if not isinstance(parts, list) or len(parts) > MAX_NATIVE_PARTS:
            raise SessionMigrateError("ZCode bundle message has invalid parts")
        # The message joins the known chain only after its parent reference is
        # validated, so a message cannot name itself as its own parent.
        _validate_message_data(data, role, message, known_ids, session_row)
        known_ids.add(message_id)
        for part_index, part in enumerate(parts):
            if not isinstance(part, dict):
                raise SessionMigrateError("ZCode bundle contains a non-object part")
            part_id = string(part.get("id"))
            if (
                not part_id
                or part.get("sequence") != part_index
                or part_id in known_part_ids
                or not _non_negative_int(part.get("time_created"))
                or not _non_negative_int(part.get("time_updated"))
            ):
                raise SessionMigrateError("ZCode bundle part chain is not contiguous")
            known_part_ids.add(part_id)
            part_data = part.get("data")
            if not isinstance(part_data, dict):
                raise SessionMigrateError("ZCode bundle part has no data payload")
            encoded = json.dumps(part_data, ensure_ascii=False, separators=(",", ":")).encode()
            total_part_bytes += len(encoded)
            if len(encoded) > MAX_MESSAGE_BYTES or total_part_bytes > MAX_CHAIN_BYTES:
                raise SessionMigrateError("ZCode bundle message history exceeds the safety limit")
            file_urls.update(_validate_generated_part(part_data, role, seen_calls))
    if not has_user:
        raise SessionMigrateError("ZCode bundle has no resumable user context")
    return file_urls


def _validate_message_data(
    data: dict[str, Any],
    role: str,
    message: dict[str, Any],
    known_ids: set[str],
    session_row: dict[str, Any],
) -> None:
    time = data.get("time")
    if not isinstance(time, dict) or not _non_negative_int(time.get("created")):
        raise SessionMigrateError("ZCode bundle message time is invalid")
    if time["created"] != message.get("time_created"):
        raise SessionMigrateError("ZCode bundle message time does not match its row")
    if not string(data.get("agent")):
        raise SessionMigrateError("ZCode bundle message agent is missing")
    if role == "user":
        selection = data.get("modelSelection")
        if (
            not isinstance(selection, dict)
            or not string(selection.get("providerId"))
            or not string(selection.get("modelId"))
        ):
            raise SessionMigrateError("ZCode bundle user message has no model selection")
        if not isinstance(data.get("model"), dict):
            raise SessionMigrateError("ZCode bundle user message has no legacy model object")
        return
    if time.get("completed") is not None and time["completed"] < time["created"]:
        raise SessionMigrateError("ZCode bundle assistant completion time is invalid")
    parent = string(data.get("parentID"))
    if not parent or (parent not in known_ids and not parent.startswith("msg_zm_root_")):
        raise SessionMigrateError("ZCode bundle assistant message is missing its parent ID")
    path = data.get("path")
    if (
        not string(data.get("modelId"))
        or not string(data.get("providerId"))
        or data.get("mode") != "build"
        or not isinstance(path, dict)
        or path.get("cwd") != session_row["directory"]
        or path.get("root") != session_row["directory"]
        or not _is_finite_number(data.get("cost"))
    ):
        raise SessionMigrateError("ZCode bundle assistant message has invalid runtime metadata")
    _validate_tokens(data.get("tokens"))
    if data.get("finish") not in {"stop", "tool-calls"}:
        raise SessionMigrateError("ZCode bundle assistant finish reason is invalid")


def _validate_generated_part(
    part_data: dict[str, Any], role: str, seen_calls: set[str]
) -> set[str]:
    part_type = string(part_data.get("type"))
    if part_type == "text":
        if not isinstance(part_data.get("text"), str):
            raise SessionMigrateError("ZCode bundle text part is invalid")
        _validate_required_time(part_data.get("time"))
        return set()
    if part_type == "tool":
        call_id = string(part_data.get("callID"))
        if not call_id or not string(part_data.get("tool")):
            raise SessionMigrateError("ZCode bundle tool part is invalid")
        if role != "assistant":
            raise SessionMigrateError("ZCode bundle tool part is not on an assistant message")
        if call_id in seen_calls:
            raise SessionMigrateError("ZCode bundle repeats a tool call ID")
        seen_calls.add(call_id)
        state = part_data.get("state")
        if not isinstance(state, dict) or not isinstance(state.get("input"), dict):
            raise SessionMigrateError("ZCode bundle tool part state is invalid")
        status = string(state.get("status"))
        if status == "completed":
            if not isinstance(state.get("output"), str) or not string(state.get("title")):
                raise SessionMigrateError("ZCode bundle completed tool state is invalid")
        elif status == "error":
            if not isinstance(state.get("error"), str):
                raise SessionMigrateError("ZCode bundle tool error state is invalid")
        elif status == "running":
            if not string(state.get("title")):
                raise SessionMigrateError("ZCode bundle running tool state is invalid")
        else:
            raise SessionMigrateError("ZCode bundle tool part status is unsupported")
        _validate_required_time(state.get("time"))
        return set()
    if part_type == "compaction":
        if not isinstance(part_data.get("auto"), bool):
            raise SessionMigrateError("ZCode bundle compaction part is invalid")
        _validate_required_time(part_data.get("time"))
        return set()
    if part_type == "file":
        url = string(part_data.get("url"))
        if (
            role != "user"
            or string(part_data.get("mime")) not in ZCODE_IMAGE_MEDIA_TYPES
            or not url
        ):
            raise SessionMigrateError("ZCode bundle file part is invalid")
        return {url}
    raise SessionMigrateError(
        f"ZCode bundle has an unsupported part type: {part_type or 'unknown'}"
    )


def _validate_artifacts(
    artifacts: list[Any], session_row: dict[str, Any], file_urls: set[str]
) -> None:
    seen_ids: set[str] = set()
    seen_folded_ids: set[str] = set()
    for artifact in artifacts:
        if not isinstance(artifact, dict):
            raise SessionMigrateError("ZCode bundle artifact is invalid")
        artifact_id = string(artifact.get("id"))
        mime = string(artifact.get("mime"))
        encoded = string(artifact.get("data"))
        folded_id = artifact_id.casefold() if artifact_id else ""
        if (
            not artifact_id
            or not _ARTIFACT_ID.fullmatch(artifact_id)
            or folded_id in _WINDOWS_DEVICE_NAMES
            or artifact_id in seen_ids
            or folded_id in seen_folded_ids
        ):
            raise SessionMigrateError("ZCode bundle artifact IDs are invalid")
        seen_ids.add(artifact_id)
        seen_folded_ids.add(folded_id)
        if mime not in ZCODE_IMAGE_MEDIA_TYPES or not encoded:
            raise SessionMigrateError("ZCode bundle artifact media type is unsupported")
        if len(encoded) > (MAX_IMAGE_BYTES * 4 // 3 + 4):
            raise SessionMigrateError("ZCode bundle artifact exceeds the safety limit")
        try:
            decoded = base64.b64decode(encoded, validate=True)
        except ValueError as exc:
            raise SessionMigrateError("ZCode bundle artifact is not valid base64") from exc
        if len(decoded) > MAX_IMAGE_BYTES:
            raise SessionMigrateError("ZCode bundle artifact exceeds the safety limit")
    expected_urls = {
        f"{ZCODE_ARTIFACT_SCHEME}{session_row['id']}/{artifact_id}" for artifact_id in seen_ids
    }
    if file_urls != expected_urls:
        raise SessionMigrateError("ZCode bundle file parts do not match its artifacts")


@contextmanager
def _read_database(path: Path) -> Iterator[sqlite3.Connection]:
    _validate_database_file(path)
    uri = f"file:{quote(str(path), safe='/')}?mode=ro"
    try:
        db = sqlite3.connect(uri, uri=True, timeout=5)
    except sqlite3.Error as exc:
        raise SessionMigrateError("cannot open the ZCode session database") from exc
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        _authorize_trusted_schema(db)
        _validate_schema(db)
        yield db
    except sqlite3.Error as exc:
        raise SessionMigrateError("cannot read the ZCode session database") from exc
    finally:
        with suppress(sqlite3.Error):
            db.rollback()
        db.close()


@contextmanager
def _read_tasks_database(path: Path) -> Iterator[sqlite3.Connection]:
    _validate_database_file(path)
    uri = f"file:{quote(str(path), safe='/')}?mode=ro"
    try:
        db = sqlite3.connect(uri, uri=True, timeout=5)
    except sqlite3.Error as exc:
        raise SessionMigrateError("cannot open the ZCode task index") from exc
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN")
        _validate_tasks_schema(db)
        yield db
    except sqlite3.Error as exc:
        raise SessionMigrateError("cannot read the ZCode task index") from exc
    finally:
        with suppress(sqlite3.Error):
            db.rollback()
        db.close()


@contextmanager
def _snapshot_database(path: Path) -> Iterator[Path]:
    """Copy the live WAL-backed store through one consistent SQLite backup."""

    _validate_database_file(path)
    with tempfile.TemporaryDirectory(prefix="session-migrate-zcode-snapshot-") as directory:
        target = Path(directory) / "snapshot.db"
        uri = f"file:{quote(str(path), safe='/')}?mode=ro"
        origin: sqlite3.Connection | None = None
        destination: sqlite3.Connection | None = None
        try:
            origin = sqlite3.connect(uri, uri=True, timeout=5)
            origin.execute("PRAGMA trusted_schema=OFF")
            destination = sqlite3.connect(target)
            origin.backup(destination)
        except (OSError, sqlite3.Error) as exc:
            raise SessionMigrateError("cannot make a consistent ZCode database snapshot") from exc
        finally:
            # ``with sqlite3.connect`` only ends a transaction; both handles
            # must be closed before the temporary snapshot can be unlinked.
            if destination is not None:
                destination.close()
            if origin is not None:
                origin.close()
        yield target


def _validate_database_file(path: Path, label: str = "session database") -> None:
    try:
        info = path.lstat()
    except OSError as exc:
        raise SessionMigrateError(f"cannot inspect the ZCode {label}") from exc
    if not stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
        raise SessionMigrateError("ZCode session database is not a regular non-symlink file")
    if info.st_size > MAX_DATABASE_BYTES:
        raise SessionMigrateError("ZCode session database exceeds the safety limit")


def _authorize_trusted_schema(db: sqlite3.Connection) -> None:
    """Allow only the pinned official schema before any user object is used.

    Older SQLite cannot read ``sqlite_schema`` while ``trusted_schema=OFF``
    because the official JSON-expression index uses ``json_extract``.  Trust is
    therefore enabled first for the metadata-only inventory query; every row
    is then checked before any user table, view, index, or trigger is accessed.
    Automatic indexes carry no SQL, the one JSON-expression index is pinned
    verbatim, and every table, index, or trigger must match a reviewed digest.
    Views and any unknown object kind are rejected before trust can reach user
    objects, so only the fully pinned official schema proceeds.
    """

    db.execute("PRAGMA trusted_schema=ON")
    rows = db.execute(
        "SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY type, name"
    ).fetchall()
    for kind, name, table, sql in rows:
        if kind == "index" and sql is None:
            if not isinstance(name, str) or not name.startswith("sqlite_autoindex_"):
                raise SessionMigrateError(
                    "ZCode session database has an unrecognized schema object"
                )
            continue
        if (kind, name, table, sql) == _OFFICIAL_JSON_EXPRESSION_INDEX:
            continue
        if kind not in {"table", "index", "trigger"} or not all(
            isinstance(value, str) for value in (kind, name, table, sql)
        ):
            raise SessionMigrateError("ZCode session database has an unsupported schema object")
        digest = hashlib.sha256("\0".join((kind, name, table, sql)).encode()).hexdigest()
        if digest not in _OFFICIAL_SCHEMA_OBJECT_DIGESTS:
            raise SessionMigrateError("ZCode session database schema does not match pinned build")


def _validate_schema(db: sqlite3.Connection) -> None:
    for table, expected in _TABLE_COLUMNS.items():
        rows = db.execute(f'PRAGMA table_info("{table}")').fetchall()
        if tuple(row[1] for row in rows) != expected:
            raise SessionMigrateError(
                f"ZCode session database schema does not match {PINNED_ZCODE_VERSION}"
            )
    migrations = db.execute("SELECT id, checksum FROM schema_migration ORDER BY id").fetchall()
    if tuple((row[0], str(row[1])) for row in migrations) != ZCODE_MIGRATIONS:
        raise SessionMigrateError(
            f"ZCode session database migrations do not match {PINNED_ZCODE_VERSION}"
        )


def _validate_tasks_schema(db: sqlite3.Connection) -> None:
    rows = db.execute("PRAGMA table_info(tasks)").fetchall()
    columns = {row[1] for row in rows}
    missing = _TASKS_REQUIRED_COLUMNS - columns
    if missing:
        raise SessionMigrateError(f"ZCode task index schema is missing columns: {sorted(missing)}")


def _only_visible_id(db: sqlite3.Connection) -> str:
    rows = db.execute(
        """
        SELECT id FROM session
        WHERE time_deleted IS NULL
          AND NOT EXISTS(SELECT 1 FROM session_purge WHERE session_id = session.id)
        ORDER BY time_updated DESC, id LIMIT 2
        """
    ).fetchall()
    if not rows:
        raise SessionMigrateError("ZCode session database has no visible sessions")
    if len(rows) != 1:
        raise SessionMigrateError("ZCode shared database requires an explicit session ID")
    return normalized_session_id(_required_text(rows[0][0], "ZCode session ID"))


def _read_native_session(db: sqlite3.Connection, session_id: str) -> _NativeSession:
    row = db.execute(
        """
        SELECT parent_id, directory, title, version, task_type,
               time_created, time_updated, time_deleted, last_outcome
        FROM session WHERE id = ?
        """,
        (session_id,),
    ).fetchone()
    if row is None:
        raise SessionMigrateError("ZCode session ID is not present in the selected store")
    if (
        row[7] is not None
        or db.execute("SELECT 1 FROM session_purge WHERE session_id = ?", (session_id,)).fetchone()
    ):
        raise SessionMigrateError("ZCode session is deleted and cannot be migrated")
    cwd = _required_text(row[1], "ZCode working directory")
    if not Path(cwd).is_absolute():
        raise SessionMigrateError("ZCode working directory is not absolute")
    task_type = string(row[4]) or "interactive"
    if task_type not in _SESSION_TASK_TYPES:
        raise SessionMigrateError("ZCode session task type is unsupported")
    created = _required_epoch(row[5], "ZCode session time_created")
    updated = _required_epoch(row[6], "ZCode session time_updated")
    if updated < created:
        raise SessionMigrateError("ZCode session timestamps are out of order")
    message_rows = db.execute(
        """
        SELECT id, sequence, time_created, data FROM message WHERE session_id = ?
        ORDER BY sequence IS NULL, sequence, time_created, rowid
        """,
        (session_id,),
    ).fetchall()
    part_rows = db.execute(
        """
        SELECT id, message_id, sequence, data FROM part WHERE session_id = ?
        ORDER BY message_id, sequence IS NULL, sequence, time_created, id
        """,
        (session_id,),
    ).fetchall()
    if len(message_rows) > MAX_NATIVE_MESSAGES or len(part_rows) > MAX_NATIVE_PARTS:
        raise SessionMigrateError("ZCode session history exceeds the safety limit")
    decoded_messages: list[tuple[str, int, int, dict[str, Any]]] = []
    null_sequence_messages = 0
    total_bytes = 0
    for message_id, sequence, time_created, raw_data in message_rows:
        if not isinstance(sequence, int):
            null_sequence_messages += 1
        data = _decode_row_json(raw_data, "ZCode message")
        encoded = raw_data.encode()
        total_bytes += len(encoded)
        if len(encoded) > MAX_MESSAGE_BYTES or total_bytes > MAX_CHAIN_BYTES:
            raise SessionMigrateError("ZCode session history exceeds the message safety limit")
        decoded_messages.append(
            (
                message_id,
                sequence if isinstance(sequence, int) else -1,
                _required_epoch(time_created, "ZCode message time_created"),
                data,
            )
        )
    known_message_ids = {message_id for message_id, _s, _t, _d in decoded_messages}
    decoded_parts: list[tuple[str, str, int, dict[str, Any]]] = []
    null_sequence_parts = 0
    total_part_bytes = 0
    for part_id, message_id, sequence, raw_data in part_rows:
        if message_id not in known_message_ids:
            raise SessionMigrateError("ZCode part references an unknown message")
        if not isinstance(sequence, int):
            null_sequence_parts += 1
        encoded = raw_data.encode()
        total_part_bytes += len(encoded)
        if len(encoded) > MAX_MESSAGE_BYTES or total_part_bytes > MAX_CHAIN_BYTES:
            raise SessionMigrateError("ZCode session history exceeds the part safety limit")
        decoded_parts.append(
            (
                part_id,
                message_id,
                sequence if isinstance(sequence, int) else -1,
                _decode_row_json(raw_data, "ZCode part"),
            )
        )
    snapshot = {
        "session": {
            "id": session_id,
            "directory": cwd,
            "title": row[2],
            "version": row[3],
            "task_type": task_type,
            "parent_id": row[0],
            "time_created": created,
            "time_updated": updated,
        },
        "messages": [
            {"id": message_id, "sequence": sequence, "data": data}
            for message_id, sequence, _time, data in decoded_messages
        ],
        "parts": [
            {"id": part_id, "message_id": message_id, "sequence": sequence, "data": data}
            for part_id, message_id, sequence, data in decoded_parts
        ],
    }
    snapshot_bytes = json.dumps(
        snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode()
    return _NativeSession(
        session_id=session_id,
        cwd=Path(cwd),
        title=string(row[2]),
        created_ms=created,
        updated_ms=updated,
        cli_version=string(row[3]),
        task_type=task_type,
        parent_id=string(row[0]),
        message_rows=tuple(decoded_messages),
        part_rows=tuple(decoded_parts),
        null_sequence_messages=null_sequence_messages,
        null_sequence_parts=null_sequence_parts,
        snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest(),
    )


def _decode_row_json(raw: Any, description: str) -> dict[str, Any]:
    if not isinstance(raw, str):
        raise SessionMigrateError(f"{description} has invalid JSON storage")
    try:
        value = json.loads(
            raw,
            object_pairs_hook=_unique_object,
            parse_constant=_reject_json_constant,
        )
        _validate_json_shape(value)
    except (json.JSONDecodeError, RecursionError, ValueError) as exc:
        raise SessionMigrateError(f"{description} is not valid JSON") from exc
    if not isinstance(value, dict):
        raise SessionMigrateError(f"{description} is not a JSON object")
    return value


def _message_created_ms(message_data: dict[str, Any], row_created: int, fallback: int) -> int:
    time = message_data.get("time")
    if isinstance(time, dict) and _non_negative_int(time.get("created")):
        return time["created"]
    if _non_negative_int(row_created):
        return row_created
    return fallback


def _part_timestamp(part_data: dict[str, Any], fallback: str) -> str:
    time = part_data.get("time")
    if isinstance(time, dict) and _non_negative_int(time.get("start")):
        return _timestamp_text(time["start"])
    state = part_data.get("state")
    if isinstance(state, dict):
        state_time = state.get("time")
        if isinstance(state_time, dict) and _non_negative_int(state_time.get("start")):
            return _timestamp_text(state_time["start"])
    return fallback


def _reasoning_payload(part_data: dict[str, Any]) -> dict[str, Any]:
    payload: dict[str, Any] = {"private": True}
    metadata = part_data.get("metadata")
    anthropic = metadata.get("anthropic") if isinstance(metadata, dict) else None
    signature = string(anthropic.get("signature")) if isinstance(anthropic, dict) else None
    if signature:
        payload["signature"] = signature
    return payload


def _compaction_text(
    message_data: dict[str, Any], parts: list[tuple[str, int, dict[str, Any]]]
) -> str | None:
    text = "\n".join(
        string(part.get("text")) or "" for _pid, _seq, part in parts if part.get("type") == "text"
    ).strip()
    if text:
        return text
    summary = message_data.get("summary")
    if isinstance(summary, dict):
        return string(summary.get("body"))
    return None


@dataclass(frozen=True, slots=True)
class _PendingToolEvent:
    event: Event
    part_index: int
    event_index: int
    source_index: int | None


def _tool_part_source_indices(part_data: dict[str, Any]) -> tuple[int | None, int | None]:
    state = part_data.get("state")
    metadata = state.get("metadata") if isinstance(state, dict) else None
    if not isinstance(metadata, dict):
        return None, None
    return (
        _bounded_tool_source_index(metadata.get(_TOOL_CALL_INDEX_KEY)),
        _bounded_tool_source_index(metadata.get(_TOOL_RESULT_INDEX_KEY)),
    )


def _bounded_tool_source_index(value: Any) -> int | None:
    if not _non_negative_int(value) or value > _MAX_TOOL_SOURCE_INDEX:
        return None
    return value


def _tool_event_order_key(event: Event, part_index: int, event_index: int) -> tuple[int, int, int]:
    """Order reconstructed tool events by native times and stable part positions.

    Ties keep the native part and sub-event order instead of inventing a
    call-before-result reorder when timestamps are identical.
    """

    return (_epoch_ms(event.timestamp), part_index, event_index)


def _append_ordered_tool_events(
    events: list[Event],
    pending: list[_PendingToolEvent],
) -> None:
    """Order one contiguous assistant tool run without mixing ordering sources.

    Writer-emitted source indices are used only when every pending event has a
    valid index and the call/result source indices are unique.  An opaque
    running/status event borrows its call's index and sorts at its stable
    subevent position.  Otherwise the whole run falls back to timestamp and
    native part order.
    """

    if not pending:
        return
    source_events = [item for item in pending if item.event.kind != EventKind.OPAQUE]
    hints_valid = all(item.source_index is not None for item in pending)
    if hints_valid:
        source_indices = [item.source_index for item in source_events]
        hints_valid = len(source_indices) == len(set(source_indices))
    if hints_valid:
        pending.sort(
            key=lambda item: (
                item.source_index if item.source_index is not None else 0,
                item.event_index,
                item.part_index,
            )
        )
    else:
        pending.sort(
            key=lambda item: _tool_event_order_key(item.event, item.part_index, item.event_index)
        )
    events.extend(item.event for item in pending)
    pending.clear()


def _tool_part_events(
    part_data: dict[str, Any], provenance: Provenance, timestamp: str
) -> list[Event]:
    call_id = string(part_data.get("callID"))
    tool_name = string(part_data.get("tool"))
    state = part_data.get("state") if isinstance(part_data.get("state"), dict) else {}
    result = [
        Event(
            EventKind.TOOL_CALL,
            provenance,
            role=Role.ASSISTANT,
            timestamp=timestamp,
            tool_name=tool_name,
            tool_call_id=call_id,
            payload={"input": state.get("input", {})},
        )
    ]
    status = string(state.get("status"))
    if status not in {"completed", "error"}:
        result.append(_opaque_event(provenance, timestamp, f"zcode_tool_{status or 'unknown'}"))
        return result
    state_time = state.get("time")
    end_ms = state_time.get("end") if isinstance(state_time, dict) else None
    end_timestamp = _timestamp_text(end_ms) if _non_negative_int(end_ms) else timestamp
    text = string(state.get("output")) if status == "completed" else string(state.get("error"))
    return result + [
        Event(
            EventKind.TOOL_RESULT,
            provenance,
            role=Role.TOOL,
            timestamp=end_timestamp,
            text=text,
            tool_name=tool_name,
            tool_call_id=call_id,
            payload={"is_error": status == "error"},
        )
    ]


def _file_part_events(
    part_data: dict[str, Any],
    provenance: Provenance,
    timestamp: str,
    database: Path,
    session_id: str,
) -> list[Event]:
    events: list[Event] = []
    url = string(part_data.get("url"))
    mime = string(part_data.get("mime"))
    image_url = _resolve_file_image(url, mime, database, session_id)
    if image_url is not None:
        events.append(
            Event(
                EventKind.CONTEXT,
                provenance,
                role=Role.USER,
                timestamp=timestamp,
                payload={"block_type": "image", "image_url": image_url},
            )
        )
    else:
        document = _resolve_file_document(url, mime, database)
        if document is None:
            events.append(_opaque_event(provenance, timestamp, "zcode_nonportable_file"))
        else:
            name, media_type, data = document
            events.append(
                Event(
                    EventKind.CONTEXT,
                    provenance,
                    role=Role.USER,
                    timestamp=timestamp,
                    payload={
                        "block_type": "document",
                        "name": name,
                        "mime": media_type,
                        "data": data,
                    },
                )
            )
    if part_data.get("source") is not None:
        events.append(_opaque_event(provenance, timestamp, "zcode_file_source_metadata"))
    return events


def _resolve_file_document(
    url: str | None, mime: str | None, database: Path
) -> tuple[str, str, str] | None:
    """Resolve a native pasted-text part into a portable document block.

    ZCode stores pasted text as a ``file`` part whose ``url`` is an absolute
    path below its own paste-attachment directory.  The path is resolved
    against the real ``.zcode`` root (not the reader's database snapshot), must
    stay inside that root after symlinks are followed, and must be a small
    regular file; every other case falls back to the caller's opaque
    projection so a missing or hostile path cannot break a read.
    """

    if not url or mime not in ZCODE_DOCUMENT_MEDIA_TYPES or "\x00" in url:
        return None
    candidate = Path(url)
    if not candidate.is_absolute():
        return None
    name = candidate.name
    if not name:
        return None
    try:
        resolved = candidate.resolve(strict=True)
    except (OSError, RuntimeError):
        return None
    if not resolved.is_relative_to(home_root(database).resolve()):
        return None
    try:
        info = resolved.stat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_ATTACHMENT_BYTES:
            return None
        with resolved.open("rb") as handle:
            data = handle.read(MAX_ATTACHMENT_BYTES + 1)
    except OSError:
        return None
    if len(data) > MAX_ATTACHMENT_BYTES:
        return None
    return name, mime, base64.b64encode(data).decode("ascii")


def _resolve_file_image(
    url: str | None, mime: str | None, database: Path, session_id: str
) -> str | None:
    """Resolve a native artifact file part into a portable data image."""

    if not url or mime not in ZCODE_IMAGE_MEDIA_TYPES:
        return None
    prefix = f"{ZCODE_ARTIFACT_SCHEME}{session_id}/"
    if not url.startswith(prefix):
        return None
    artifact_id = url[len(prefix) :]
    if (
        not artifact_id
        or "\x00" in artifact_id
        or "/" in artifact_id
        or "\\" in artifact_id
        or ".." in artifact_id
    ):
        return None
    base = (artifacts_root(database) / session_id).resolve()
    candidate = base / artifact_id
    try:
        resolved = candidate.resolve(strict=True)
    except (OSError, RuntimeError):
        return None
    if not resolved.is_relative_to(base):
        return None
    try:
        info = resolved.stat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_IMAGE_BYTES:
            return None
        with resolved.open("rb") as handle:
            data = handle.read(MAX_IMAGE_BYTES + 1)
    except OSError:
        return None
    if len(data) > MAX_IMAGE_BYTES:
        return None
    return f"data:{mime};base64,{base64.b64encode(data).decode('ascii')}"


def _session_exists(database: Path, session_id: str) -> bool:
    with _read_database(database) as db:
        return bool(db.execute("SELECT 1 FROM session WHERE id = ?", (session_id,)).fetchone())


def _upsert_task_row(tasks: Path, task: dict[str, Any]) -> None:
    try:
        db = sqlite3.connect(tasks, timeout=30)
    except sqlite3.Error as exc:
        raise SessionMigrateError("cannot open the ZCode task index") from exc
    try:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA busy_timeout=30000")
        db.execute("BEGIN IMMEDIATE")
        _validate_tasks_schema(db)
        db.execute(
            """
            INSERT INTO tasks
              (workspace_key, workspace_path, workspace_identity, task_id, title,
               task_status, provider, mode, model, migration_source,
               forked_from_task_id, created_at, updated_at, unread_at,
               meta_json, searchable_text)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(workspace_key, task_id) DO UPDATE SET
              workspace_path = excluded.workspace_path,
              workspace_identity = excluded.workspace_identity,
              title = CASE WHEN tasks.title_overridden = 1
                THEN tasks.title ELSE excluded.title END,
              task_status = excluded.task_status,
              provider = excluded.provider,
              mode = excluded.mode,
              model = excluded.model,
              migration_source = NULL,
              forked_from_task_id = excluded.forked_from_task_id,
              created_at = MIN(tasks.created_at, excluded.created_at),
              updated_at = MAX(tasks.updated_at, excluded.updated_at),
              unread_at = tasks.unread_at,
              searchable_text = CASE
                WHEN tasks.updated_at > excluded.updated_at
                THEN tasks.searchable_text ELSE excluded.searchable_text END,
              meta_json = excluded.meta_json
            """,
            (
                task["workspace_key"],
                task["workspace_path"],
                task["workspace_identity"],
                task["task_id"],
                task["title"],
                task["task_status"],
                task["provider"],
                task["mode"],
                task["model"],
                task["forked_from_task_id"],
                task["created_at"],
                task["updated_at"],
                task["unread_at"],
                task["meta_json"],
                task["searchable_text"],
            ),
        )
        db.commit()
    except SessionMigrateError:
        db.rollback()
        raise
    except sqlite3.Error as exc:
        db.rollback()
        raise SessionMigrateError("cannot install the ZCode task index row") from exc
    finally:
        db.close()


def _load_task_row(db: sqlite3.Connection, task: dict[str, Any]) -> dict[str, Any] | None:
    """Snapshot the existing task-index row for a bundle, if one exists."""

    cursor = db.execute(
        "SELECT * FROM tasks WHERE workspace_key = ? AND task_id = ?",
        (task["workspace_key"], task["task_id"]),
    )
    row = cursor.fetchone()
    if row is None:
        return None
    columns = [description[0] for description in cursor.description]
    return dict(zip(columns, row, strict=True))


def _restore_task_row(tasks: Path, task: dict[str, Any], snapshot: dict[str, Any] | None) -> None:
    """Undo ``_upsert_task_row`` after a compensated install failure.

    A snapshot row is written back verbatim; a row this install created is
    deleted.  Compensation failures raise, but install callers already
    suppress them so the original failure is reported.
    """

    try:
        db = sqlite3.connect(tasks, timeout=30)
    except sqlite3.Error as exc:
        raise SessionMigrateError("cannot open the ZCode task index") from exc
    try:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA busy_timeout=30000")
        db.execute("BEGIN IMMEDIATE")
        if snapshot is None:
            db.execute(
                "DELETE FROM tasks WHERE workspace_key = ? AND task_id = ?",
                (task["workspace_key"], task["task_id"]),
            )
        else:
            columns = sorted(snapshot)
            placeholders = ", ".join("?" for _ in columns)
            names = ", ".join(columns)
            db.execute(
                f"INSERT OR REPLACE INTO tasks ({names}) VALUES ({placeholders})",
                tuple(snapshot[column] for column in columns),
            )
        db.commit()
    except sqlite3.Error as exc:
        db.rollback()
        raise SessionMigrateError("cannot restore the ZCode task index row") from exc
    finally:
        db.close()


def _insert_session_rows(database: Path, parsed: ParsedZcodeBundle) -> None:
    try:
        db = sqlite3.connect(database, timeout=30)
    except sqlite3.Error as exc:
        raise SessionMigrateError("cannot open the ZCode target database") from exc
    try:
        db.execute("PRAGMA busy_timeout=30000")
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("BEGIN IMMEDIATE")
        _authorize_trusted_schema(db)
        _validate_schema(db)
        session = parsed.session
        if db.execute("SELECT 1 FROM session WHERE id = ?", (session["id"],)).fetchone():
            raise SessionMigrateError("refusing to overwrite an existing ZCode session")
        db.execute(
            """
            INSERT INTO session(
              id, project_id, workspace_id, slug, directory, path, title, version,
              time_created, time_updated, task_type, title_source, trace_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                session["id"],
                session["project_id"],
                session["workspace_id"],
                session["slug"],
                session["directory"],
                session["path"],
                session["title"],
                session["version"],
                session["time_created"],
                session["time_updated"],
                session["task_type"],
                session["title_source"],
                session["trace_id"],
            ),
        )
        db.executemany(
            """
            INSERT INTO message(id, session_id, time_created, time_updated, data, sequence)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    message["id"],
                    session["id"],
                    message["time_created"],
                    message["time_updated"],
                    json.dumps(message["data"], ensure_ascii=False, separators=(",", ":")),
                    message["sequence"],
                )
                for message in parsed.messages
            ],
        )
        db.executemany(
            """
            INSERT INTO part(id, message_id, session_id, time_created, time_updated, data, sequence)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    part["id"],
                    message["id"],
                    session["id"],
                    part["time_created"],
                    part["time_updated"],
                    json.dumps(part["data"], ensure_ascii=False, separators=(",", ":")),
                    part["sequence"],
                )
                for message in parsed.messages
                for part in message["parts"]
            ],
        )
        db.commit()
    except SessionMigrateError:
        db.rollback()
        raise
    except sqlite3.Error as exc:
        db.rollback()
        raise SessionMigrateError("cannot install the ZCode session transaction") from exc
    finally:
        db.close()


def _delete_session_rows(database: Path, session_id: str) -> None:
    try:
        db = sqlite3.connect(database, timeout=30)
    except sqlite3.Error as exc:
        raise SessionMigrateError("cannot open the ZCode target database") from exc
    try:
        db.execute("PRAGMA busy_timeout=30000")
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("BEGIN IMMEDIATE")
        _authorize_trusted_schema(db)
        db.execute("DELETE FROM session WHERE id = ?", (session_id,))
        db.commit()
    except SessionMigrateError:
        db.rollback()
        raise
    except sqlite3.Error as exc:
        db.rollback()
        raise SessionMigrateError(
            f"cannot remove the partially imported ZCode session {session_id}"
        ) from exc
    finally:
        db.close()


def _validate_required_time(value: Any) -> None:
    if not isinstance(value, dict) or not _non_negative_int(value.get("start")):
        raise SessionMigrateError("ZCode bundle part time is invalid")
    end = value.get("end")
    if end is not None and (not _non_negative_int(end) or end < value["start"]):
        raise SessionMigrateError("ZCode bundle part time is invalid")


def _validate_tokens(value: Any) -> None:
    if not isinstance(value, dict):
        raise SessionMigrateError("ZCode bundle assistant message has invalid token metadata")
    cache = value.get("cache")
    if (
        not all(_is_finite_number(value.get(field)) for field in ("input", "output", "reasoning"))
        or not isinstance(cache, dict)
        or not all(_is_finite_number(cache.get(field)) for field in ("read", "write"))
    ):
        raise SessionMigrateError("ZCode bundle assistant message has invalid token metadata")


def _opaque_event(provenance: Provenance, timestamp: str, reason: str) -> Event:
    return Event(
        EventKind.OPAQUE,
        provenance,
        timestamp=timestamp,
        payload={"reason": reason},
    )


def _required_text(value: Any, description: str) -> str:
    result = string(value)
    if not result:
        raise SessionMigrateError(f"{description} is missing")
    return result


def _required_epoch(value: Any, description: str) -> int:
    if not _non_negative_int(value):
        raise SessionMigrateError(f"{description} is invalid")
    return value


def _non_negative_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _is_finite_number(value: Any) -> bool:
    if type(value) is int:
        return True
    return type(value) is float and value == value and abs(value) != float("inf")


def _epoch_ms(value: str | None) -> int:
    timestamp = valid_rfc3339(value)
    if not timestamp:
        return int(datetime.now(UTC).timestamp() * 1000)
    return int(datetime.fromisoformat(timestamp.replace("Z", "+00:00")).timestamp() * 1000)


def _timestamp_text(value: int) -> str:
    return (
        datetime.fromtimestamp(value / 1000, UTC)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def _omission_key(event: Event) -> str:
    if event.kind == EventKind.MESSAGE:
        return f"message:{event.role.value if event.role else 'unknown'}"
    if event.kind == EventKind.OPAQUE:
        reason = string(event.payload.get("reason"))
        return f"opaque:{reason}" if reason else "opaque"
    return event.kind.value


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key")
        result[key] = value
    return result


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"non-standard JSON constant: {value}")


def _validate_json_shape(value: Any) -> None:
    stack: list[tuple[Any, int]] = [(value, 1)]
    nodes = 0
    while stack:
        current, depth = stack.pop()
        nodes += 1
        if depth > MAX_JSON_DEPTH or nodes > MAX_JSON_NODES:
            raise ValueError("JSON structure exceeds safety limits")
        if isinstance(current, dict):
            stack.extend((item, depth + 1) for item in current.values())
        elif isinstance(current, list):
            stack.extend((item, depth + 1) for item in current)


def _absolute(path: Path) -> Path:
    return Path(os.path.abspath(path.expanduser()))


def _ensure_private_directory(path: Path) -> None:
    missing: list[Path] = []
    cursor = path
    while not os.path.lexists(cursor):
        missing.append(cursor)
        if cursor.parent == cursor:
            break
        cursor = cursor.parent
    if os.path.lexists(cursor):
        info = cursor.lstat()
        if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
            raise SessionMigrateError("ZCode target root has an unsafe existing prefix")
    for directory in reversed(missing):
        try:
            directory.mkdir(mode=0o700)
        except FileExistsError:
            info = directory.lstat()
            if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
                raise SessionMigrateError(
                    "ZCode target root has an unsafe existing prefix"
                ) from None


def _check_safe_existing_prefix(path: Path) -> None:
    cursor = path
    while not os.path.lexists(cursor):
        if cursor.parent == cursor:
            return
        cursor = cursor.parent
    info = cursor.lstat()
    if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
        raise SessionMigrateError("ZCode target root has an unsafe existing prefix")


def _fsync_directory(path: Path) -> None:
    # Windows cannot os.open() a directory, so no directory flush is attempted
    # there, matching the shared JSONL writer's platform behavior.
    if os.name == "nt":
        return
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")

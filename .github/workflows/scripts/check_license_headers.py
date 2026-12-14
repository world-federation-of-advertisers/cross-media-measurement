# Copyright 2026 The Cross-Media Measurement Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Check that SPDX headers in newly added files include all required tags."""

import os
from pathlib import Path
import subprocess
import sys


SPDX_TAGS = (
    "SPDX-License-Identifier",
    "SPDX-FileCopyrightText",
    "SPDX-FileContributor",
)


def missing_spdx_tags(path: Path) -> list[str]:
    # Limit the search to the same file prefix as addlicense.
    with path.open("rb") as source:
        header = source.read(1000)
    if b"\0" in header:
        return []

    tags = {}
    for line in header.decode("utf-8-sig", errors="replace").splitlines():
        # Strip common comment delimiters to read tag declarations in source files.
        field = line.strip().lstrip("/*#-<!%;(").rstrip("*/->)").strip()
        name, separator, value = field.partition(":")
        if separator:
            key = name.rstrip().lower()
            tags[key] = tags.get(key) or value.strip()

    if not any(tag.lower() in tags for tag in SPDX_TAGS):
        return []
    return [tag for tag in SPDX_TAGS if not tags.get(tag.lower())]


def main(base_revision: str) -> int:
    # Apply the same ignore patterns as the shared lint action.
    excludes = [
        f":!{line}"
        for line in Path(".lintignore").read_text(encoding="utf-8").splitlines()
        if line and not line.startswith("#")
    ]
    added_files = subprocess.check_output(
        [
            "git",
            "diff",
            "--name-only",
            "--diff-filter=A",
            "--find-renames",
            "-z",
            base_revision,
            "HEAD",
            "--",
            *excludes,
        ]
    )

    status = 0
    for name in added_files.split(b"\0"):
        if not name:
            continue
        path = Path(os.fsdecode(name))
        if path.is_symlink() or not path.is_file():
            continue
        missing = missing_spdx_tags(path)
        if missing:
            print(
                f"{path}: missing SPDX header tags: {', '.join(missing)}",
                file=sys.stderr,
            )
            status = 1
    return status


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))

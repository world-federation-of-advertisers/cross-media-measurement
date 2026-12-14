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

"""Validate SPDX license headers in newly added files."""

import os
from pathlib import Path
import subprocess
import sys


SPDX_TAGS = (
    "SPDX-License-Identifier",
    "SPDX-FileCopyrightText",
    "SPDX-FileContributor",
)


def missing_spdx_tags(path: Path, apache_notice: str) -> list[str]:
    # Limit the search to the same file prefix as addlicense.
    with path.open("rb") as source:
        header = source.read(1000)
    if b"\0" in header:
        return []

    # Strip common comment delimiters for both the SPDX tags and Apache notice.
    lines = [
        line.strip().lstrip("/*#-<!%;(").rstrip("*/->)").strip()
        for line in header.decode("utf-8-sig", errors="replace").splitlines()
    ]
    known_tags = {tag.lower() for tag in SPDX_TAGS}
    tags = {}
    for line in lines:
        name, separator, value = line.partition(":")
        key = name.rstrip().lower()
        if separator and key in known_tags:
            tags[key] = tags.get(key) or value.strip()

    if not tags:
        return []
    # addlicense -s supplements the full Apache notice with a single SPDX tag.
    if tags == {"spdx-license-identifier": "Apache-2.0"}:
        header_text = " ".join(" ".join(lines).replace("https://", "http://").split())
        if apache_notice in header_text:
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

    appendix = Path("LICENSE").read_text(encoding="utf-8").split(
        "Copyright [yyyy] [name of copyright owner]", 1
    )[1]
    apache_notice = " ".join(appendix.split())

    status = 0
    for name in added_files.split(b"\0"):
        if not name:
            continue
        path = Path(os.fsdecode(name))
        if path.is_symlink() or not path.is_file():
            continue
        missing = missing_spdx_tags(path, apache_notice)
        if missing:
            print(
                f"{path}: missing SPDX header tags: {', '.join(missing)}. "
                "Use the full Apache 2.0 header or provide all three SPDX tags.",
                file=sys.stderr,
            )
            status = 1
    return status


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))

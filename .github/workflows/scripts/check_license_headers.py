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

"""Reject SPDX-only Apache 2.0 headers in newly added files."""

import os
from pathlib import Path
import subprocess
import sys


def has_spdx_only_header(path: Path, apache_notice: bytes) -> bool:
    # Limit the search to the same file prefix as addlicense.
    with path.open("rb") as source:
        header = source.read(1000)
    if b"\0" in header:
        return False

    # Strip common comment delimiters so the same check works across languages.
    lines = [
        line.strip().lstrip(b"/*#-<!%;(").rstrip(b"*/->)").strip()
        for line in header.splitlines()
    ]
    if not any(
        b" ".join(line.lower().split()) == b"spdx-license-identifier: apache-2.0"
        for line in lines
    ):
        return False

    header_text = b" ".join(b" ".join(lines).replace(b"https://", b"http://").split())
    return apache_notice not in header_text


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

    appendix = Path("LICENSE").read_bytes().split(
        b"Copyright [yyyy] [name of copyright owner]", 1
    )[1]
    apache_notice = b" ".join(appendix.split())

    status = 0
    for name in added_files.split(b"\0"):
        if not name:
            continue
        path = Path(os.fsdecode(name))
        if path.is_symlink() or not path.is_file():
            continue
        if has_spdx_only_header(path, apache_notice):
            print(
                f"{path}: use the full Apache 2.0 license header from LICENSE.",
                file=sys.stderr,
            )
            status = 1
    return status


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))

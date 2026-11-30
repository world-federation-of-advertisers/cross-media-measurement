// Copyright 2026 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package org.wfanet.measurement.edpaggregator.impressionscrub

import java.nio.ByteBuffer
import java.nio.charset.CodingErrorAction

/** Validates a bounded one-column UTF-8 CSV without retaining values in error messages. */
internal object ImpressionScrubIdList {
  const val MAX_BYTES = 16 * 1024 * 1024
  private const val MAX_ROWS = 1_000_000

  fun read(bytes: ByteArray, header: String): Set<String> {
    require(bytes.size <= MAX_BYTES) { "ID file exceeds the size limit" }
    val text =
      Charsets.UTF_8.newDecoder()
        .onMalformedInput(CodingErrorAction.REPORT)
        .onUnmappableCharacter(CodingErrorAction.REPORT)
        .decode(ByteBuffer.wrap(bytes))
        .toString()
        .removePrefix("\uFEFF")
    val lines = text.lineSequence().iterator()
    require(lines.hasNext() && field(lines.next(), 1) == header) {
      "Expected CSV header: " + header
    }
    val values = mutableSetOf<String>()
    var row = 1
    while (lines.hasNext()) {
      val line = lines.next()
      if (line.isEmpty() && !lines.hasNext()) break
      row++
      require(row <= MAX_ROWS + 1) { "ID file exceeds the row limit" }
      values += field(line, row)
    }
    require(values.isNotEmpty()) { "ID file contains no IDs" }
    return values
  }

  fun vids(values: Set<String>): Set<Long> =
    values.mapTo(mutableSetOf()) {
      val vid = it.toLongOrNull()
      require(vid != null && vid > 0 && it.all { c -> c in '0'..'9' }) {
        "VIDs must be positive 64-bit integers"
      }
      vid
    }

  private fun field(line: String, row: Int): String {
    val value =
      if (line.startsWith('"')) {
        require(line.length >= 2 && line.endsWith('"')) { "Invalid CSV at row " + row }
        buildString {
          var index = 1
          while (index < line.lastIndex) {
            val c = line[index++]
            if (c == '"') {
              require(index < line.lastIndex && line[index++] == '"') {
                "Invalid CSV at row " + row
              }
            }
            append(c)
          }
        }
      } else {
        require(',' !in line && '"' !in line) { "Expected one CSV field at row " + row }
        line
      }
    require(value.isNotEmpty() && '\u0000' !in value) { "Invalid ID at row " + row }
    return value
  }
}

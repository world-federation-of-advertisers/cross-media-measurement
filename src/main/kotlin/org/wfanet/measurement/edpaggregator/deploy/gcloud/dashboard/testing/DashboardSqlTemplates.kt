/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.edpaggregator.deploy.gcloud.dashboard.testing

import java.nio.file.Files
import java.nio.file.Paths

/**
 * Reads and renders the dashboard scheduled-query templates under
 * `src/main/terraform/gcloud/cmms/sql` for tests.
 *
 * Shared so every test renders the templates the same way: a test with its own copy of [render]
 * could drift from the others and silently check different SQL than Terraform deploys.
 */
object DashboardSqlTemplates {
  private const val EXTERNAL_QUERY = "EXTERNAL_QUERY("
  private val FROM_TABLE = Regex("""\bFROM\s+(\w+)""")

  private const val SQL_DIR = "src/main/terraform/gcloud/cmms/sql"

  /**
   * Returns the raw template [fileName] from the test's runfiles. The calling test target must
   * declare the file in its `data`.
   */
  fun readSqlFile(fileName: String): String {
    val runfilesDir = System.getenv("TEST_SRCDIR") ?: "."
    val workspace = System.getenv("TEST_WORKSPACE") ?: "__main__"
    return Files.readString(Paths.get(runfilesDir, workspace, SQL_DIR, fileName))
  }

  /**
   * Returns a scheduled query's source SELECT with every federated read replaced by [fixtures],
   * keyed by the main table in the pushed-down query. Requires exactly one read per fixture.
   */
  fun fixtureSourceQuery(template: String, fixtures: Map<String, String>): String {
    val sourceStart = template.indexOf("USING (")
    val sourceEnd = template.lastIndexOf(") S")
    check(sourceStart >= 0 && sourceEnd > sourceStart) { "Missing MERGE source query" }
    val sql = template.substring(sourceStart + "USING (".length, sourceEnd)
    val result = StringBuilder()
    val used = mutableListOf<String>()
    var cursor = 0
    while (true) {
      val call = sql.indexOf(EXTERNAL_QUERY, cursor)
      if (call < 0) {
        result.append(sql, cursor, sql.length)
        break
      }
      val queryStart = sql.indexOf("'''", call)
      val queryEnd = sql.indexOf("'''", queryStart + 3)
      val callEnd = sql.indexOf(")", queryEnd + 3)
      check(queryStart >= 0 && queryEnd >= 0 && callEnd >= 0) {
        "Malformed EXTERNAL_QUERY call at offset $call"
      }
      // Earlier FROM clauses may sit in subqueries or CTEs.
      val table = FROM_TABLE.findAll(sql.substring(queryStart + 3, queryEnd)).last().groupValues[1]
      val fixture = checkNotNull(fixtures[table]) { "No fixture for federated read of $table" }
      used += table
      result.append(sql, cursor, call).append("(").append(fixture).append(")")
      cursor = callEnd + 1
    }
    // A surviving EXTERNAL_QUERY would read real data, so substitution must be total.
    check(used.sorted() == fixtures.keys.sorted()) {
      "Expected one federated read per fixture ${fixtures.keys.sorted()}, found ${used.sorted()}"
    }
    return result.toString()
  }

  /**
   * Renders a templatefile-style SQL template by resolving the `include_platform_columns`
   * conditionals. Handles both the positive (`%{ if include_platform_columns }`) and negated (`%{
   * if !include_platform_columns }`) directives, plus `%{ else }`. Assumes the conditionals are not
   * nested (true for the dashboard SQL). Other template variables are left in place.
   */
  fun render(template: String, platformEnabled: Boolean): String {
    val result = StringBuilder()
    var inConditional = false
    var conditionMet = false
    var keep = true

    for (line in template.lines()) {
      val trimmed = line.trim()
      when {
        trimmed == "%{ if include_platform_columns }" -> {
          inConditional = true
          conditionMet = platformEnabled
          keep = conditionMet
        }
        trimmed == "%{ if !include_platform_columns }" -> {
          inConditional = true
          conditionMet = !platformEnabled
          keep = conditionMet
        }
        trimmed == "%{ else }" -> keep = inConditional && !conditionMet
        trimmed == "%{ endif }" -> {
          inConditional = false
          keep = true
        }
        keep -> result.appendLine(line)
      }
    }
    return result.toString()
  }
}

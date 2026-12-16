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

package org.wfanet.measurement.edpaggregator.tools

import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.Storage
import java.nio.file.Files
import java.nio.file.Path
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path as HadoopPath
import org.apache.parquet.HadoopReadOptions
import org.apache.parquet.crypto.ParquetCryptoRuntimeException
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.example.GroupReadSupport
import org.apache.parquet.hadoop.metadata.FileMetaData
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.Type

/** Storage and Parquet checks shared by the synthetic impression deletion tests. */
object ImpressionDeletionFileVerification {
  /** Lists all live and noncurrent generations of an exact object name. */
  fun objectVersions(storage: Storage, id: BlobId): List<Blob> =
    storage
      .list(
        id.bucket,
        Storage.BlobListOption.prefix(id.name),
        Storage.BlobListOption.versions(true),
      )
      .iterateAll()
      .filter { it.name == id.name }

  /** Downloads a pinned synthetic file into a caller-owned temporary file. */
  fun downloadParquet(storage: Storage, version: Blob, destination: Path) {
    val generation = checkNotNull(version.generation)
    check(generation > 0) { "Synthetic Parquet file must have a GCS generation" }
    check(version.size in 1..MAX_PARQUET_SIZE_BYTES) { "Unexpected synthetic Parquet file size" }
    Files.write(
      destination,
      storage.readAllBytes(version.blobId, Storage.BlobSourceOption.generationMatch(generation)),
    )
  }

  /** Verifies that all column chunks are encrypted and returns the decrypted file metadata. */
  fun encryptedParquetMetadata(path: HadoopPath, conf: Configuration): FileMetaData {
    val metadata =
      ParquetFileReader.open(
          HadoopInputFile.fromPath(path, conf),
          HadoopReadOptions.builder(conf, path).build(),
        )
        .use { reader ->
          val footer = reader.footer
          val metadata = footer.fileMetaData
          val decryptor = metadata.fileDecryptor?.takeUnless { it.plaintextFile() }
          check(
            footer.blocks.isNotEmpty() &&
              footer.blocks.all { block ->
                block.columns.size == metadata.schema.columns.size &&
                  block.columns.all { chunk ->
                    // Footer-key encryption can leave the reader's chunk metadata clear.
                    chunk.isEncrypted || decryptor?.getColumnSetup(chunk.path)?.isEncrypted == true
                  }
              }
          ) {
            "Every synthetic Parquet column chunk must be encrypted"
          }
          metadata
        }
    try {
      ParquetReader.builder(GroupReadSupport(), path).withConf(Configuration(false)).build().use {
        it.read()
      }
    } catch (_: ParquetCryptoRuntimeException) {
      return metadata
    }
    error("The synthetic Parquet file is readable without KMS")
  }

  /** Checks that the rewrite only makes identity columns nullable. */
  fun checkRewrittenSchema(
    original: MessageType,
    rewritten: MessageType,
    identityColumns: Set<String>,
  ) {
    check(
      rewritten.name == original.name &&
        rewritten.fieldCount == original.fieldCount &&
        rewritten.fields.zip(original.fields).all { (actual, source) ->
          if (source.name in identityColumns) {
            actual.isPrimitive &&
              source.isPrimitive &&
              actual.name == source.name &&
              actual.repetition == Type.Repetition.OPTIONAL &&
              actual.asPrimitiveType().primitiveTypeName ==
                source.asPrimitiveType().primitiveTypeName &&
              actual.asPrimitiveType().typeLength == source.asPrimitiveType().typeLength &&
              actual.asPrimitiveType().columnOrder() == source.asPrimitiveType().columnOrder() &&
              actual.logicalTypeAnnotation == source.logicalTypeAnnotation &&
              actual.id == source.id
          } else {
            actual == source
          }
        }
    ) {
      "The rewritten schema differs beyond making identity fields nullable"
    }
  }

  private const val MAX_PARQUET_SIZE_BYTES = 16L * 1024 * 1024
}

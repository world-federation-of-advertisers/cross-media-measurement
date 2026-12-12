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

import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.Meter
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.HadoopReadOptions
import org.apache.parquet.crypto.DecryptionPropertiesFactory
import org.apache.parquet.crypto.EncryptionPropertiesFactory
import org.apache.parquet.crypto.FileDecryptionProperties
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.ParquetReader
import org.apache.parquet.hadoop.api.ReadSupport
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.example.GroupReadSupport
import org.apache.parquet.hadoop.metadata.ColumnPath
import org.apache.parquet.hadoop.metadata.CompressionCodecName
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.hadoop.util.HadoopOutputFile
import org.apache.parquet.io.ColumnIOFactory
import org.apache.parquet.io.InputFile
import org.apache.parquet.io.OutputFile
import org.apache.parquet.io.PositionOutputStream
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation
import org.apache.parquet.schema.MessageType
import org.apache.parquet.schema.PrimitiveType
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type
import org.apache.parquet.schema.Types
import org.wfanet.measurement.common.Instrumentation
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigest
import org.wfanet.measurement.edpaggregator.rawimpressions.UserIdDigestExtractor

/** Streams an exact Parquet input into an unpublished replacement using the source schema. */
class ParquetReferenceBucketScrubber(
  private val readConfig: Configuration,
  private val writeConfig: Configuration,
  meter: Meter = Instrumentation.meter,
  private val stagingDispatcher: CoroutineDispatcher = Dispatchers.IO,
) {
  private val filesScanned =
    meter
      .counterBuilder("edpa.impression_deletion.parquet_files_scanned")
      .setDescription("Completed reference bucket scans of Parquet file versions")
      .setUnit("{file}")
      .build()

  /** Checks only the selected column for a match. */
  suspend fun hasMatchingBucket(
    source: Path,
    column: String,
    values: Set<String>,
    archived: Boolean,
  ): Boolean =
    withContext(stagingDispatcher) {
      val input = HadoopInputFile.fromPath(source, readConfig)
      ParquetFileReader.open(input, HadoopReadOptions.builder(readConfig, source).build()).use {
        file ->
        val schema = file.footer.fileMetaData.schema
        val field = referenceBucketField(schema, column, archived) ?: return@use false
        hasMatchingBucket(file, schema, field, values)
      }
    }

  private fun referenceBucketField(
    schema: MessageType,
    column: String,
    archived: Boolean,
  ): PrimitiveType? {
    if (archived && !schema.containsField(column)) return null
    require(schema.containsField(column)) { "Reference bucket column is absent" }
    val field = schema.getType(column)
    require(field.isPrimitive && field.repetition != Type.Repetition.REPEATED) {
      "Reference bucket column must contain a single scalar"
    }
    return field.asPrimitiveType()
  }

  /** Returns false without writing [destination] when no value matches. */
  suspend fun stage(
    source: Path,
    destination: Path,
    column: String,
    values: Set<String>,
    archived: Boolean = false,
    stagingUploads: ImpressionScrubAttempt.StagingUploads? = null,
    withRecoverableOutput: (suspend ((OutputFile) -> Unit) -> Unit)? = null,
    identityColumns: Set<String> = setOf(column),
  ): Boolean =
    withContext(stagingDispatcher) {
      require(source != destination) { "Scrub output must be staged separately" }
      val input = HadoopInputFile.fromPath(source, readConfig)
      val (metadata, rowCount) =
        ParquetFileReader.open(input, HadoopReadOptions.builder(readConfig, source).build()).use {
          file ->
          val metadata = file.footer.fileMetaData
          val schema = metadata.schema
          val field = referenceBucketField(schema, column, archived) ?: return@withContext false
          val matched = hasMatchingBucket(file, schema, field, values)
          filesScanned.add(
            1,
            Attributes.of(
              SCAN_RESULT_ATTR,
              if (matched) "match" else "no_match",
              FILE_VERSION_ATTR,
              if (archived) "archived" else "live",
            ),
          )
          if (!matched) {
            return@withContext false
          }
          metadata to file.recordCount
        }

      val schema = metadata.schema
      val index = schema.getFieldIndex(column)
      val field = schema.getType(index)
      val matcher = matcher(field.asPrimitiveType(), index, values)
      val omitted =
        (identityColumns + column).filter(schema::containsField).map(schema::getFieldIndex).toSet()
      require(
        omitted.all {
          schema.getType(it).isPrimitive &&
            !schema.getType(it).isRepetition(Type.Repetition.REPEATED)
        }
      ) {
        "Configured identity columns must contain single scalar values"
      }
      val outputSchema =
        MessageType(
          schema.name,
          schema.fields.mapIndexed { i, type ->
            if (i !in omitted || !type.isRepetition(Type.Repetition.REQUIRED))
              return@mapIndexed type
            val primitive = type.asPrimitiveType()
            Types.optional(primitive.primitiveTypeName)
              .columnOrder(primitive.columnOrder())
              .apply {
                if (primitive.primitiveTypeName == PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY) {
                  length(primitive.typeLength)
                }
                primitive.logicalTypeAnnotation?.let { this.`as`(it) }
                primitive.id?.let { id(it.intValue()) }
              }
              .named(primitive.name)
          },
        )
      val expectedNulls = MessageDigest.getInstance("SHA-256")
      // Parquet permits plaintext when its factory or key is absent. Resolve the keys before
      // opening the staging output and pass the resulting encryption properties explicitly.
      val encryption =
        checkNotNull(
          EncryptionPropertiesFactory.loadFactory(writeConfig)
            ?.getFileEncryptionProperties(writeConfig, destination, null)
        ) {
          "Encryption must be configured before writing a Parquet replacement"
        }
      check(
        outputSchema.columns.all {
          encryption.getColumnProperties(ColumnPath.get(*it.path)).isEncrypted
        }
      ) {
        "Every column of a Parquet replacement must be encrypted"
      }
      val replacementKeyRetriever =
        checkNotNull(
          DecryptionPropertiesFactory.loadFactory(writeConfig)
            ?.getFileDecryptionProperties(writeConfig, destination)
            ?.keyRetriever
        ) {
          "A key retriever is required to verify an encrypted Parquet replacement"
        }
      val decryption =
        FileDecryptionProperties.builder().withKeyRetriever(replacementKeyRetriever).build()

      val groupFactory = SimpleGroupFactory(outputSchema)
      val write: (OutputFile) -> Unit = { output ->
        ExampleParquetWriter.builder(output)
          .withConf(writeConfig)
          .withEncryption(encryption)
          .withType(outputSchema)
          .withCompressionCodec(CompressionCodecName.SNAPPY)
          .withExtraMetaData(metadata.keyValueMetaData.filterKeys { it != "writer.model.name" })
          .build()
          .use { writer ->
            read(input, readConfig).use { reader ->
              while (true) {
                ensureActive()
                val row = reader.read() ?: break
                val matched = matcher(row)
                expectedNulls.recordIdentityPresence(row, omitted, clearIdentities = matched)
                val replacement = groupFactory.newGroup()
                copy(row, replacement, if (matched) omitted else emptySet())
                writer.write(replacement)
              }
            }
          }
      }
      if (withRecoverableOutput == null) {
        val output = HadoopOutputFile.fromPath(destination, writeConfig)
        write(if (stagingUploads == null) output else TrackedOutput(output, stagingUploads))
      } else {
        withRecoverableOutput(write)
      }

      var verifiedCount = 0L
      val actualNulls = MessageDigest.getInstance("SHA-256")
      // The ordinary Parquet crypto factory allows plaintext. The replacement must decrypt.
      val replacementInput = HadoopInputFile.fromPath(destination, writeConfig)
      read(replacementInput, writeConfig, decryption).use { reader ->
        while (true) {
          ensureActive()
          val row = reader.read() ?: break
          check(!matcher(row)) { "A staged Parquet replacement still contains a matching value" }
          actualNulls.recordIdentityPresence(row, omitted, clearIdentities = false)
          verifiedCount++
        }
      }
      check(verifiedCount == rowCount) { "Staged Parquet row count differs from source" }
      check(actualNulls.digest().contentEquals(expectedNulls.digest())) {
        "A staged Parquet replacement has unexpected identity values"
      }
      true
    }

  private class TrackedOutput(
    private val delegate: OutputFile,
    private val uploads: ImpressionScrubAttempt.StagingUploads,
  ) : OutputFile by delegate {
    override fun create(blockSizeHint: Long): PositionOutputStream = track {
      delegate.create(blockSizeHint)
    }

    override fun createOrOverwrite(blockSizeHint: Long): PositionOutputStream = track {
      delegate.createOrOverwrite(blockSizeHint)
    }

    private fun track(open: () -> PositionOutputStream): PositionOutputStream {
      val acknowledge = uploads.begin()
      // Opening the stream can itself start an upload. If opening or closing fails,
      // Hadoop cannot prove that storage will never finish it.
      val out = open()
      return object : PositionOutputStream() {
        private var closed = false

        override fun getPos(): Long = out.pos

        override fun write(value: Int) = out.write(value)

        override fun write(bytes: ByteArray, offset: Int, length: Int) =
          out.write(bytes, offset, length)

        override fun flush() = out.flush()

        override fun close() {
          if (closed) return
          closed = true
          out.close()
          acknowledge()
        }
      }
    }
  }

  /** Reads the same user ID bytes that the ranker hashes, before the buckets are cleared. */
  suspend fun collectRankFingerprints(
    source: Path,
    column: String,
    values: Set<String>,
    userIdColumns: Set<String>,
    archived: Boolean = false,
    emit: (column: String, digest: UserIdDigest) -> Unit,
  ) =
    withContext(Dispatchers.IO) {
      val input = HadoopInputFile.fromPath(source, readConfig)
      ParquetFileReader.open(input, HadoopReadOptions.builder(readConfig, source).build()).use {
        file ->
        val schema = file.footer.fileMetaData.schema
        val filter = referenceBucketField(schema, column, archived) ?: return@use
        val keyColumns = userIdColumns.filter(schema::containsField)
        // A file without any of the configured keys could not have contributed to these ranks.
        if (keyColumns.isEmpty()) return@use
        val projected =
          MessageType(
            schema.name,
            schema.fields.filter { it.name == column || it.name in keyColumns },
          )
        val matches = matcher(filter, projected.getFieldIndex(column), values)
        val keyReaders =
          keyColumns.associateWith { keyColumn ->
            rankKeyReader(projected.getType(keyColumn), projected.getFieldIndex(keyColumn))
          }
        val digests = UserIdDigestExtractor()
        file.setRequestedSchema(projected)
        val columnIO = ColumnIOFactory().getColumnIO(projected, schema)
        while (true) {
          ensureActive()
          val pages = file.readNextRowGroup() ?: break
          pages.use {
            val reader = columnIO.getRecordReader(pages, GroupRecordConverter(projected))
            for (index in 0L until pages.rowCount) {
              ensureActive()
              val row = reader.read()
              if (!matches(row)) continue
              for ((keyColumn, readKey) in keyReaders) {
                val bytes = readKey(row) ?: continue
                emit(keyColumn, digests.extract(bytes))
              }
            }
          }
        }
      }
    }

  private fun rankKeyReader(field: Type, index: Int): (Group) -> ByteBuffer? {
    val badType = { "Rank user ID column '${field.name}' must contain a scalar string or integer" }
    require(field.isPrimitive && !field.isRepetition(Type.Repetition.REPEATED), badType)
    val primitive = field.asPrimitiveType()
    val annotation = primitive.logicalTypeAnnotation
    val unsigned = annotation is IntLogicalTypeAnnotation && !annotation.isSigned
    val readBytes: (Group) -> ByteBuffer =
      when (primitive.primitiveTypeName) {
        PrimitiveTypeName.BINARY ->
          when (annotation) {
            is StringLogicalTypeAnnotation -> { row ->
                ByteBuffer.wrap(row.getBinary(index, 0).toStringUsingUTF8().encodeToByteArray())
              }
            else -> throw IllegalArgumentException(badType())
          }
        PrimitiveTypeName.INT32 -> {
          require(annotation == null || annotation is IntLogicalTypeAnnotation, badType)
          fun(row: Group): ByteBuffer {
            val id = row.getInteger(index, 0)
            val decimal = if (unsigned) id.toUInt().toString() else id.toString()
            return ByteBuffer.wrap(decimal.encodeToByteArray())
          }
        }
        PrimitiveTypeName.INT64 -> {
          require(annotation == null || annotation is IntLogicalTypeAnnotation, badType)
          fun(row: Group): ByteBuffer {
            val id = row.getLong(index, 0)
            val decimal = if (unsigned) id.toULong().toString() else id.toString()
            return ByteBuffer.wrap(decimal.encodeToByteArray())
          }
        }
        else -> throw IllegalArgumentException(badType())
      }

    // Pool assignment skips missing and empty IDs. Numeric IDs have the same decimal UTF-8
    // representation as in VID labeling, and zero is a real ID.
    return { row ->
      if (row.getFieldRepetitionCount(index) == 0) null
      else readBytes(row).takeIf { it.hasRemaining() }
    }
  }

  private fun CoroutineScope.hasMatchingBucket(
    file: ParquetFileReader,
    schema: MessageType,
    field: PrimitiveType,
    values: Set<String>,
  ): Boolean {
    // The same field is at index zero in the projection, regardless of its position in the file.
    val matches = matcher(field, 0, values)
    val projection = MessageType(schema.name, field)
    file.setRequestedSchema(projection)
    val columnIO = ColumnIOFactory().getColumnIO(projection, schema)
    while (true) {
      ensureActive()
      val pages = file.readNextRowGroup() ?: return false
      pages.use {
        val reader = columnIO.getRecordReader(pages, GroupRecordConverter(projection))
        for (i in 0L until pages.rowCount) {
          ensureActive()
          if (matches(reader.read())) return true
        }
      }
    }
  }

  private fun read(
    input: InputFile,
    conf: Configuration,
    decryption: FileDecryptionProperties? = null,
  ): ParquetReader<Group> =
    GroupReaderBuilder(input)
      .withConf(conf)
      .apply { decryption?.let { withDecryption(it) } }
      .build()

  private class GroupReaderBuilder(input: InputFile) : ParquetReader.Builder<Group>(input) {
    override fun getReadSupport(): ReadSupport<Group> = GroupReadSupport()
  }

  private fun matcher(type: PrimitiveType, index: Int, values: Set<String>): (Group) -> Boolean {
    val compile = { compileMatcher(type, values) }
    val match = (values as? ReferenceBucketIds)?.matcher(type, compile) ?: compile()
    return { row -> row.getFieldRepetitionCount(index) != 0 && match(row, index) }
  }

  private fun compileMatcher(type: PrimitiveType, values: Set<String>): BucketMatcher {
    val annotation = type.logicalTypeAnnotation
    return when (type.primitiveTypeName) {
      PrimitiveTypeName.INT32 -> {
        require(
          annotation is IntLogicalTypeAnnotation &&
            !annotation.isSigned &&
            annotation.bitWidth == 32
        ) {
          "Reference bucket column must use a UTF-8 string, unsigned 32-bit integer, or 64-bit integer"
        }
        val ids =
          values.mapTo(mutableSetOf()) {
            val id = it.toUIntOrNull()
            requireNotNull(id) { "Reference bucket is outside the Parquet integer column range" }
              .toInt()
          }
        val match: BucketMatcher = { row, index -> row.getInteger(index, 0) in ids }
        match
      }
      PrimitiveTypeName.INT64 -> {
        require(annotation == null || annotation is IntLogicalTypeAnnotation) {
          "Reference bucket column must contain integers or UTF-8 strings"
        }
        val signed = annotation !is IntLogicalTypeAnnotation || annotation.isSigned
        val ids =
          values.mapTo(mutableSetOf()) {
            val id = if (signed) it.toLongOrNull() else it.toULongOrNull()?.toLong()
            requireNotNull(id) { "Reference bucket is outside the Parquet integer column range" }
          }
        val match: BucketMatcher = { row, index -> row.getLong(index, 0) in ids }
        match
      }
      PrimitiveTypeName.BINARY -> {
        require(annotation is StringLogicalTypeAnnotation) {
          "A binary reference bucket column must be annotated as a UTF-8 string"
        }
        val ids = values.mapTo(mutableSetOf()) { Binary.fromString(it) }
        val match: BucketMatcher = { row, index -> row.getBinary(index, 0) in ids }
        match
      }
      else -> throw IllegalArgumentException("Unsupported reference bucket column type")
    }
  }

  // Verify that the same identity fields are absent on the same rows without buffering rows.
  private fun MessageDigest.recordIdentityPresence(
    row: Group,
    identityColumns: Set<Int>,
    clearIdentities: Boolean,
  ) {
    for (index in identityColumns) {
      val present = !clearIdentities && row.getFieldRepetitionCount(index) != 0
      update(if (present) 1.toByte() else 0.toByte())
    }
  }

  private fun copy(source: Group, destination: Group, omit: Set<Int>) {
    for ((fieldIndex, field) in source.type.fields.withIndex()) {
      if (fieldIndex in omit) continue
      repeat(source.getFieldRepetitionCount(fieldIndex)) { valueIndex ->
        if (!field.isPrimitive) {
          copy(
            source.getGroup(fieldIndex, valueIndex),
            destination.addGroup(fieldIndex),
            emptySet(),
          )
        } else {
          when (field.asPrimitiveType().primitiveTypeName) {
            PrimitiveTypeName.INT32 ->
              destination.add(fieldIndex, source.getInteger(fieldIndex, valueIndex))
            PrimitiveTypeName.INT64 ->
              destination.add(fieldIndex, source.getLong(fieldIndex, valueIndex))
            PrimitiveTypeName.BOOLEAN ->
              destination.add(fieldIndex, source.getBoolean(fieldIndex, valueIndex))
            PrimitiveTypeName.FLOAT ->
              destination.add(fieldIndex, source.getFloat(fieldIndex, valueIndex))
            PrimitiveTypeName.DOUBLE ->
              destination.add(fieldIndex, source.getDouble(fieldIndex, valueIndex))
            PrimitiveTypeName.INT96 ->
              destination.add(fieldIndex, source.getInt96(fieldIndex, valueIndex))
            PrimitiveTypeName.BINARY,
            PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY ->
              destination.add(fieldIndex, source.getBinary(fieldIndex, valueIndex))
          }
        }
      }
    }
  }

  companion object {
    private val SCAN_RESULT_ATTR: AttributeKey<String> = AttributeKey.stringKey("result")
    private val FILE_VERSION_ATTR: AttributeKey<String> = AttributeKey.stringKey("file_version")
  }
}

private typealias BucketMatcher = (Group, Int) -> Boolean

/** Reuses the typed lookup for every file with the same column type in this ID list's lifetime. */
internal class ReferenceBucketIds(private val values: Set<String>) : Set<String> by values {
  private val lookups = ConcurrentHashMap<ColumnType, BucketMatcher>()

  fun matcher(type: PrimitiveType, compile: () -> BucketMatcher): BucketMatcher =
    lookups.computeIfAbsent(ColumnType(type.primitiveTypeName, type.logicalTypeAnnotation)) {
      compile()
    }

  override fun equals(other: Any?): Boolean = values == other

  override fun hashCode(): Int = values.hashCode()

  private data class ColumnType(
    val name: PrimitiveTypeName,
    val annotation: LogicalTypeAnnotation?,
  )
}

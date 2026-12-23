/*
 * Copyright 2026 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.wfanet.measurement.reporting.service.api.v2alpha

import com.google.protobuf.Timestamp
import com.google.type.DateTime
import com.google.type.interval
import java.time.LocalDate
import java.time.ZonedDateTime
import java.time.temporal.TemporalAdjusters
import org.wfanet.measurement.api.v2alpha.EventGroupKey as CmmsEventGroupKey
import org.wfanet.measurement.api.v2alpha.EventMessageDescriptor
import org.wfanet.measurement.api.v2alpha.Measurement
import org.wfanet.measurement.api.v2alpha.MeasurementKt
import org.wfanet.measurement.api.v2alpha.PopulationAttributeValue
import org.wfanet.measurement.api.v2alpha.Query
import org.wfanet.measurement.api.v2alpha.RequisitionSpec
import org.wfanet.measurement.api.v2alpha.RequisitionSpecKt
import org.wfanet.measurement.api.v2alpha.VectorSet
import org.wfanet.measurement.api.v2alpha.copy
import org.wfanet.measurement.api.v2alpha.populationAttributeValue
import org.wfanet.measurement.api.v2alpha.query
import org.wfanet.measurement.api.v2alpha.requisitionSpec
import org.wfanet.measurement.api.v2alpha.vectorSet
import org.wfanet.measurement.api.v2alpha.vidFilter
import org.wfanet.measurement.common.toProtoDate
import org.wfanet.measurement.common.toProtoTime
import org.wfanet.measurement.internal.reporting.v2.BasicReport
import org.wfanet.measurement.internal.reporting.v2.ReportComputation
import org.wfanet.measurement.internal.reporting.v2.ResultGroupQueryMapping
import org.wfanet.measurement.internal.reporting.v2.ResultGroupQueryMappingKt
import org.wfanet.measurement.internal.reporting.v2.reportComputation
import org.wfanet.measurement.internal.reporting.v2.resultGroupQueryMapping
import org.wfanet.measurement.reporting.v2alpha.DimensionSpec
import org.wfanet.measurement.reporting.v2alpha.EventFilter
import org.wfanet.measurement.reporting.v2alpha.EventTemplateField
import org.wfanet.measurement.reporting.v2alpha.MetricFrequencySpec
import org.wfanet.measurement.reporting.v2alpha.ResultGroupMetricSpec
import org.wfanet.measurement.reporting.v2alpha.ResultGroupSpec

/**
 * Compiles a [BasicReport] into one TrusTEE v2 multimeasurement per effective impression
 * qualification filter, with a [ReportComputation] mapping each `Query` to the `ResultGroup` slot
 * its cells fill.
 *
 * A base vector is one `DataProvider`'s `EventGroup`s of one component, under one CEL event filter
 * (the impression qualification filter and the non-demographic dimension filters), over one period.
 * The periods partition the reporting interval at every window boundary of every `ResultGroupSpec`,
 * so any window is the sum of the vectors of the periods it covers. Identical base vectors are
 * shared across queries. Demographic filters become `VidFilter.attributes` and demographic
 * groupings become `Query.grouping_paths`; neither adds vectors.
 *
 * @param eventTemplateFieldsByPath map of event template field path to its info
 * @param emitCelNullGuardsForNestedMembers whether generated CEL guards nested oneof members
 *   against null
 * @param maxQueries maximum number of queries in one multimeasurement
 * @param maxResultBytes maximum worst-case encoded size of one multimeasurement's result
 */
class MultimeasurementCompiler(
  private val eventTemplateFieldsByPath: Map<String, EventMessageDescriptor.EventTemplateFieldInfo>,
  private val emitCelNullGuardsForNestedMembers: Boolean,
  private val maxQueries: Int = MAX_QUERIES,
  private val maxResultBytes: Long = MAX_RESULT_BYTES,
) {
  /**
   * A `ReportingUnit` component resolved against the CMMS.
   *
   * @property externalReportingSetId external ID of the component's primitive `ReportingSet`
   * @property cmmsEventGroups resource names of the CMMS `EventGroup`s the component entails
   */
  data class ReportingUnitComponent(
    val externalReportingSetId: String,
    val cmmsEventGroups: List<String>,
  )

  /**
   * Compiles [basicReport].
   *
   * Equivalent to [plan] followed by [Plan.compile] with [reportingUnitReportingSetIds] by index.
   *
   * @param reportingUnitReportingSetIds the external ID of the `ReportingSet` each
   *   `ResultGroupSpec`'s reporting unit as a whole is written under, by `ResultGroupSpec` index
   * @param componentUnionReportingSetIds the external ID of the composite `ReportingSet` each union
   *   in [Plan.componentUnions] is written under
   * @throws IllegalArgumentException if [basicReport] uses a feature with no multimeasurement form,
   *   or references a component missing from [components]
   */
  fun compile(
    basicReport: BasicReport,
    components: Map<String, ReportingUnitComponent>,
    reportingUnitReportingSetIds: List<String>,
    componentUnionReportingSetIds: Map<ComponentUnionKey, String> = emptyMap(),
  ): List<ReportComputation> {
    require(reportingUnitReportingSetIds.size == basicReport.details.resultGroupSpecsCount) {
      "Expected a reporting unit ReportingSet per ResultGroupSpec"
    }
    return plan(basicReport, components)
      .compile(
        reportingUnitReportingSetIds.withIndex().associate { it.index to it.value },
        componentUnionReportingSetIds,
      )
  }

  /**
   * Identifies a union of some but not all of the components of a `ResultGroupSpec`'s reporting
   * unit, from which unique and stacked incremental reach are derived.
   *
   * @property resultGroupSpecIndex index of the `ResultGroupSpec`
   * @property componentIndexes the ascending indexes of the components in the union, in the order
   *   of `ReportingUnit.components`
   */
  data class ComponentUnionKey(val resultGroupSpecIndex: Int, val componentIndexes: List<Int>)

  /**
   * Checks that [basicReport] has a multimeasurement form and plans its multimeasurements, without
   * the `ReportingSet`s its reporting units are written under.
   *
   * @param basicReport [BasicReport] with `effective_report_start` and effective impression
   *   qualification filters set
   * @param components map of `ReportingUnit` component resource name, as in the public
   *   `ReportingUnit.components`, to the resolved component
   * @throws IllegalArgumentException if [basicReport] uses a feature with no multimeasurement form,
   *   references a component missing from [components], or compiles into a multimeasurement over
   *   `maxQueries` queries or `maxResultBytes` of worst-case result
   */
  fun plan(basicReport: BasicReport, components: Map<String, ReportingUnitComponent>): Plan {
    val details = basicReport.details
    require(details.effectiveImpressionQualificationFiltersCount > 0) {
      "BasicReport has no effective impression qualification filters"
    }
    val reportingInterval = details.reportingInterval
    require(reportingInterval.hasEffectiveReportStart()) {
      "BasicReport has no effective_report_start"
    }
    val clock = ReportClock(reportingInterval.effectiveReportStart)
    val reportEnd: LocalDate =
      reportingInterval.reportEnd.let { LocalDate.of(it.year, it.month, it.day) }
    require(clock.reportStart < reportEnd) { "Reporting interval is empty" }

    val specPlans: List<SpecPlan> =
      details.resultGroupSpecsList.map { internalSpec ->
        planSpec(internalSpec.toResultGroupSpec(), clock.reportStart, reportEnd, components)
      }
    val boundaries: List<LocalDate> =
      (specPlans.flatMap { it.windowEnds } + clock.reportStart).toSortedSet().toList()
    val periods: List<Period> = boundaries.zipWithNext { start, end -> Period(start, end) }
    return Plan(basicReport, clock, specPlans, periods).also { it.checkSize() }
  }

  /**
   * Returns an upper bound on the encoded size of the result of [query], in bytes.
   *
   * A grouped query has at most one cell per combination of its grouping paths' enum values, and
   * each cell holds its fixed fields, a count and variance per frequency bin, and its grouping
   * values.
   */
  private fun worstCaseResultBytes(query: Query): Long {
    var cells = 1L
    for (path in query.groupingPathsList) {
      val enumType = checkNotNull(eventTemplateFieldsByPath.getValue(path).enumType)
      // Value 0 is the unspecified value, which a population attribute never takes.
      val valueCount = enumType.values.count { it.number != 0 }.coerceAtLeast(1)
      cells = Math.multiplyExact(cells, valueCount.toLong())
    }
    val cellBytes: Long =
      CELL_BYTES +
        FREQUENCY_BIN_BYTES * query.maxFrequency.toLong() +
        GROUPING_PATH_BYTES * query.groupingPathsCount.toLong()
    return Math.multiplyExact(cells, cellBytes)
  }

  /** The multimeasurements of a [BasicReport], planned but not yet compiled. */
  inner class Plan
  internal constructor(
    private val basicReport: BasicReport,
    private val clock: ReportClock,
    private val specPlans: List<SpecPlan>,
    private val periods: List<Period>,
  ) {
    /**
     * Checks that each planned multimeasurement has at most `maxQueries` queries and a worst-case
     * result of at most `maxResultBytes`, so that the Kingdom can store and return it.
     *
     * @throws IllegalArgumentException if a multimeasurement is over either limit
     */
    internal fun checkSize() {
      // The queries do not depend on the ReportingSets their cells are written under.
      val reportComputations: List<ReportComputation> =
        compile(reportingUnitSpecIndexes.associateWith { "" }, componentUnions.associateWith { "" })
      for (reportComputation in reportComputations) {
        val queries: List<Query> =
          Measurement.Multimeasurement.parseFrom(reportComputation.multimeasurement).queriesList
        require(queries.size <= maxQueries) {
          "BasicReport compiles into a multimeasurement of ${queries.size} queries, over the " +
            "limit of $maxQueries. Use fewer windows, groupings or ResultGroupSpecs."
        }
        val resultBytes: Long =
          queries.fold(0L) { total, query -> Math.addExact(total, worstCaseResultBytes(query)) }
        require(resultBytes <= maxResultBytes) {
          "BasicReport compiles into a multimeasurement whose result may be up to $resultBytes " +
            "bytes, over the limit of $maxResultBytes. Use fewer windows, groupings or " +
            "ResultGroupSpecs."
        }
      }
    }

    /** Indexes of the `ResultGroupSpec`s that write their reporting unit as a whole. */
    val reportingUnitSpecIndexes: Set<Int> =
      specPlans.indices.filterTo(mutableSetOf()) { specPlans[it].writesReportingUnit }

    /** The unions of some but not all of a reporting unit's components that are written. */
    val componentUnions: Set<ComponentUnionKey> =
      specPlans.withIndex().flatMapTo(mutableSetOf()) { (specIndex, specPlan) ->
        specPlan.componentUnions.map { ComponentUnionKey(specIndex, it) }
      }

    /**
     * Compiles the planned multimeasurements.
     *
     * @param reportingUnitReportingSetIds the external ID of the `ReportingSet` each
     *   `ResultGroupSpec` in [reportingUnitSpecIndexes] writes its reporting unit under, by
     *   `ResultGroupSpec` index
     * @param componentUnionReportingSetIds the external ID of the composite `ReportingSet` each of
     *   [componentUnions] is written under
     * @return one [ReportComputation] per effective impression qualification filter, in order,
     *   without request or `Measurement` IDs, whose multimeasurement's `RequisitionSpec`s have no
     *   `measurement_public_key`
     */
    fun compile(
      reportingUnitReportingSetIds: Map<Int, String>,
      componentUnionReportingSetIds: Map<ComponentUnionKey, String>,
    ): List<ReportComputation> {
      require(reportingUnitReportingSetIds.keys.containsAll(reportingUnitSpecIndexes)) {
        "Missing a reporting unit ReportingSet for a ResultGroupSpec"
      }
      require(componentUnionReportingSetIds.keys.containsAll(componentUnions)) {
        "Missing a composite ReportingSet for a union of components"
      }
      val effectiveFilters = basicReport.details.effectiveImpressionQualificationFiltersList
      val reportComputations: List<ReportComputation> =
        effectiveFilters.map { iqf ->
          val iqfFilter: String =
            buildCelExpression(
              iqf.filterSpecsList.map { it.toImpressionQualificationFilterSpec() },
              eventTemplateFieldsByPath,
              emitCelNullGuardsForNestedMembers,
            )
          val builder = ComputationBuilder(clock, periods)
          for ((specIndex, specPlan) in specPlans.withIndex()) {
            builder.addSpec(
              specIndex,
              specPlan.copy(
                reportingUnitReportingSetId = reportingUnitReportingSetIds[specIndex],
                componentUnionReportingSetIds =
                  specPlan.componentUnions.associateWith {
                    componentUnionReportingSetIds.getValue(ComponentUnionKey(specIndex, it))
                  },
              ),
              iqf.externalImpressionQualificationFilterId,
              iqfFilter,
            )
          }
          reportComputation {
            mappings += builder.mappings
            multimeasurement = builder.buildMultimeasurement().toByteString()
          }
        }
      // Storage does not interpret impression qualification filters, so every effective one must
      // have results from here.
      val mappedFilterIds: Set<String> =
        reportComputations
          .flatMap { it.mappingsList }
          .mapTo(mutableSetOf()) { it.externalImpressionQualificationFilterId }
      check(
        mappedFilterIds ==
          effectiveFilters.mapTo(mutableSetOf()) { it.externalImpressionQualificationFilterId }
      ) {
        "Compiled mappings do not cover exactly the effective impression qualification filters"
      }
      return reportComputations
    }
  }

  private fun planSpec(
    spec: ResultGroupSpec,
    reportStart: LocalDate,
    reportEnd: LocalDate,
    components: Map<String, ReportingUnitComponent>,
  ): SpecPlan {
    require(spec.reportingUnit.componentsCount > 0) { "ResultGroupSpec has no components" }
    require(!spec.resultGroupMetricSpec.hasComponentIntersection()) {
      "Component intersection metrics are not supported for multimeasurements"
    }
    val resolvedComponents: List<ReportingUnitComponent> =
      spec.reportingUnit.componentsList.map {
        requireNotNull(components[it]) { "Component $it not resolved" }
      }
    val windowEnds: List<LocalDate> = buildWindowEnds(spec.metricFrequency, reportStart, reportEnd)
    val attributes = mutableMapOf<String, PopulationAttributeValue>()
    val eventFilters = mutableListOf<EventFilter>()
    for (filter in spec.dimensionSpec.filtersList) {
      val term: EventTemplateField? = filter.termsList.singleOrNull()
      // A disjunction, a non-enum value, or a second filter on the same attribute has no
      // `VidFilter.attributes` form, so the DataProvider applies it as an event filter instead.
      // TODO(world-federation-of-advertisers/cross-media-measurement#5245): Send multi-value
      // demographic filters as `VidFilter.attributes` once it holds a set of values per field.
      if (
        term != null &&
          term.value.selectorCase == EventTemplateField.FieldValue.SelectorCase.ENUM_VALUE &&
          eventTemplateFieldsByPath[term.path]?.isPopulationAttribute == true &&
          term.path !in attributes
      ) {
        attributes[term.path] = populationAttributeValue { enumValue = term.value.enumValue }
      } else {
        eventFilters += filter
      }
    }
    return SpecPlan(
      spec = spec,
      components = resolvedComponents,
      reportingUnitReportingSetId = null,
      componentUnionReportingSetIds = emptyMap(),
      reportStart = reportStart,
      windowEnds = windowEnds,
      attributes = attributes,
      groupingPaths = buildGroupingPaths(spec.dimensionSpec),
      dimensionFilter =
        buildCelExpression(
          eventFilters,
          eventTemplateFieldsByPath,
          emitCelNullGuardsForNestedMembers,
        ),
    )
  }

  private fun buildGroupingPaths(dimensionSpec: DimensionSpec): List<String> {
    val paths: List<String> = dimensionSpec.grouping.eventTemplateFieldsList
    for (path in paths) {
      val fieldInfo: EventMessageDescriptor.EventTemplateFieldInfo? =
        eventTemplateFieldsByPath[path]
      require(fieldInfo != null && fieldInfo.isPopulationAttribute && fieldInfo.enumType != null) {
        "Grouping $path is not an enum population attribute"
      }
    }
    return paths
  }

  /** Inclusive start and exclusive end of a period, each at the report's start time of day. */
  internal data class Period(val start: LocalDate, val end: LocalDate)

  internal data class Window(val start: LocalDate, val end: LocalDate, val cumulative: Boolean)

  internal data class SpecPlan(
    val spec: ResultGroupSpec,
    val components: List<ReportingUnitComponent>,
    /** Set only once the reporting unit's `ReportingSet` is resolved. */
    val reportingUnitReportingSetId: String?,
    /** The composite `ReportingSet` of each of [componentUnions], once resolved. */
    val componentUnionReportingSetIds: Map<List<Int>, String>,
    val reportStart: LocalDate,
    /** Ends of the windows, ascending, the last being the report end. */
    val windowEnds: List<LocalDate>,
    val attributes: Map<String, PopulationAttributeValue>,
    val groupingPaths: List<String>,
    /** CEL for the dimension filters without a `VidFilter.attributes` form. */
    val dimensionFilter: String,
  ) {
    val nonCumulativeWindows: List<Window>
      get() =
        (listOf(reportStart) + windowEnds.dropLast(1)).zip(windowEnds) { start, end ->
          Window(start, end, cumulative = false)
        }

    val cumulativeWindows: List<Window>
      get() = windowEnds.map { Window(reportStart, it, cumulative = true) }

    private val writesUniqueReach: Boolean
      get() {
        val component = spec.resultGroupMetricSpec.component
        return components.size >= 2 &&
          (component.hasCumulativeUnique() || component.hasNonCumulativeUnique())
      }

    private val writesStackedIncrementalReach: Boolean
      get() = spec.resultGroupMetricSpec.reportingUnit.stackedIncrementalReach

    /** Whether the reporting unit as a whole is written, as itself or to derive unique reach. */
    val writesReportingUnit: Boolean
      get() = spec.resultGroupMetricSpec.hasReportingUnit() || writesUniqueReach

    /**
     * The unions of some but not all of the components that are written, each as ascending
     * component indexes: every component but one for unique reach, and every prefix of the
     * components for stacked incremental reach. A union of one component is the component itself,
     * and of all of them the reporting unit.
     */
    val componentUnions: Set<List<Int>>
      get() = buildSet {
        val count = components.size
        if (writesUniqueReach && count >= 3) {
          for (excluded in 0 until count) {
            add((0 until count).filter { it != excluded })
          }
        }
        if (writesStackedIncrementalReach) {
          for (size in 2 until count) {
            add((0 until size).toList())
          }
        }
      }

    /** The slots whose reach unique reach is derived from: the whole and each all-but-one. */
    val uniqueReachSlots: List<Slot>
      get() = buildList {
        add(Slot.ReportingUnit)
        for (excluded in components.indices) {
          add(unionSlot(components.indices.filter { it != excluded }))
        }
      }

    /** The slots whose reach stacked incremental reach is derived from: each prefix. */
    val stackedIncrementalReachSlots: List<Slot>
      get() = (1..components.size).map { size -> unionSlot((0 until size).toList()) }

    private fun unionSlot(componentIndexes: List<Int>): Slot =
      when (componentIndexes.size) {
        1 -> Slot.Component(componentIndexes.single())
        components.size -> Slot.ReportingUnit
        else -> Slot.ComponentUnion(componentIndexes)
      }
  }

  private data class VectorKey(
    val dataProvider: String,
    val eventGroups: List<String>,
    val filter: String,
    val period: Period,
  )

  /** The `ResultGroup` slot a query fills, identified within its window by [id]. */
  internal sealed class Slot(val id: String) {
    object ReportingUnit : Slot("ru")

    class Component(val index: Int) : Slot("c$index")

    /** A union of some but not all of the components, by ascending index. */
    class ComponentUnion(val indexes: List<Int>) : Slot("u" + indexes.joinToString("-"))
  }

  /** Accumulates the vectors, queries, and mappings of one multimeasurement. */
  private class ComputationBuilder(
    private val clock: ReportClock,
    private val periods: List<Period>,
  ) {
    private val indexesByVector = mutableMapOf<VectorKey, Int>()
    private val queries = mutableListOf<Query>()
    /**
     * Index into [queries] of the query computing each set of cells, keyed by the query without its
     * ID and `max_frequency`. Slots whose cells are the same share that query.
     */
    private val queryIndexesByCells = mutableMapOf<Query, Int>()
    val mappings = mutableListOf<ResultGroupQueryMapping>()

    /**
     * Adds the queries of the `ResultGroupSpec` at [specIndex] under the impression qualification
     * filter with [externalImpressionQualificationFilterId], whose CEL form is [iqfFilter].
     */
    fun addSpec(
      specIndex: Int,
      plan: SpecPlan,
      externalImpressionQualificationFilterId: String,
      iqfFilter: String,
    ) {
      val filter: String = buildCelExpressions(listOf(iqfFilter), plan.dimensionFilter).single()
      val metricSpec: ResultGroupMetricSpec = plan.spec.resultGroupMetricSpec
      val componentIndexes: List<Int> = plan.components.indices.toList()

      fun addWindows(windows: List<Window>, slots: List<Slot>, maxFrequency: Int) {
        for (window in windows) {
          for (slot in slots) {
            addQuery(
              specIndex,
              plan,
              externalImpressionQualificationFilterId,
              filter,
              window,
              slot,
              maxFrequency,
            )
          }
        }
      }

      if (metricSpec.hasReportingUnit()) {
        val reportingUnit = metricSpec.reportingUnit
        if (reportingUnit.hasNonCumulative()) {
          addWindows(
            plan.nonCumulativeWindows,
            listOf(Slot.ReportingUnit),
            reportingUnit.nonCumulative.maxFrequency,
          )
        }
        if (reportingUnit.hasCumulative()) {
          addWindows(
            plan.cumulativeWindows,
            listOf(Slot.ReportingUnit),
            reportingUnit.cumulative.maxFrequency,
          )
        }
      }
      if (metricSpec.hasComponent()) {
        val component = metricSpec.component
        if (component.hasNonCumulative()) {
          addWindows(
            plan.nonCumulativeWindows,
            componentIndexes.map { Slot.Component(it) },
            component.nonCumulative.maxFrequency,
          )
        }
        if (component.hasCumulative()) {
          addWindows(
            plan.cumulativeWindows,
            componentIndexes.map { Slot.Component(it) },
            component.cumulative.maxFrequency,
          )
        }
        // Unique reach is derived from reach alone, so one frequency bin suffices.
        if (component.hasNonCumulativeUnique() && plan.components.size >= 2) {
          addWindows(plan.nonCumulativeWindows, plan.uniqueReachSlots, maxFrequency = 1)
        }
        if (component.hasCumulativeUnique() && plan.components.size >= 2) {
          addWindows(plan.cumulativeWindows, plan.uniqueReachSlots, maxFrequency = 1)
        }
      }
      if (metricSpec.reportingUnit.stackedIncrementalReach) {
        addWindows(plan.cumulativeWindows, plan.stackedIncrementalReachSlots, maxFrequency = 1)
      }
    }

    private fun addQuery(
      specIndex: Int,
      plan: SpecPlan,
      externalImpressionQualificationFilterId: String,
      filter: String,
      window: Window,
      slot: Slot,
      maxFrequency: Int,
    ) {
      // Each EventGroup is counted once, even if several of the components entail it.
      fun vectorsOf(componentIndexes: Iterable<Int>): VectorSet = vectorSet {
        baseVectors +=
          vectorsFor(
              componentIndexes.flatMap { plan.components[it].cmmsEventGroups },
              filter,
              window,
            )
            .sorted()
      }

      val allIndexes: List<Int> = plan.components.indices.toList()
      val queryId = buildQueryId(specIndex, window, slot)
      // Summands first, so that vectors are indexed in the order queries sum them.
      val summands: VectorSet =
        when (slot) {
          is Slot.ReportingUnit -> vectorsOf(allIndexes)
          is Slot.Component -> vectorsOf(listOf(slot.index))
          is Slot.ComponentUnion -> vectorsOf(slot.indexes)
        }

      val cells: Query = query {
        this.summands = summands
        if (plan.attributes.isNotEmpty()) {
          vidFilter = vidFilter { attributes.putAll(plan.attributes) }
        }
        groupingPaths += plan.groupingPaths
      }
      val existingIndex: Int? = queryIndexesByCells[cells]
      val mappedQueryId: String =
        if (existingIndex == null) {
          queryIndexesByCells[cells] = queries.size
          queries +=
            cells.copy {
              id = queryId
              this.maxFrequency = maxFrequency
            }
          queryId
        } else {
          val existing: Query = queries[existingIndex]
          if (maxFrequency > existing.maxFrequency) {
            queries[existingIndex] = existing.copy { this.maxFrequency = maxFrequency }
          }
          existing.id
        }
      val mapping = resultGroupQueryMapping {
        this.queryId = mappedQueryId
        resultGroupSpecIndex = specIndex
        windowStart = window.start.toProtoDate()
        windowEnd = window.end.toProtoDate()
        cumulative = window.cumulative
        this.externalImpressionQualificationFilterId = externalImpressionQualificationFilterId
        when (slot) {
          is Slot.ReportingUnit ->
            reportingUnit =
              ResultGroupQueryMappingKt.reportingSet {
                externalReportingSetId =
                  checkNotNull(plan.reportingUnitReportingSetId) {
                    "ResultGroupSpec $specIndex has no reporting unit ReportingSet"
                  }
              }
          is Slot.Component ->
            component =
              ResultGroupQueryMappingKt.reportingSet {
                externalReportingSetId = plan.components[slot.index].externalReportingSetId
              }
          is Slot.ComponentUnion ->
            componentUnion =
              ResultGroupQueryMappingKt.reportingSet {
                externalReportingSetId = plan.componentUnionReportingSetIds.getValue(slot.indexes)
              }
        }
      }
      // A slot that several metrics need, such as the reporting unit for its own metrics and for
      // unique reach, is mapped once.
      if (mapping !in mappings) {
        mappings += mapping
      }
    }

    /** Returns the indexes of the vectors that sum to [cmmsEventGroups] over [window]. */
    private fun vectorsFor(
      cmmsEventGroups: List<String>,
      filter: String,
      window: Window,
    ): List<Int> {
      val eventGroupsByDataProvider: Map<String, List<String>> =
        cmmsEventGroups
          .distinct()
          .groupBy { eventGroup ->
            requireNotNull(CmmsEventGroupKey.fromName(eventGroup)) {
                "Invalid EventGroup name $eventGroup"
              }
              .parentKey
              .toName()
          }
          .toSortedMap()
      return buildList {
        for ((dataProvider, eventGroups) in eventGroupsByDataProvider) {
          for (period in periods) {
            if (period.start >= window.start && period.end <= window.end) {
              val key = VectorKey(dataProvider, eventGroups.sorted(), filter, period)
              add(indexesByVector.getOrPut(key) { indexesByVector.size })
            }
          }
        }
      }
    }

    fun buildMultimeasurement(): Measurement.Multimeasurement {
      val vectorsByDataProvider: Map<String, List<Map.Entry<VectorKey, Int>>> =
        indexesByVector.entries.groupBy { it.key.dataProvider }
      return MeasurementKt.multimeasurement {
        for ((dataProvider, entries) in vectorsByDataProvider) {
          dataProviderVectors +=
            MeasurementKt.MultimeasurementKt.dataProviderVectors {
              this.dataProvider = dataProvider
              for ((key, index) in entries) {
                vectors +=
                  MeasurementKt.MultimeasurementKt.vector {
                    this.index = index
                    requisitionSpec = buildRequisitionSpec(key)
                  }
              }
            }
        }
        queries += this@ComputationBuilder.queries
      }
    }

    /**
     * Highest frequency a `BasicMetricSetSpec` needs a histogram bin for.
     *
     * @throws IllegalArgumentException if it is above [MAX_FREQUENCY]
     */
    private val ResultGroupMetricSpec.BasicMetricSetSpec.maxFrequency: Int
      get() {
        require(kPlusReach <= MAX_FREQUENCY) {
          "k_plus_reach $kPlusReach is above the multimeasurement limit of $MAX_FREQUENCY"
        }
        return maxOf(1, kPlusReach)
      }

    /**
     * Builds the ID of the query filling [slot] of `ResultGroupSpec` [specIndex] in [window]. The
     * ID depends only on the slot, so recompiling the same `BasicReport` yields the same IDs.
     */
    private fun buildQueryId(specIndex: Int, window: Window, slot: Slot): String {
      return listOf(
          specIndex.toString(),
          if (window.cumulative) "c" else "n",
          window.start.toString(),
          window.end.toString(),
          slot.id,
        )
        .joinToString("/")
    }

    // TODO(world-federation-of-advertisers/cross-media-measurement#5380): List each
    // DataProvider's EventGroups once and give each vector its own interval and filter.
    private fun buildRequisitionSpec(vectorKey: VectorKey): RequisitionSpec {
      val collectionInterval = interval {
        startTime = clock.toTimestamp(vectorKey.period.start)
        endTime = clock.toTimestamp(vectorKey.period.end)
      }
      return requisitionSpec {
        events =
          RequisitionSpecKt.events {
            for (eventGroup in vectorKey.eventGroups) {
              eventGroups +=
                RequisitionSpecKt.eventGroupEntry {
                  this.key = eventGroup
                  value =
                    RequisitionSpecKt.EventGroupEntryKt.value {
                      this.collectionInterval = collectionInterval
                      if (vectorKey.filter.isNotEmpty()) {
                        filter = RequisitionSpecKt.eventFilter { expression = vectorKey.filter }
                      }
                    }
                }
            }
          }
      }
    }
  }

  /** Converts dates to instants at the time of day and offset of the report start. */
  internal class ReportClock(effectiveReportStart: DateTime) {
    /** The report start, whose time of day and offset every window boundary shares. */
    @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Protobuf case fields cannot be null.
    private val start: ZonedDateTime =
      when (effectiveReportStart.timeOffsetCase) {
        DateTime.TimeOffsetCase.UTC_OFFSET ->
          effectiveReportStart.toOffsetDateTime().toZonedDateTime()
        DateTime.TimeOffsetCase.TIME_ZONE -> effectiveReportStart.toZonedDateTime()
        DateTime.TimeOffsetCase.TIMEOFFSET_NOT_SET ->
          throw IllegalArgumentException("effective_report_start has no time offset")
      }

    val reportStart: LocalDate = start.toLocalDate()

    fun toTimestamp(date: LocalDate): Timestamp = start.with(date).toInstant().toProtoTime()
  }

  companion object {
    /** Maximum number of queries in one multimeasurement. */
    const val MAX_QUERIES = 10_000

    /** Largest `max_frequency` of a multimeasurement query, the largest count a vector holds. */
    const val MAX_FREQUENCY = 127

    /**
     * Maximum worst-case encoded size of one multimeasurement's result, under the 4 MiB gRPC
     * message limit and the 10 MiB Spanner cell limit.
     */
    const val MAX_RESULT_BYTES: Long = 3L * 1024 * 1024

    /** Upper bound on a result cell's fixed fields: reach, impressions, variances, flags. */
    private const val CELL_BYTES = 60L

    /** Upper bound on a result cell's count and variance for one frequency bin. */
    private const val FREQUENCY_BIN_BYTES = 18L

    /** Upper bound on a result cell's value for one grouping path. */
    private const val GROUPING_PATH_BYTES = 36L

    /**
     * Returns the window ends of [metricFrequency] over [reportStart, reportEnd), following
     * `ReportsService` time interval generation: weekly windows end on the given day of the week,
     * with partial first and last windows.
     */
    @Suppress("WHEN_ENUM_CAN_BE_NULL_IN_JAVA") // Protobuf case fields cannot be null.
    private fun buildWindowEnds(
      metricFrequency: MetricFrequencySpec,
      reportStart: LocalDate,
      reportEnd: LocalDate,
    ): List<LocalDate> {
      return when (metricFrequency.selectorCase) {
        MetricFrequencySpec.SelectorCase.TOTAL -> listOf(reportEnd)
        MetricFrequencySpec.SelectorCase.WEEKLY -> {
          val dayOfWeek = java.time.DayOfWeek.valueOf(metricFrequency.weekly.name)
          buildList {
            var end: LocalDate = reportStart.with(TemporalAdjusters.nextOrSame(dayOfWeek))
            if (end == reportStart) {
              end = end.plusWeeks(1)
            }
            while (end < reportEnd) {
              add(end)
              end = end.plusWeeks(1)
            }
            add(reportEnd)
          }
        }
        MetricFrequencySpec.SelectorCase.SELECTOR_NOT_SET ->
          throw IllegalArgumentException("metric_frequency not set")
      }
    }
  }
}

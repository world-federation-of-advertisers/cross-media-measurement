/*
 * Copyright 2022 The Cross-Media Measurement Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */
package org.wfanet.measurement.eventdataprovider.eventfiltration

import com.google.api.expr.v1alpha1.Expr
import com.google.protobuf.Descriptors
import com.google.protobuf.Message
import org.projectnessie.cel.Ast
import org.projectnessie.cel.CEL.astToParsedExpr
import org.projectnessie.cel.CEL.parsedExprToAst
import org.projectnessie.cel.Env
import org.projectnessie.cel.EnvOption
import org.projectnessie.cel.Program
import org.projectnessie.cel.checker.Decls
import org.projectnessie.cel.common.types.BoolT
import org.projectnessie.cel.common.types.Err
import org.projectnessie.cel.common.types.pb.ProtoTypeRegistry
import org.projectnessie.cel.common.types.ref.Val
import org.wfanet.measurement.api.v2alpha.EventAnnotationsProto
import org.wfanet.measurement.api.v2alpha.EventTemplates
import org.wfanet.measurement.common.ProtoReflection.allDependencies
import org.wfanet.measurement.eventdataprovider.eventfiltration.EventFilters.matches
import org.wfanet.measurement.eventdataprovider.eventfiltration.validation.EventFilterValidationException
import org.wfanet.measurement.eventdataprovider.eventfiltration.validation.EventFilterValidator

/**
 * Compiles and evaluates event filters.
 *
 * Each event template is a CEL variable. A template comparison with `null`, such as `video != null`
 * or `video == null`, tests whether the event sets that template. Every other read of a template,
 * such as `video.viewed_fraction > 0.5`, sees the template's default message when the event does
 * not set it.
 */
object EventFilters {
  /**
   * Hidden variable holding the whole event, used to evaluate template presence checks.
   *
   * Filters cannot reference it.
   */
  private const val EVENT_VARIABLE = "__halo_event__"

  /**
   * Compiles a [Program] that should be fed into [matches] function to indicate if an event should
   * be filtered or not, based on the filtering [celExpr].
   *
   * @param eventMessageDescriptor protobuf descriptor of the event message type. This message type
   *   should contain fields of types that have been annotated with the
   *   `wfa.measurement.api.v2alpha.EventTemplateDescriptor` option.
   * @param celExpr Common Expression Language (CEL) expression defining the predicate to apply to
   *   event messages
   * @param operativeFields fields in [celExpr] that will be not be altered after the normalization
   *   operation. If provided, [celExpr] is normalized to operative negation normal form by bubbling
   *   down all the negation operations to the leafs by applying De Morgan's laws recursively and by
   *   setting all the leaf comparison nodes (e.g. x == 47 ) that contain any field other than the
   *   operative fields to true. If not provided or empty, the normalization operation will not be
   *   performed.
   * @throws [EventFilterValidationException] if [celExpr] is not valid.
   */
  fun compileProgram(
    eventMessageDescriptor: Descriptors.Descriptor,
    celExpr: String,
    operativeFields: Set<String> = emptySet(),
  ): Program {
    val env = createEnv(eventMessageDescriptor)
    val ast = compile(env, eventMessageDescriptor, celExpr, operativeFields)
    return env.program(ast)
  }

  /**
   * Compiles a [Program] like [compileProgram], additionally rejecting population fields that are
   * not present in [eventTemplateVersion].
   *
   * Unlike [compilePopulationProgram], conditions on non-population fields are kept as written.
   *
   * @param eventTemplateVersion event template version of the model line that [celExpr] targets
   * @throws [EventFilterValidationException] if [celExpr] is not valid or references a population
   *   field that is not present in [eventTemplateVersion].
   * @throws IllegalArgumentException if [eventTemplateVersion] is not positive or exceeds the
   *   current version of [eventMessageDescriptor].
   */
  fun compileVersionedProgram(
    eventMessageDescriptor: Descriptors.Descriptor,
    celExpr: String,
    eventTemplateVersion: Int,
  ): Program {
    val supportedFields = getSupportedPopulationFields(eventMessageDescriptor, eventTemplateVersion)
    val env = createEnv(eventMessageDescriptor)
    // Check the expression as written, where a template presence check names the template.
    val writtenAst = compile(env, eventMessageDescriptor, celExpr, rewritePresenceChecks = false)
    requireSupportedPopulationFields(
      writtenAst.expr,
      getUnsupportedPopulationFields(eventMessageDescriptor, supportedFields),
    )
    return env.program(compile(env, eventMessageDescriptor, celExpr))
  }

  /** Compiles a population filter while rejecting population fields outside the model's version. */
  fun compilePopulationProgram(
    eventMessageDescriptor: Descriptors.Descriptor,
    celExpr: String,
    eventTemplateVersion: Int,
  ): Program {
    val operativeFields = getSupportedPopulationFields(eventMessageDescriptor, eventTemplateVersion)
    val env = createEnv(eventMessageDescriptor)
    val ast = compile(env, eventMessageDescriptor, celExpr, rewritePresenceChecks = false)
    requireSupportedPopulationFields(
      ast.expr,
      getUnsupportedPopulationFields(eventMessageDescriptor, operativeFields),
    )
    return env.program(compile(env, eventMessageDescriptor, celExpr, operativeFields))
  }

  /** Returns the CEL path of a template field, e.g. `person.age_group`. */
  private fun templateFieldPath(field: Descriptors.FieldDescriptor): String =
    EventTemplates.getTemplateDescriptor(field.containingType).name + "." + field.name

  /** Returns the paths of population fields that are present in [eventTemplateVersion]. */
  private fun getSupportedPopulationFields(
    eventMessageDescriptor: Descriptors.Descriptor,
    eventTemplateVersion: Int,
  ): Set<String> =
    EventTemplates.getPopulationFields(eventMessageDescriptor, eventTemplateVersion)
      .map(::templateFieldPath)
      .toSet()

  /** Returns the paths of population fields that are not in [supportedFields]. */
  private fun getUnsupportedPopulationFields(
    eventMessageDescriptor: Descriptors.Descriptor,
    supportedFields: Set<String>,
  ): Set<String> {
    return eventMessageDescriptor.fields
      .flatMap { it.messageType.fields }
      .filter { it.options.getExtension(EventAnnotationsProto.templateField).populationAttribute }
      .map(::templateFieldPath)
      .toSet() - supportedFields
  }

  private fun requireSupportedPopulationFields(expr: Expr, unsupportedFields: Set<String>) {
    fun fieldPath(node: Expr): String? =
      when {
        node.hasIdentExpr() -> node.identExpr.name
        node.hasSelectExpr() ->
          fieldPath(node.selectExpr.operand)?.let { "$it.${node.selectExpr.field}" }
        else -> null
      }
    val selectedField = fieldPath(expr)
    val unsupportedField =
      selectedField?.let { selected ->
        unsupportedFields.firstOrNull { unsupported ->
          selected == unsupported ||
            selected.startsWith("$unsupported.") ||
            unsupported.startsWith("$selected.")
        }
      }
    if (unsupportedField != null) {
      throw EventFilterValidationException(
        EventFilterValidationException.Code.INVALID_CEL_EXPRESSION,
        "Population field $unsupportedField is unavailable in the model line's event-template version",
      )
    }
    // A resolved field path already includes its operands. Checking a supported leaf's template
    // separately would reject it whenever another field in that template is unavailable.
    if (expr.hasSelectExpr() && selectedField == null)
      requireSupportedPopulationFields(expr.selectExpr.operand, unsupportedFields)
    if (expr.hasCallExpr()) {
      if (expr.callExpr.hasTarget())
        requireSupportedPopulationFields(expr.callExpr.target, unsupportedFields)
      expr.callExpr.argsList.forEach { requireSupportedPopulationFields(it, unsupportedFields) }
    }
    if (expr.hasListExpr())
      expr.listExpr.elementsList.forEach { requireSupportedPopulationFields(it, unsupportedFields) }
  }

  /**
   * Compiles [celExpr] to an [Ast].
   *
   * Without [operativeFields], template comparisons with `null` become presence checks on
   * [EVENT_VARIABLE] if [rewritePresenceChecks] is true. With them, normalization replaces those
   * comparisons with `true`, as for other non-operative conditions.
   *
   * @throws [EventFilterValidationException] if [celExpr] is not valid.
   */
  private fun compile(
    env: Env,
    eventMessageDescriptor: Descriptors.Descriptor,
    celExpr: String,
    operativeFields: Set<String> = emptySet(),
    rewritePresenceChecks: Boolean = true,
  ): Ast {
    // Check the expression as written, before normalization can replace the reference.
    val parsed: Ast? = parse(env, celExpr)
    if (parsed != null && references(parsed.expr, EVENT_VARIABLE)) {
      throw EventFilterValidationException(
        EventFilterValidationException.Code.INVALID_CEL_EXPRESSION,
        "$EVENT_VARIABLE is reserved",
      )
    }
    val ast = EventFilterValidator.compile(env, celExpr, operativeFields)
    if (operativeFields.isNotEmpty() || !rewritePresenceChecks || parsed == null) {
      return ast
    }
    return withTemplatePresenceChecks(env, parsed, getTemplateNames(eventMessageDescriptor)) ?: ast
  }

  /** Parses [celExpr], or returns `null` if it is blank or does not parse. */
  private fun parse(env: Env, celExpr: String): Ast? {
    if (celExpr.isBlank()) {
      return null
    }
    val parsed = env.parse(celExpr)
    return if (parsed.hasIssues()) null else parsed.ast
  }

  /** Returns the names of the event template fields of [eventMessageDescriptor]. */
  private fun getTemplateNames(eventMessageDescriptor: Descriptors.Descriptor): Set<String> =
    eventMessageDescriptor.fields
      .filter { it.messageType.options.hasExtension(EventAnnotationsProto.eventTemplate) }
      .map { it.name }
      .toSet()

  /**
   * Returns [parsed] checked with each comparison of a template in [templateNames] with `null`
   * replaced by a presence check on [EVENT_VARIABLE], or `null` if it has no such comparison.
   *
   * `video != null` becomes `has(__halo_event__.video)` and `video == null` becomes
   * `!has(__halo_event__.video)`. A template variable is the template's default message when the
   * event does not set it, so comparing it with `null` would always find it present.
   *
   * [parsed] has already been validated, so it has no comprehensions and its comparisons are leaves
   * of Boolean operators.
   */
  private fun withTemplatePresenceChecks(env: Env, parsed: Ast, templateNames: Set<String>): Ast? {
    val expr: Expr = parsed.expr
    if (descendants(expr).none { templatePresenceCheck(it, templateNames) != null }) {
      return null
    }
    var nextId = descendants(expr).maxOf { it.id } + 1
    fun rewrite(node: Expr): Expr {
      val template = templatePresenceCheck(node, templateNames)
      if (template != null) {
        val presence =
          Expr.newBuilder()
            .setId(nextId++)
            .apply {
              selectExprBuilder
                .setOperand(
                  Expr.newBuilder().setId(nextId++).apply { identExprBuilder.name = EVENT_VARIABLE }
                )
                .setField(template)
                .setTestOnly(true)
            }
            .build()
        return if (node.callExpr.function == EventFilterValidator.EQUALS_OPERATOR) {
          Expr.newBuilder()
            .setId(node.id)
            .apply {
              callExprBuilder.setFunction(EventFilterValidator.NOT_OPERATOR).addArgs(presence)
            }
            .build()
        } else {
          presence.toBuilder().setId(node.id).build()
        }
      }
      if (!node.hasCallExpr()) {
        return node
      }
      val builder = node.toBuilder()
      builder.callExprBuilder.clearArgs()
      node.callExpr.argsList.forEach { builder.callExprBuilder.addArgs(rewrite(it)) }
      return builder.build()
    }
    val rewritten = astToParsedExpr(parsed).toBuilder().setExpr(rewrite(expr)).build()
    val checked = env.check(parsedExprToAst(rewritten))
    if (checked.hasIssues()) {
      throw EventFilterValidationException(
        EventFilterValidationException.Code.INVALID_CEL_EXPRESSION,
        checked.issues.toString(),
      )
    }
    return checked.ast
  }

  /**
   * Returns the template name if [expr] compares a template in [templateNames] with `null`, or
   * `null` otherwise.
   */
  private fun templatePresenceCheck(expr: Expr, templateNames: Set<String>): String? =
    EventFilterValidator.nullComparisonVariable(expr)?.takeIf { it in templateNames }

  /** Returns whether [expr] references the variable [name]. */
  private fun references(expr: Expr, name: String): Boolean =
    descendants(expr).any {
      (it.hasIdentExpr() && it.identExpr.name == name) ||
        (it.hasComprehensionExpr() &&
          (it.comprehensionExpr.iterVar == name || it.comprehensionExpr.accuVar == name))
    }

  /** Returns [expr] and every expression nested in it. */
  private fun descendants(expr: Expr): Sequence<Expr> = sequence {
    yield(expr)
    val children: List<Expr> =
      when (expr.exprKindCase) {
        Expr.ExprKindCase.SELECT_EXPR -> listOf(expr.selectExpr.operand)
        Expr.ExprKindCase.CALL_EXPR ->
          listOfNotNull(expr.callExpr.target.takeIf { expr.callExpr.hasTarget() }) +
            expr.callExpr.argsList
        Expr.ExprKindCase.LIST_EXPR -> expr.listExpr.elementsList
        Expr.ExprKindCase.STRUCT_EXPR ->
          expr.structExpr.entriesList.flatMap {
            listOfNotNull(it.mapKey.takeIf { _ -> it.hasMapKey() }, it.value)
          }
        Expr.ExprKindCase.COMPREHENSION_EXPR ->
          with(expr.comprehensionExpr) {
            listOf(iterRange, accuInit, loopCondition, loopStep, result)
          }
        else -> emptyList()
      }
    for (child in children) {
      yieldAll(descendants(child))
    }
  }

  /** Creates an [Env] from [eventMessageDescriptor]. */
  private fun createEnv(eventMessageDescriptor: Descriptors.Descriptor): Env {
    val celTypeRegistry: ProtoTypeRegistry =
      ProtoTypeRegistry.newRegistry().apply {
        registerDescriptor(eventMessageDescriptor.file)
        for (fileDescriptor in eventMessageDescriptor.file.allDependencies) {
          registerDescriptor(fileDescriptor)
        }
      }
    val celVariables =
      eventMessageDescriptor.fields
        .filter { it.messageType.options.hasExtension(EventAnnotationsProto.eventTemplate) }
        .map { field ->
          val fieldType =
            checkNotNull(
              celTypeRegistry.findFieldType(eventMessageDescriptor.fullName, field.name)
            ) {
              "Type not found for field ${field.fullName}"
            }
          Decls.newVar(field.name, fieldType.type)
        } + Decls.newVar(EVENT_VARIABLE, Decls.newObjectType(eventMessageDescriptor.fullName))
    return Env.newEnv(
      EnvOption.container(eventMessageDescriptor.fullName),
      EnvOption.customTypeAdapter(celTypeRegistry),
      EnvOption.customTypeProvider(celTypeRegistry),
      EnvOption.declarations(celVariables),
    )
  }

  /**
   * Indicates if an Event should be filtered or not, based on a Program previously compiled with
   * [compileProgram] function.
   *
   * @param event is a protobuf Message that contains each type of event template as fields. See
   *   `event_annotations.proto`. An unset template is its default message, except in comparisons
   *   with `null`, which test whether [event] sets it.
   *
   * Throws a [EventFilterException] with the following codes:
   * * [EventFilterException.Code.EVALUATION_ERROR]
   * * [EventFilterException.Code.INVALID_RESULT]
   */
  fun matches(event: Message, program: Program): Boolean {
    val variables: Map<String, Any> = buildMap {
      for (field in event.descriptorForType.fields) {
        put(field.name, event.getField(field))
      }
      put(EVENT_VARIABLE, event)
    }
    val result: Program.EvalResult = program.eval(variables)
    val value: Val = result.`val`
    if (value is Err) {
      throw EventFilterException(EventFilterException.Code.EVALUATION_ERROR, value.toString())
    }
    if (value !is BoolT) {
      throw EventFilterException(
        EventFilterException.Code.INVALID_RESULT,
        "Evaluation of CEL expression should result in a boolean value",
      )
    }
    return value.booleanValue()
  }
}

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

package org.wfanet.measurement.edpaggregator.resultsfulfiller

import com.google.api.expr.v1alpha1.Expr
import com.google.protobuf.Descriptors
import org.projectnessie.cel.Env
import org.wfanet.measurement.api.v2alpha.EventAnnotationsProto
import org.wfanet.measurement.api.v2alpha.MediaType

/**
 * Chooses the filter sent to a `DataProvider`'s impression-query function for validation.
 *
 * A media type impression qualification filter, such as AMI, becomes a disjunction of event
 * template presence checks, e.g. `(display != null) || (other != null) || (video != null)`. When
 * those checks accept every media type the selected `EventGroup`s declare, the filter selects every
 * impression of those `EventGroup`s, so the query asks for an unfiltered count with `true`. The
 * requisition itself is still fulfilled with its own filter.
 *
 * Any other filter is sent as is, including presence checks that accept only some or none of the
 * declared media types. Fulfillment currently reads an unset template as its default message, so
 * such checks select every impression there too; `true` is only sent where both readings agree.
 *
 * TODO(world-federation-of-advertisers/cross-media-measurement#5347): Once unset templates are null
 *   in fulfillment, evaluate presence-only filters per declared template and use a known zero,
 *   without a query, when no template matches.
 */
object ImpressionValidationFilter {
  /** Filter expression that asks the impression-query function for an unfiltered count. */
  const val UNFILTERED = "true"

  /**
   * Returns the filter expression to send for validation.
   *
   * @param expression the requisition's CEL filter expression
   * @param eventGroupMediaTypes media types declared by each selected `EventGroup`
   * @param eventDescriptor descriptor of the model line's event message
   * @return [UNFILTERED] if [expression] contains only presence checks that accept every declared
   *   media type, otherwise [expression]
   */
  fun validationFilter(
    expression: String,
    eventGroupMediaTypes: List<Set<MediaType>>,
    eventDescriptor: Descriptors.Descriptor,
  ): String {
    // Missing media types fail closed: without them the presence checks may not cover every
    // impression of the EventGroup.
    if (eventGroupMediaTypes.isEmpty() || eventGroupMediaTypes.any { it.isEmpty() }) {
      return expression
    }
    val possibleMediaTypes: Set<MediaType> = eventGroupMediaTypes.flatten().toSet()
    val acceptedMediaTypes: Set<MediaType> =
      presenceOnlyMediaTypes(expression, eventDescriptor) ?: return expression
    return if (acceptedMediaTypes.containsAll(possibleMediaTypes)) UNFILTERED else expression
  }

  /**
   * Returns the media types accepted by [expression] if it is only a disjunction of event template
   * presence checks, or `null` otherwise.
   *
   * Nested disjunctions are accepted. A template without a media type, an unknown field, or any
   * other expression returns `null`.
   */
  fun presenceOnlyMediaTypes(
    expression: String,
    eventDescriptor: Descriptors.Descriptor,
  ): Set<MediaType>? {
    if (expression.isBlank()) {
      return null
    }
    val parsed =
      try {
        Env.newEnv().parse(expression)
      } catch (e: Exception) {
        return null
      }
    if (parsed.hasIssues()) {
      return null
    }
    val mediaTypes = mutableSetOf<MediaType>()
    return if (collectMediaTypes(parsed.ast.expr, eventDescriptor, mediaTypes)) mediaTypes else null
  }

  /**
   * Adds the media types accepted by [expr] to [mediaTypes], returning whether [expr] is a
   * presence-only disjunction.
   */
  private fun collectMediaTypes(
    expr: Expr,
    eventDescriptor: Descriptors.Descriptor,
    mediaTypes: MutableSet<MediaType>,
  ): Boolean {
    if (!expr.hasCallExpr()) {
      return false
    }
    val call = expr.callExpr
    return when (call.function) {
      OR_OPERATOR ->
        call.argsList.isNotEmpty() &&
          call.argsList.all { collectMediaTypes(it, eventDescriptor, mediaTypes) }
      NOT_EQUALS_OPERATOR -> {
        val mediaType = presenceCheckMediaType(call.argsList, eventDescriptor) ?: return false
        mediaTypes += mediaType
        true
      }
      else -> false
    }
  }

  /** Returns the media type of the template in a `<template> != null` check, or `null`. */
  private fun presenceCheckMediaType(
    args: List<Expr>,
    eventDescriptor: Descriptors.Descriptor,
  ): MediaType? {
    if (args.size != 2) {
      return null
    }
    val (ident, constant) =
      when {
        args[0].hasIdentExpr() && args[1].isNullConstant() -> args[0] to args[1]
        args[1].hasIdentExpr() && args[0].isNullConstant() -> args[1] to args[0]
        else -> return null
      }
    check(constant.isNullConstant())
    val field: Descriptors.FieldDescriptor =
      eventDescriptor.findFieldByName(ident.identExpr.name) ?: return null
    if (field.type != Descriptors.FieldDescriptor.Type.MESSAGE) {
      return null
    }
    val options = field.messageType.options
    if (!options.hasExtension(EventAnnotationsProto.eventTemplate)) {
      return null
    }
    val mediaType: MediaType = options.getExtension(EventAnnotationsProto.eventTemplate).mediaType
    return mediaType.takeIf {
      it != MediaType.MEDIA_TYPE_UNSPECIFIED && it != MediaType.UNRECOGNIZED
    }
  }

  private fun Expr.isNullConstant(): Boolean = hasConstExpr() && constExpr.hasNullValue()

  private const val OR_OPERATOR = "_||_"
  private const val NOT_EQUALS_OPERATOR = "_!=_"
}

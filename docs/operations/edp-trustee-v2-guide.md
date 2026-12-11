# TrusTEE v2: EDP Implementation Guide

This guide is for an Event Data Provider (EDP) that fulfills TrusTEE v2
requisitions. TrusTEE v2 computes a multimeasurement: many queries, answered
from one frequency vector per EDP. The guide describes what the EDP has to
build, what the Halo libraries already provide, and what the EDP Aggregator
already does.

## What changes for an EDP

### One requisition serves many queries

Under TrusTEE v1, each `Measurement` produces one `Requisition` per EDP, and
the EDP sees the `MeasurementSpec` it is fulfilling. Under TrusTEE v2:

*   **The EDP no longer sees each measurement.** A multimeasurement carries a
    set of queries, and the queries stay on the `Measurement`, which the EDP
    never reads. The `MeasurementSpec` the EDP receives holds an empty
    `MultiMeasurementSpec` and the VID sampling interval.
*   **Requisitions do not match releases one to one.** The EDP fulfills one
    `Requisition` per vector of the multimeasurement. The TEE answers every
    query from those vectors, so one `Requisition` can contribute to many
    released results.

The noise mitigates this. The TEE uses deterministic truncated Laplace noise,
seeded from the data: the same data queried again gets the same noise, so
repeated or overlapping queries over the same data do not average the noise
away.

How an EDP accounts for its privacy budget under TrusTEE v2 is the EDP's
decision. This guide does not recommend a policy.

### What the EDP sends

The EDP sends one frequency vector per `Requisition`, built from the events
the `RequisitionSpec` selects:

*   One byte per VID in the VID sampling interval, in rank order (below).
*   Each byte is the VID's impression count, saturating at 127. A query's own
    `max_frequency` is applied later, in the TEE.
*   The vector is encrypted to the TEE with envelope encryption, as for
    TrusTEE v1, or sent in plaintext.

The EDP adds no noise to the vector. Noise and minimum thresholds are fixed in
the attested TEE image and are not on the `ProtocolConfig`. The EDP's
`k_anonymity_params` do not apply.

Optionally, the EDP also sends its impression count over the whole population,
in `FulfillmentDetails.impression`, either exact or noised by the EDP. If it is
not sent, the TEE derives one from the vector.

### What the requisition looks like

A TrusTEE v2 `Requisition` has:

*   `protocol_config.measurement_type` set to `MULTI`, and a `trus_tee_v2`
    protocol.
*   An unsigned `MeasurementSpec` in `unsigned_measurement_spec`, holding a
    `MultiMeasurementSpec`.
*   A plaintext, unsigned `RequisitionSpec` in `requisition_spec`, with no
    nonce. `encrypted_requisition_spec` is not set.

Nothing in a TrusTEE v2 requisition is encrypted to the EDP's key or signed by
the Measurement Consumer.

## Who does what

An EDP using the EDP Aggregator writes no code. An EDP with its own
implementation writes the steps marked "You".

| Step | EDP Aggregator | Own implementation |
| --- | --- | --- |
| List the `DataProvider`'s unfulfilled requisitions | Done | You, using the public `Requisitions` API |
| Recognize a TrusTEE v2 requisition and read its plaintext specs | Done | You (above) |
| Select the events the `RequisitionSpec` asks for (event groups, collection interval, filter) | Done | You |
| Map each VID to its rank-order index | Done | Halo library: [`InMemoryVidIndexMap`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/common/InMemoryVidIndexMap.kt) or [`ParallelInMemoryVidIndexMap`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/common/ParallelInMemoryVidIndexMap.kt), built from the `PopulationSpec` |
| Count impressions per VID over the VID sampling interval, saturating at 127 | Done | Halo library: [`FrequencyVectorBuilder`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/common/FrequencyVectorBuilder.kt) |
| Encrypt the vector and details to the TEE and build the `FulfillRequisition` requests | Done | Halo library: [`FulfillRequisitionRequestBuilder`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/trustee/FulfillRequisitionRequestBuilder.kt) `buildEncrypted` or `buildUnencrypted` |
| Find the Duchy to send to: the one `DuchyEntry` with `trus_tee_v2` | Done | You |
| Stream the requests to that Duchy's `RequisitionFulfillment` service | Done | You |
| Add noise to the vector | Not done: the TEE adds it | Not done: the TEE adds it |
| Impression count (optional) | Configure `trus_tee_v2_config` (below) | You, if you send one (below) |
| Declare the capability | You, once, with the CLI (below) | You, once, with the CLI (below) |

### Rank order

A VID's index in the vector is its rank among every VID in the
`PopulationSpec`, ordered by a salted hash of the VID, with ties broken by
VID. The TEE uses the same order. Use the Halo VID index maps rather than
reimplementing it: they share the ranking code with the TEE
([`VidHashing`](../../src/main/kotlin/org/wfanet/measurement/computation/VidHashing.kt)).

### Saturating at 127

The vector's bytes are signed, so a value above 127 reaches the TEE as a
negative count and is rejected. `FrequencyVectorBuilder` saturates at 127 for
a `MultiMeasurementSpec`. If you build the vector yourself, you must saturate
it: `FulfillRequisitionRequestBuilder` accepts values up to 255 and does not
check.

## Encryption

Encryption is the same as for TrusTEE v1. The EDP owns a KMS key and a
Workload Identity Federation provider that admits only the attested TEE image.
Set them up as described in
[Enabling TrusTEE on EDP](enabling-trustee-on-edp.md), and pass them to
`FulfillRequisitionRequestBuilder.EncryptionParams`.

The vector is encrypted with Tink streaming AEAD (`AES256_GCM_HKDF_1MB`) under
a new Data Encryption Key (DEK) per fulfillment, and the DEK is wrapped with
the EDP's Key Encryption Key (KEK). The impression count, if sent, is
encrypted under the same DEK.

## Impression count

### With the EDP Aggregator

Set `trus_tee_v2_config` in `ResultsFulfillerParams`:

| `impression_count_mode` | What is sent |
| --- | --- |
| `UNSPECIFIED` | Nothing. The TEE derives a count from the vector. |
| `UNNOISED` | The exact count of impressions, before saturating at 127. |
| `NOISED` | The count with deterministic truncated Laplace noise added by the EDP. Set `max_frequency_per_user` (1 to 127) to clip each VID's contribution, or leave it unset to clip dynamically. |

The count is over the whole population, not the VID sampling interval.

### With your own implementation

The count is optional. To send it, set `FulfillmentDetails.impression` and
pass it as `fulfillmentDetails` to `FulfillRequisitionRequestBuilder`, which
encrypts it with the vector.

*   For an exact count, keep a total of impressions before saturating, and set
    `noise_mechanism` to `NONE`.
*   For a noised count, the noise and histogram helpers are in the Halo
    [`computation`](../../src/main/kotlin/org/wfanet/measurement/computation)
    package. The EDP Aggregator's implementation, which you can follow, is
    [`TrusTeeV2ImpressionCount`](../../src/main/kotlin/org/wfanet/measurement/edpaggregator/resultsfulfiller/TrusTeeV2ImpressionCount.kt).
    Dynamic clipping is only in the EDP Aggregator.

## Declare the capability

The Kingdom issues TrusTEE v2 requisitions only to a `DataProvider` that
declares `trus_tee_v2_supported`. It is separate from `trus_tee_supported`.
Declare it only once the fulfillment path above is deployed.

```shell
MeasurementSystem \
  --tls-cert-file=edp_tls.pem \
  --tls-key-file=edp_tls.key \
  --cert-collection-file=kingdom_root.pem \
  --kingdom-public-api-target=<KINGDOM_PUBLIC_API_TARGET> \
  data-providers --name=dataProviders/<DATA_PROVIDER_ID> \
  update-capabilities --trus-tee-v2-supported
```

To withdraw it, pass `--trus-tee-v2-supported=false`.

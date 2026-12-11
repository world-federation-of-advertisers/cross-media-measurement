# TrusTEE v2: Guide for EDPs

This guide is for engineers at an Event Data Provider (EDP) that will fulfill
TrusTEE v2 requisitions. It covers what TrusTEE v2 changes for the EDP and what
the EDP must set up or build.

## What changes for you

TrusTEE v2 computes multimeasurements: one computation answers many queries.

*   **You no longer see each measurement.** The queries stay on the
    `Measurement`, which you do not read. The `MeasurementSpec` you receive
    holds only the VID sampling interval.
*   **Requisitions do not match releases one to one.** You fulfill one
    `Requisition` per frequency vector the multimeasurement needs, and the TEE
    answers every query from those vectors. One `Requisition` can contribute to
    many released results.
*   **Deterministic noise mitigates this.** The TEE adds deterministic
    truncated Laplace noise: the same data, queried again, gets the same noise,
    so repeated or overlapping queries over the same data do not average the
    noise away.

How you account for this in your privacy budget is your decision. This guide
does not recommend a policy.

You add no noise to what you send. Noise and minimum thresholds are fixed in
the attested TEE image.

## If you use the EDP Aggregator

You write no code.

1.  **Encryption.** If you already fulfill TrusTEE requisitions with
    encryption, nothing changes. Otherwise, set up the KMS key and Workload
    Identity Federation described in
    [Enabling TrusTEE on EDP](enabling-trustee-on-edp.md).
2.  **Impression count (optional).** You can send your impression count over
    the whole population alongside the vector. Set
    `trus_tee_v2_config.impression_count_mode` in `ResultsFulfillerParams`:

    | Mode | What is sent |
    | --- | --- |
    | `UNSPECIFIED` | Nothing. The TEE derives a count from the vector. |
    | `UNNOISED` | Your exact impression count. |
    | `NOISED` | Your impression count, with deterministic noise you add. Set `max_frequency_per_user` (1 to 127) to cap each VID's contribution, or leave it unset to cap dynamically. |

3.  [Declare the capability](#declare-the-capability).

## If you have your own implementation

### What you receive

A TrusTEE v2 `Requisition` has `protocol_config.measurement_type` set to
`MULTI` and a `trus_tee_v2` protocol. Its specs are in plaintext and unsigned:

*   `unsigned_measurement_spec`: a `MeasurementSpec` holding a
    `MultiMeasurementSpec` and the VID sampling interval.
*   `requisition_spec`: the `RequisitionSpec`, with no nonce.

Send the fulfillment to the one Duchy whose `DuchyEntry` has `trus_tee_v2`.

### What you send

One frequency vector per `Requisition`:

*   One byte per VID in the VID sampling interval, giving that VID's impression
    count for the events the `RequisitionSpec` selects.
*   VIDs in rank order, the same order the TEE uses. Use the Halo VID index map
    rather than reimplementing it.
*   Counts saturate at 127. Larger values reach the TEE as negative and are
    rejected.
*   Encrypted to the TEE, as for TrusTEE v1, or in plaintext.

Optionally, your impression count over the whole population in
`FulfillmentDetails.impression`, exact (`noise_mechanism` `NONE`) or with
noise you add. If you send it, count impressions before saturating at 127.

### Who builds what

| Step | Who |
| --- | --- |
| List your unfulfilled requisitions | You, with the public `Requisitions` API |
| Recognize a TrusTEE v2 requisition and read its specs | You |
| Select the events the `RequisitionSpec` asks for | You |
| Map each VID to its rank-order index | [`InMemoryVidIndexMap`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/common/InMemoryVidIndexMap.kt) or [`ParallelInMemoryVidIndexMap`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/common/ParallelInMemoryVidIndexMap.kt) |
| Build the vector, saturating at 127 | [`FrequencyVectorBuilder`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/common/FrequencyVectorBuilder.kt) |
| Build a noised impression count, if you send one | Noise and histogram helpers in [`computation`](../../src/main/kotlin/org/wfanet/measurement/computation); the EDP Aggregator's [`TrusTeeV2ImpressionCount`](../../src/main/kotlin/org/wfanet/measurement/edpaggregator/resultsfulfiller/TrusTeeV2ImpressionCount.kt) is an example |
| Encrypt the vector and impression count, and build the requests | [`FulfillRequisitionRequestBuilder`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/trustee/FulfillRequisitionRequestBuilder.kt), with the KMS and Workload Identity Federation settings from [Enabling TrusTEE on EDP](enabling-trustee-on-edp.md) |
| Send the requests to the Duchy | You |

If you build the vector without `FrequencyVectorBuilder`, saturate it at 127
yourself: `FulfillRequisitionRequestBuilder` does not check.

## Declare the capability

The Kingdom sends TrusTEE v2 requisitions only to EDPs that declare
`trus_tee_v2_supported`, which is separate from TrusTEE v1's
`trus_tee_supported`. Declare it once the steps above are deployed.

```shell
MeasurementSystem \
  --tls-cert-file=edp_tls.pem \
  --tls-key-file=edp_tls.key \
  --cert-collection-file=kingdom_root.pem \
  --kingdom-public-api-target=<KINGDOM_PUBLIC_API_TARGET> \
  data-providers --name=dataProviders/<DATA_PROVIDER_ID> \
  update-capabilities --trus-tee-v2-supported
```

To stop receiving TrusTEE v2 requisitions, pass `--trus-tee-v2-supported=false`.

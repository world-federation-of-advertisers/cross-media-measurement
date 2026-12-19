# TrusTEE v2: Guide for EDPs

> **Note:** TrusTEE v2 is not released yet. This guide describes the planned
> behavior, which may change before release.

This guide is for engineers at an Event Data Provider (EDP) that will fulfill
TrusTEE v2 requisitions, and for operators of an EDP Aggregator that fulfills
them for EDPs. The operator is often the market operator. It covers only what
differs from TrusTEE v1. Encryption and noise are the same as for TrusTEE v1 with deterministic noise:
see [Enabling TrusTEE on EDP](enabling-trustee-on-edp.md) and
[TrusTEE Deterministic Noise: Guide for EDPs](edp-trustee-deterministic-noise-guide.md).

## At a glance

If you already fulfill TrusTEE v1 requisitions, this is all that changes:

| | EDP using an EDP Aggregator | EDP Aggregator operator | EDP with its own implementation |
| --- | --- | --- | --- |
| Code | None | Deploy an EDP Aggregator release that supports TrusTEE v2 | Accept requisitions whose `measurement_type` is `MULTI`, and skip decrypting and verifying their specs |
| Params | Optionally, choose an [impression count](#if-an-edp-aggregator-fulfills-for-you) mode | Set the mode the EDP chose | None |
| Capability | [Declare](#declare-the-capability) `trus_tee_v2_supported`, unless the operator holds your `DataProvider` credentials | Declare it for the EDP, if it holds the EDP's credentials | [Declare](#declare-the-capability) `trus_tee_v2_supported` |

Event selection, the frequency vector, encryption to the TEE, and sending the
fulfillment to the Duchy are the same as for TrusTEE v1.

## What changes for you

TrusTEE v2 computes multimeasurements: one computation answers many queries.

*   **You no longer see each measurement.** The queries stay on the
    `Measurement`, which you do not read. The `MeasurementSpec` you receive
    holds only the VID sampling interval.
*   **Requisitions do not match releases one to one.** You fulfill one
    `Requisition` per frequency vector the multimeasurement needs, and the TEE
    answers every query from those vectors. One `Requisition` can contribute to
    many released results.
*   **Deterministic noise mitigates this.** As in TrusTEE v1, the same data
    gets the same noise, so repeated or overlapping queries over it do not
    average the noise away.

How you account for this in your privacy budget is your decision. This guide
does not recommend a policy.

## If an EDP Aggregator fulfills for you

You write no code.

1.  **Impression count (optional).** You can choose to send your impression
    count over the whole population alongside the vector. The EDP Aggregator
    operator sets your choice as `trus_tee_v2_config.impression_count_mode` in
    its `ResultsFulfillerParams` for your `DataProvider`:

    | Mode | What is sent |
    | --- | --- |
    | `UNSPECIFIED` | Nothing. The TEE derives a count from the vector. |
    | `UNNOISED` | Your exact impression count. |
    | `NOISED` | Your impression count, with deterministic noise that the EDP Aggregator adds. Set `max_frequency_per_user` (1 to 127) to cap each VID's contribution, or leave it unset to cap dynamically. |

2.  [Declare the capability](#declare-the-capability). Whoever holds your
    `DataProvider` credentials does this: you, or the operator if it holds
    them.

## If you have your own implementation

A TrusTEE v2 requisition has `protocol_config.measurement_type` set to `MULTI`.
Its specs arrive in plaintext and unsigned, so there is nothing to decrypt or
verify. Otherwise, fulfilling it divides as for TrusTEE v1:

| Step | Who |
| --- | --- |
| Find your requisitions and select the events each one asks for | You |
| Turn those events into a frequency vector | [Halo EDP library](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/common) |
| Encrypt it to the TEE and build the fulfillment | [Halo EDP library](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/trustee) |
| Send it to the Duchy | You |
| Count your impressions, if you send the optional count | You |

The request header differs from TrusTEE v1. In
`FulfillRequisitionRequest.Header`, set `trus_tee_v2` instead of `trus_tee`, and
leave `nonce` and `requisition_fingerprint` unset. The Duchy rejects a TrusTEE
v1 header for a `MULTI` requisition, even if the frequency vector is valid.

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

# TrusTEE Deterministic Noise: EDP Implementation Guide

This guide is for an Event Data Provider (EDP) that fulfills TrusTEE
requisitions and wants to support the `DETERMINISTIC_TRUNCATED_LAPLACE` noise
mechanism. It describes what the EDP has to build, what the Halo libraries
already provide, and what the EDP Aggregator already does.

The rollout order across the Kingdom, Duchies and EDPs is in
[Enabling Deterministic Noise for TrusTEE](enabling-deterministic-noise.md).
This guide does not repeat it.

## What changes for an EDP

Nothing in what the EDP sends. Under every TrusTEE noise mechanism the EDP
sends the same frequency vector, encrypted to the TEE or in plaintext. The EDP
adds no noise of its own.

The noise is drawn inside the attested TrusTEE image:

*   The noise is a truncated Laplace targeting (ε = 1.0, δ = 0.001), compiled
    into the image
    ([`DeterministicTruncatedLaplaceParams`](../../src/main/kotlin/org/wfanet/measurement/computation/DeterministicTruncatedLaplaceParams.kt)).
*   The seed is derived from the aggregated frequency vector and the number of
    contributions to it. The same data queried again gets the same noise, so
    repeating a query does not average the noise away. Different data gets
    different noise.
*   `reach_dp_params` and `frequency_dp_params` on the `MeasurementSpec` are
    ignored by the TEE under this mechanism. They do not describe the noise
    that is applied.

What an EDP must do is:

1.  Accept requisitions that carry the mechanism.
2.  Declare the capability on its `DataProvider`.

## Who does what

The table lists every step of fulfilling a TrusTEE requisition. An EDP using
the EDP Aggregator writes no code. An EDP with its own implementation writes
the steps marked "You".

| Step | EDP Aggregator | Own implementation |
| --- | --- | --- |
| List the `DataProvider`'s unfulfilled requisitions | Done | You, using the public `Requisitions` API |
| Decrypt the `RequisitionSpec` | Done | Halo library: `decryptRequisitionSpec` in `consent-signaling-client` |
| Select the events the `RequisitionSpec` asks for (event groups, collection interval, filter) | Done | You |
| Map each VID to its frequency vector index | Done | Halo library: [`InMemoryVidIndexMap`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/common/InMemoryVidIndexMap.kt), built from the `PopulationSpec` |
| Count impressions per VID over the VID sampling interval, capped at the maximum frequency | Done | Halo library: [`FrequencyVectorBuilder`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/common/FrequencyVectorBuilder.kt) |
| Encrypt the vector to the TEE and build the `FulfillRequisition` requests | Done | Halo library: [`FulfillRequisitionRequestBuilder`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/trustee/FulfillRequisitionRequestBuilder.kt) `buildEncrypted` or `buildUnencrypted` |
| Stream the requests to the Duchy's `RequisitionFulfillment` service | Done | You |
| Add noise | Not done: the TEE adds it | Not done: the TEE adds it |
| Accept `DETERMINISTIC_TRUNCATED_LAPLACE` | Configure `supported_noise_types` (below) | You, if your code validates the mechanism (below) |
| Declare the capability | You, once, with the CLI (below) | You, once, with the CLI (below) |

Encryption to the TEE needs cloud resources (KMS key, Workload Identity
Federation) that the EDP owns. They are the same for every TrusTEE noise
mechanism and are set up as described in
[Enabling TrusTEE on EDP](enabling-trustee-on-edp.md).

## Accept the mechanism

### With the EDP Aggregator

If `multi_party_config.supported_noise_types` in your `ResultsFulfillerParams`
is populated, add the mechanism and redeploy the fulfiller:

```textproto
multi_party_config {
  supported_noise_types: CONTINUOUS_GAUSSIAN
  supported_noise_types: DETERMINISTIC_TRUNCATED_LAPLACE
}
```

If the list is empty, the EDP Aggregator does not check the mechanism and
nothing needs to change.

### With your own implementation

The mechanism is stamped on the requisition at
`ProtocolConfig.Protocol.TrusTee.noise_mechanism`. If your code checks it
before fulfilling, it must accept `DETERMINISTIC_TRUNCATED_LAPLACE`. If your
code does not check it, nothing needs to change.

## Declare the capability

Do this only after the previous step is deployed. The Kingdom starts sending
the mechanism to an EDP as soon as every EDP on a `Measurement` has declared
it, and a fulfillment path that rejects it would then refuse those
requisitions.

```shell
MeasurementSystem \
  --tls-cert-file=edp_tls.pem \
  --tls-key-file=edp_tls.key \
  --cert-collection-file=kingdom_root.pem \
  --kingdom-public-api-target=<KINGDOM_PUBLIC_API_TARGET> \
  data-providers --name=dataProviders/<DATA_PROVIDER_ID> \
  update-capabilities --noise-mechanism-deterministic-truncated-laplace-supported
```

To withdraw it, pass
`--noise-mechanism-deterministic-truncated-laplace-supported=false`.

## Verify

A requisition fulfilled under the mechanism has
`ProtocolConfig.Protocol.TrusTee.noise_mechanism` set to
`DETERMINISTIC_TRUNCATED_LAPLACE`. If it carries another mechanism, see
[Verification](enabling-deterministic-noise.md#verification) for the gates the
Kingdom applies and how to find which `DataProvider` is missing the
capability.

# TrusTEE Deterministic Noise: Guide for EDPs

This guide is for engineers at an Event Data Provider (EDP) that fulfills
TrusTEE requisitions. It covers what the EDP must change to support the
`DETERMINISTIC_TRUNCATED_LAPLACE` noise mechanism. The market operator's steps
for the Kingdom and Duchies are in
[Enabling Deterministic Noise for TrusTEE](enabling-deterministic-noise.md).

## What changes for you

What you send does not change. You send the same frequency vector as for any
other TrusTEE requisition, and you add no noise.

The TEE adds the noise:

*   The same data, queried again, gets the same noise. Repeating a query does
    not average the noise away.
*   The noise parameters are fixed in the attested TEE image at ε = 1.0 and
    δ = 0.001.
*   The `reach_dp_params` and `frequency_dp_params` on the `MeasurementSpec` are
    not used under this mechanism, so they do not describe the noise applied.

You make two changes, in this order:

1.  Accept requisitions that carry the mechanism.
2.  Declare that you support it.

The order matters. Once every EDP on a `Measurement` has declared support, the
Kingdom starts sending the mechanism, and requisitions your fulfillment path
does not accept are refused.

## If you use the EDP Aggregator

You write no code.

1.  If `multi_party_config.supported_noise_types` in your
    `ResultsFulfillerParams` is populated, add the mechanism and redeploy the
    fulfiller. If it is empty, skip this step.

    ```textproto
    multi_party_config {
      supported_noise_types: CONTINUOUS_GAUSSIAN
      supported_noise_types: DETERMINISTIC_TRUNCATED_LAPLACE
    }
    ```

2.  [Declare the capability](#declare-the-capability).

## If you have your own implementation

1.  If your code checks `ProtocolConfig.Protocol.TrusTee.noise_mechanism`
    before fulfilling, make it accept `DETERMINISTIC_TRUNCATED_LAPLACE`. If it
    does not check it, skip this step.
2.  [Declare the capability](#declare-the-capability).

Nothing else changes. For reference, this is how fulfilling a TrusTEE
requisition divides between your code and the Halo libraries:

| Step | Who |
| --- | --- |
| List your unfulfilled requisitions | You, with the public `Requisitions` API |
| Decrypt the `RequisitionSpec` | `decryptRequisitionSpec` in `consent-signaling-client` |
| Select the events the `RequisitionSpec` asks for | You |
| Map each VID to its index in the frequency vector | [`InMemoryVidIndexMap`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/common/InMemoryVidIndexMap.kt) |
| Build the frequency vector over the VID sampling interval | [`FrequencyVectorBuilder`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/common/FrequencyVectorBuilder.kt) |
| Encrypt it to the TEE and build the requests | [`FulfillRequisitionRequestBuilder`](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/trustee/FulfillRequisitionRequestBuilder.kt) |
| Send the requests to the Duchy | You |

## Declare the capability

Do this only after the previous steps are deployed.

```shell
MeasurementSystem \
  --tls-cert-file=edp_tls.pem \
  --tls-key-file=edp_tls.key \
  --cert-collection-file=kingdom_root.pem \
  --kingdom-public-api-target=<KINGDOM_PUBLIC_API_TARGET> \
  data-providers --name=dataProviders/<DATA_PROVIDER_ID> \
  update-capabilities --noise-mechanism-deterministic-truncated-laplace-supported
```

To roll back, withdraw the capability first
(`--noise-mechanism-deterministic-truncated-laplace-supported=false`), then
revert the previous steps.

A requisition that uses the mechanism has
`ProtocolConfig.Protocol.TrusTee.noise_mechanism` set to
`DETERMINISTIC_TRUNCATED_LAPLACE`.

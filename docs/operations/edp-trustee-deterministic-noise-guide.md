# TrusTEE Deterministic Noise: Guide for EDPs

This guide is for engineers at an Event Data Provider (EDP) that fulfills
TrusTEE requisitions, and for operators of an EDP Aggregator that fulfills them
for EDPs. The operator is often the market operator. It covers what changes to
support the `DETERMINISTIC_TRUNCATED_LAPLACE` noise mechanism. The market
operator's steps for the Kingdom and Duchies are in
[Enabling Deterministic Noise for TrusTEE](enabling-deterministic-noise.md).

## At a glance

If you already fulfill TrusTEE requisitions, this is all that changes:

| | EDP using an EDP Aggregator | EDP Aggregator operator | EDP with its own implementation |
| --- | --- | --- | --- |
| Code | None | None | None, unless you check the noise mechanism: then also accept `DETERMINISTIC_TRUNCATED_LAPLACE` |
| Params | None | Add the mechanism, only if the fulfiller's `supported_noise_types` is set | None |
| Capability | [Declare](#declare-the-capability) it, unless the operator holds your `DataProvider` credentials | Declare it for the EDP, if it holds the EDP's credentials | [Declare](#declare-the-capability) it |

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

## If an EDP Aggregator fulfills for you

You write no code. The EDP Aggregator operator does step 1.

1.  If `multi_party_config.supported_noise_types` in the operator's
    `ResultsFulfillerParams` for your `DataProvider` is populated, the operator
    adds the mechanism and redeploys the fulfiller. If it is empty, skip this
    step.

    ```textproto
    multi_party_config {
      supported_noise_types: CONTINUOUS_GAUSSIAN
      supported_noise_types: DETERMINISTIC_TRUNCATED_LAPLACE
    }
    ```

2.  [Declare the capability](#declare-the-capability). Whoever holds your
    `DataProvider` credentials does this: you, or the operator if it holds
    them.

## If you have your own implementation

1.  If your code checks `ProtocolConfig.Protocol.TrusTee.noise_mechanism`
    before fulfilling, make it accept `DETERMINISTIC_TRUNCATED_LAPLACE`. If it
    does not check it, skip this step.
2.  [Declare the capability](#declare-the-capability).

Nothing else changes. For reference, fulfilling a TrusTEE requisition divides
like this:

| Step | Through an EDP Aggregator | Own implementation |
| --- | --- | --- |
| Find your requisitions and select the events each one asks for | Done | You |
| Turn those events into a frequency vector | Done | [Halo EDP library](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/common) |
| Encrypt it to the TEE and build the fulfillment | Done | [Halo EDP library](../../src/main/kotlin/org/wfanet/measurement/eventdataprovider/requisition/v2alpha/trustee) |
| Send it to the Duchy | Done | You |
| Add noise | No one: the TEE does | No one: the TEE does |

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

To roll back:

1.  Withdraw the capability
    (`--noise-mechanism-deterministic-truncated-laplace-supported=false`). This
    affects only new measurements.
2.  Keep accepting requisitions that use the mechanism until every one already
    issued to you is fulfilled or closed.
3.  Revert the previous steps.

A requisition that uses the mechanism has
`ProtocolConfig.Protocol.TrusTee.noise_mechanism` set to
`DETERMINISTIC_TRUNCATED_LAPLACE`.

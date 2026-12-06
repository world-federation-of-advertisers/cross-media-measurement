# DO_NOT_SUBMIT: Re-adopt original immutable identities after the partial dev apply.
# This file belongs only to the validation branch, never to a release PR.
import {
  for_each = var.impression_scrub_dev_fixture_enabled ? { fixture = "projects/halo-cmm-dev/locations/global/keyRings/edpa-scrub-fixture" } : {}
  to       = module.edp_aggregator.google_kms_key_ring.impression_scrub_fixture[each.key]
  id       = each.value
}
import {
  for_each = var.impression_scrub_dev_fixture_enabled ? { fixture = "projects/halo-cmm-dev/locations/global/keyRings/edpa-scrub-fixture/cryptoKeys/impressions" } : {}
  to       = module.edp_aggregator.google_kms_crypto_key.impression_scrub_fixture[each.key]
  id       = each.value
}
import {
  for_each = var.impression_scrub_dev_fixture_enabled ? { fixture = "projects/halo-cmm-dev/serviceAccounts/impression-scrub-sa@halo-cmm-dev.iam.gserviceaccount.com" } : {}
  to       = module.edp_aggregator.module.impression_scrub_tee[each.key].google_service_account.mig_service_account
  id       = each.value
}

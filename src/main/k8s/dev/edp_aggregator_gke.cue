// Copyright 2025 The Cross-Media Measurement Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package k8s

_secretName:             string @tag("secret_name")
_systemApiAddressName:   "edp-aggregator-system"
#KingdomPublicApiTarget: string @tag("kingdom_public_api_target")

// Name of K8s service account for the internal API server.
#InternalEdpAggregatorServerServiceAccount: "internal-edp-aggregator-server"

// Name of K8s service account for the sync-event-group-activities CronJob.
// Bound via Workload Identity to the edpa-event-group-sync GCP SA (which has
// storage.objectAdmin on the spot-data bucket).
#SyncEventGroupActivitiesServiceAccount: "sync-event-group-activities"

// Sized for the concurrent calls the VID-labeling pipeline makes against the system API server.
#SystemServerResourceRequirements: ResourceRequirements=#ResourceRequirements & {
	requests: {
		cpu:    "100m"
		memory: "1Gi"
	}
	limits: {
		memory: ResourceRequirements.requests.memory
	}
}

// Sized for the concurrent calls the VID-labeling pipeline makes against the internal API server.
#InternalServerResourceRequirements: ResourceRequirements=#ResourceRequirements & {
	requests: {
		cpu:    "100m"
		memory: "1Gi"
	}
	limits: {
		memory: ResourceRequirements.requests.memory
	}
}

#ImpressionScrubEnabled:    string | *"false" @tag("impression_scrub_enabled")
#ImpressionDeletionEnabled: string | *"false" @tag("impression_deletion_enabled")

objectSets: [
	defaultNetworkPolicies,
	edpAggregator.serviceAccounts,
	edpAggregator.configMaps,
	edpAggregator.deployments,
	edpAggregator.deploymentPodDisruptionBudgets,
	edpAggregator.services,
	edpAggregator.networkPolicies,
	edpAggregator.cronJobs,
]

edpAggregator: #EdpAggregator & {

	_edpAggregatorSecretName:  _secretName
	_verboseGrpcServerLogging: true

	if #ImpressionScrubEnabled == "true" {
		_enableScrubRelay: true
		_scrubRankStoragePrefixes: ["edpa-scrub-cloud-fixture=gs://\(#GCloudProject)-edpa-scrub-fixture/ranks"]
		_scrubOperatorCertFile: "edpa_tee_app_tls.pem"
	}

	if #ImpressionDeletionEnabled == "true" {
		_impressionDeletionSubmitterCertFile: "edpa_deletion_submitter_tls.pem"
		_systemApiCertCollectionFile:         "system_api_trusted_certs.pem"
		_impressionDeletionDataProvider:      "dataProviders/edpa-scrub-cloud-fixture"
	}

	_spannerConfig: database: "edp-aggregator"

	serviceAccounts: {
		"\(#InternalEdpAggregatorServerServiceAccount)": #WorkloadIdentityServiceAccount & {
			_iamServiceAccountName: "edp-aggregator-internal"
		}
		"\(#SyncEventGroupActivitiesServiceAccount)": #WorkloadIdentityServiceAccount & {
			_iamServiceAccountName: "edpa-event-group-sync"
		}
	}

	configMaps: "java": #JavaConfigMap

	deploymentPodDisruptionBudgets: {
		"edp-aggregator-internal-api-server": spec: minAvailable: 1
		"edp-aggregator-system-api-server": spec: minAvailable:   1
	}

	deployments: [Name=string]: spec: {
		replicas: 2
		// Prefer different nodes without blocking scheduling when capacity is limited.
		template: spec: topologySpreadConstraints: [{
			maxSkew:           1
			topologyKey:       "kubernetes.io/hostname"
			whenUnsatisfiable: "ScheduleAnyway"
			labelSelector:     edpAggregator.deployments[Name].spec.selector
		}]
	}

	deployments: {
		"edp-aggregator-internal-api-server": {
			_container: {
				_javaOptions: maxHeapSize: "512M"
				resources: #InternalServerResourceRequirements
			}
			spec: template: spec: #ServiceAccountPodSpec & {
				serviceAccountName: #InternalEdpAggregatorServerServiceAccount
			}
		}
		"edp-aggregator-system-api-server": {
			_container: {
				_javaOptions: maxHeapSize: "512M"
				resources: #SystemServerResourceRequirements
			}
		}
	}
	services: {
		"edp-aggregator-system-api-server": _ipAddressName: _systemApiAddressName
	}

	_syncEventGroupActivitiesServiceAccountName:         #SyncEventGroupActivitiesServiceAccount
	_recoverMissingImpressionMetadataServiceAccountName: #SyncEventGroupActivitiesServiceAccount

	// Per-EDP arg lists for sync-event-group-activities. Each EDP has an entry
	// here; the textproto config for that EDP is staged into the edp-aggregator
	// ConfigMap by the deploy workflow and mounted at /etc/halo-cmms/edp-aggregator/config/.
	// Schedule defaults to daily at 06:00 UTC (see edp_aggregator.cue
	// _syncEventGroupActivitiesCronSchedule).
	_syncEventGroupActivitiesArgs: "edp7": {
		tlsSecret: "edp7-tls"
		args: [
			"--config-file=/etc/halo-cmms/edp-aggregator/config/event-group-activity-sync-config-edp7.textproto",
			"--tls-cert-file=/etc/halo-cmms/edp-aggregator/edp7-tls/tls.crt",
			"--tls-key-file=/etc/halo-cmms/edp-aggregator/edp7-tls/tls.key",
			"--cert-collection-file=/etc/halo-cmms/edp-aggregator/config/kingdom_root.pem",
			"--list-page-size=1000",
			"--throttler-minimum-interval=100ms",
			// Start with a SYNC preview. Use PATCH for explicit operations or remove
			// --preview for full reconciliation after validating a run.
			"--mode=sync",
			"--preview",
		]
	}

	// Reconcile the last 90 date folders once per week. The schedule defaults
	// to Sundays at 06:00 UTC in edp_aggregator.cue.
	_recoverMissingImpressionMetadataArgs: "edp7": {
		tlsSecrets: ["edp7-tls", "data-availability-tls"]
		args: [
			"--config-file=/etc/halo-cmms/edp-aggregator/config/data-availability-recovery-config-edp7.textproto",
			"--kingdom-public-api-target=\(#KingdomPublicApiTarget)",
			"--impression-metadata-api-target=edp-aggregator-system-api-server:8443",
			"--impression-metadata-api-cert-host=localhost",
			"--lookback-days=90",
			"--end-days-ago=0",
			"--impression-metadata-batch-size=100",
			"--throttler-minimum-interval=100ms",
		]
	}
}

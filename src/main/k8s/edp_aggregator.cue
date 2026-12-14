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

let MountRoot = "/etc/\(#AppName)/edp-aggregator"

#EdpAggregator: {

	_verboseGrpcServerLogging: bool | *false
	_verboseGrpcClientLogging: bool | *false

	_spannerConfig: #SpannerConfig

	_edpAggregatorInternalApiTarget: #GrpcTarget & {
		serviceName:           "edp-aggregator-internal-api-server"
		certificateHost:       "localhost"
		targetOption:          "--edp-aggregator-internal-api-target"
		certificateHostOption: "--edp-aggregator-internal-api-cert-host"
	}

	_imageSuffixes: [_=string]: string
	_imageSuffixes: {
		"edp-aggregator-system-api-server":    string | *"edp-aggregator/system-api"
		"edp-aggregator-internal-api-server":  string | *"edp-aggregator/internal-api"
		"update-edp-aggregator-schema":        string | *"edp-aggregator/update-schema"
		"sync-event-group-activities":         string | *"edp-aggregator/sync-event-group-activities"
		"recover-missing-impression-metadata": string | *"edp-aggregator/recover-missing-impression-metadata"
	}
	_imageConfigs: [_=string]: #ImageConfig
	_imageConfigs: {
		for name, suffix in _imageSuffixes {
			"\(name)": {repoSuffix: suffix}
		}
	}
	_images: {
		for name, config in _imageConfigs {
			"\(name)": config.image
		}
	}

	_edpAggregatorSecretName:              string
	_enableScrubRelay:                     bool | *false
	_scrubRankStoragePrefixes:             *[] | [...string]
	_scrubManagedRawStoragePrefixes:       *[] | [...string]
	_scrubOperatorCertFile?:               string
	_impressionDeletionSubmitterCertFile?: string
	_systemApiCertCollectionFile:          string | *"trusted_certs.pem"
	_impressionDeletionDataProvider?:      string

	// Enabling coordinated deletion also requires the existing EDPA worker identity and relay.
	if _impressionDeletionSubmitterCertFile != _|_ {
		_enableScrubRelay:      true
		_scrubOperatorCertFile: string
	}

	_debugVerboseGrpcClientLoggingFlag: "--debug-verbose-grpc-client-logging=\(_verboseGrpcClientLogging)"
	_debugVerboseGrpcServerLoggingFlag: "--debug-verbose-grpc-server-logging=\(_verboseGrpcServerLogging)"

	// Schedule for the per-EDP sync-event-group-activities cronjobs. Override in
	// the env-specific overlay (default: daily at 06:00 UTC).
	_syncEventGroupActivitiesCronSchedule: string | *"0 6 * * *"

	// Per-EDP sync-event-group-activities cronjob configs. The overlay sets one
	// entry per EDP. Empty by default — entries produce no cronjob.
	//
	// args: CLI flags passed to the sync-event-group-activities container.
	// tlsSecret: name of the K8s Secret holding this EDP's TLS cert/key
	//   (mounted at MountRoot/<tlsSecret>; cert/key files inside named tls.crt,
	//   tls.key per the secretGenerator convention).
	_syncEventGroupActivitiesArgs: [string]: {
		args: [...string]
		tlsSecret: string
	}

	// Schedule for the per-EDP data availability recovery CronJobs. Override in
	// the env-specific overlay (default: Sundays at 06:00 UTC).
	_recoverMissingImpressionMetadataCronSchedule: string | *"0 6 * * 0"

	// Per-EDP recovery CronJob configs. The overlay sets one entry per EDP.
	// Empty by default, so entries produce no CronJob unless configured.
	//
	// args: CLI flags passed to the recovery container.
	// tlsSecrets: K8s Secrets containing the EDP and data-availability TLS files.
	_recoverMissingImpressionMetadataArgs: [string]: {
		args: [...string]
		tlsSecrets: [...string]
	}

	services: [Name=_]: #GrpcService & {
		metadata: {
			_component: "edp-aggregator"
			name:       Name
		}
	}

	services: {
		"edp-aggregator-internal-api-server": {}
		"edp-aggregator-system-api-server": #ExternalService
	}

	deployments: [Name=_]: #ServerDeployment & {
		_name:       Name
		_secretName: _edpAggregatorSecretName
		_system:     "edp-aggregator"
		_container: {
			image: _images[_name]
		}
	}
	deployments: {
		"edp-aggregator-internal-api-server": {
			_container: args: [
						_debugVerboseGrpcServerLoggingFlag,
						"--cert-collection-file=\(MountRoot)/config/trusted_certs.pem",
						"--tls-cert-file=\(MountRoot)/tls/tls.crt",
						"--tls-key-file=\(MountRoot)/tls/tls.key",
						if _enableScrubRelay {"--impression-scrub-publication-client-cert-file=\(MountRoot)/tls/tls.crt"},
						if _impressionDeletionSubmitterCertFile != _|_ {"--enable-impression-deletion-api"},
						for prefix in _scrubRankStoragePrefixes {"--impression-scrub-rank-storage-prefix=\(prefix)"},
						for prefix in _scrubManagedRawStoragePrefixes {"--impression-scrub-managed-raw-storage-prefix=\(prefix)"},
			] + _spannerConfig.flags

			_updateSchemaContainer: Container=#Container & {
				image:            _images[Container.name]
				args:             _spannerConfig.flags
				imagePullPolicy?: _container.imagePullPolicy
			}

			spec: template: spec: {
				_initContainers: {
					"update-edp-aggregator-schema": _updateSchemaContainer
				}
				_mounts: {
					"edp-aggregator-tls": #SecretMount & {
						volumeMount: mountPath: "\(MountRoot)/tls"
					}
					"edp-aggregator-config": #ConfigMapMount & {
						volumeMount: mountPath: "\(MountRoot)/config"
					}
				}
			}
		}

		"edp-aggregator-system-api-server": {
			_container: args: [
						_debugVerboseGrpcClientLoggingFlag,
						_debugVerboseGrpcServerLoggingFlag,
						"--cert-collection-file=\(MountRoot)/config/\(_systemApiCertCollectionFile)",
						"--tls-cert-file=\(MountRoot)/tls/tls.crt",
						"--tls-key-file=\(MountRoot)/tls/tls.key",
						if _scrubOperatorCertFile != _|_ {"--impression-scrub-publication-client-cert-file=\(MountRoot)/config/\(_scrubOperatorCertFile)"},
						if _impressionDeletionSubmitterCertFile != _|_ {"--enable-impression-deletion-api"},
						if _impressionDeletionSubmitterCertFile != _|_ {"--impression-deletion-submitter-cert-file=\(MountRoot)/config/\(_impressionDeletionSubmitterCertFile)"},
						if _impressionDeletionDataProvider != _|_ {"--impression-deletion-data-provider=\(_impressionDeletionDataProvider)"},
			] + _edpAggregatorInternalApiTarget.args
			spec: template: spec: {
				_dependencies: ["edp-aggregator-internal-api-server"]
				_mounts: {
					"edp-aggregator-tls": #SecretMount & {
						volumeMount: mountPath: "\(MountRoot)/tls"
					}
					"edp-aggregator-config": #ConfigMapMount & {
						volumeMount: mountPath: "\(MountRoot)/config"
					}
				}
			}
		}

	}

	deploymentPodDisruptionBudgets: [Name=string]: #PodDisruptionBudget & {
		metadata: {
			_component: "edp-aggregator"
			name:       Name
		}
		spec: selector: deployments[Name].spec.selector
	}

	networkPolicies: [Name=_]: #NetworkPolicy & {
		_name:      Name
		_app_label: _ | *"\(_name)-app"
	}

	networkPolicies: {
		"edp-aggregator-internal-api-server": {
			_sourceMatchLabels: ["edp-aggregator-system-api-server-app"]
			_egresses: {
				// Needs to call out to Spanner.
				any: {}
			}
		}
		"edp-aggregator-system-api-server": {
			_destinationMatchLabels: ["edp-aggregator-internal-api-server-app"]
			_ingresses: {
				gRpc: {
					ports: [{
						port: #GrpcPort
					}]
				}
			}
		}
		for edp, _ in _syncEventGroupActivitiesArgs {
			"sync-event-group-activities-\(edp)": {
				_app_label: "sync-event-group-activities-\(edp)-app"
				_egresses: {
					// Needs to call out to GCS (read spot-data input) and the
					// Kingdom public API (list/create/delete EventGroupActivities).
					any: {}
				}
			}
		}
		for edp, _ in _recoverMissingImpressionMetadataArgs {
			"recover-missing-impression-metadata-\(edp)": {
				_app_label: "recover-missing-impression-metadata-\(edp)-app"
				_egresses: {
					// Needs GCS plus the Kingdom and EDP Aggregator public APIs.
					any: {}
				}
			}
		}
	}

	// K8s ServiceAccounts for scheduled jobs. Set in the overlay and bound via
	// Workload Identity to GCP service accounts with access to their buckets.
	_syncEventGroupActivitiesServiceAccountName:         string
	_recoverMissingImpressionMetadataServiceAccountName: string

	cronJobs: [Name=_]: #CronJob & {
		_name:       Name
		_secretName: _edpAggregatorSecretName
		_system:     "edp-aggregator"
		_container: {
			_javaOptions: maxHeapSize: "256M"
			resources: {
				requests: {
					cpu:    "100m"
					memory: "512Mi"
				}
				limits: {
					memory: "512Mi"
				}
			}
		}
		spec: {
			concurrencyPolicy: "Forbid"
			jobTemplate: spec: template: spec: #ServiceAccountPodSpec & {
				// Per-EDP secret mounts (e.g. edp7-tls) are added by the per-EDP
				// override block below; only the shared ConfigMap mount lives here.
				_mounts: {
					"edp-aggregator-config": #ConfigMapMount & {
						volumeMount: mountPath: "\(MountRoot)/config"
					}
				}
			}
		}
	}
	cronJobs: {
		for edp, cfg in _syncEventGroupActivitiesArgs {
			"sync-event-group-activities-\(edp)": {
				_container: {
					image: _images["sync-event-group-activities"]
					args:  cfg.args
				}
				spec: {
					schedule: _syncEventGroupActivitiesCronSchedule
					jobTemplate: spec: template: spec: {
						serviceAccountName: _syncEventGroupActivitiesServiceAccountName
						_mounts: "\(cfg.tlsSecret)": #SecretMount & {
							volumeMount: mountPath: "\(MountRoot)/\(cfg.tlsSecret)"
						}
					}
				}
			}
		}
		for edp, cfg in _recoverMissingImpressionMetadataArgs {
			"recover-missing-impression-metadata-\(edp)": {
				_container: {
					image: _images["recover-missing-impression-metadata"]
					args:  cfg.args
					// Recovery runs can finish before the default 30-second interval.
					_envVars: "OTEL_METRIC_EXPORT_INTERVAL": value: "5000"
				}
				spec: {
					schedule: _recoverMissingImpressionMetadataCronSchedule
					// The durable sync-completion protocol makes weekly recovery safe to run.
					suspend: false
					jobTemplate: spec: template: spec: {
						serviceAccountName: _recoverMissingImpressionMetadataServiceAccountName
						_mounts: {
							for secret in cfg.tlsSecrets {
								"\(secret)": #SecretMount & {
									volumeMount: mountPath: "\(MountRoot)/\(secret)"
								}
							}
						}
					}
				}
			}
		}
	}

	configMaps: [Name=string]: #ConfigMap & {
		metadata: name: Name
	}

	serviceAccounts: [Name=string]: #ServiceAccount & {
		metadata: name: Name
	}
}

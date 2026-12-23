// Copyright 2023 The Cross-Media Measurement Authors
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

#Reporting: Reporting={
	_logMeasurementValues:     bool | *false
	_verboseGrpcServerLogging: bool | *false
	_verboseGrpcClientLogging: bool | *false

	_reportSchedulingCronSchedule:      string | *"30 6 * * *"  // Daily at 6:30 AM
	_reportResultProcessorCronSchedule: string | *"*/5 * * * *" // Every 5 minutes.
	// Allows aggregate report-result values to be written to application logs.
	// Enable only where log access and retention policy permit it.
	_logNoiseCorrectionValues:      bool | *false
	_reportResultValidationEnabled: bool | *true
	_reportResultCorrectionEnabled: bool | *true
	// These values are conservative upper bounds across all policies that could have produced a
	// pending result, not necessarily the thresholds currently used by any one EDP. An empty EDP
	// list and zero threshold settings disable potential Direct threshold correction.
	_potentialDirectResultMinUsers:       uint | *0
	_potentialDirectResultMinImpressions: uint | *0
	_potentialDirectThresholdingEdps:     [...string] | *[]

	_certificateCacheExpirationDuration:  string | *"60m"
	_dataProviderCacheExpirationDuration: string | *"60m"

	_maxCreatedBasicReportAge:           string | *"1h"
	_kingdomMeasurementBatchConcurrency: string | *"32"
	_reportingMetricBatchSize:           string | *"8"
	_reportingMetricBatchConcurrency:    string | *"16"
	_kingdomMeasurementCreateBatchSize:  string | *"2"
	_kingdomMeasurementGetBatchSize:     string | *"50"

	// Whether every BasicReport is computed by TrusTEE v2 multimeasurements.
	_multimeasurementBasicReportsEnabled: bool | *false
	// Resource names of the MeasurementConsumers whose BasicReports are computed by TrusTEE v2
	// multimeasurements when they are not enabled for every BasicReport.
	_multimeasurementBasicReportsMeasurementConsumers: [...string] | *[]
	// Width of the VID sampling interval of each multimeasurement, in (0, 1].
	_multimeasurementVidSamplingWidth: number & >0 & <=1 | *1.0

	_disableMetricsReuse:                  string | *"false"
	_postProcessorKingdomBatchConcurrency: string | *_kingdomMeasurementBatchConcurrency
	_postProcessorKingdomGetBatchSize:     string | *_kingdomMeasurementGetBatchSize
	_postProcessorMetricBatchSize:         string | *_reportingMetricBatchSize

	_internalServerExtraArgs: [...string] | *[]

	_postgresConfig:         #PostgresConfig
	_reportingSpannerConfig: #SpannerConfig & {
		database: "reporting"
	}
	_accessSpannerConfig: #SpannerConfig & {
		database: "access"
	}

	_internalApiTarget: #GrpcTarget & {
		serviceName:           "postgres-internal-reporting-server"
		certificateHost:       "localhost"
		targetOption:          "--internal-api-target"
		certificateHostOption: "--internal-api-cert-host"
	}
	_accessInternalApiTarget: #GrpcTarget & {
		serviceName:           "access-internal-api-server"
		certificateHost:       "localhost"
		targetOption:          "--access-internal-api-target"
		certificateHostOption: "--access-internal-api-cert-host"
	}
	_accessApiTarget: #GrpcTarget & {
		serviceName:           "access-public-api-server"
		certificateHost:       "localhost"
		targetOption:          "--access-api-target"
		certificateHostOption: "--access-api-cert-host"
	}
	_kingdomApiTarget: #GrpcTarget & {
		targetOption:          "--kingdom-api-target"
		certificateHostOption: "--kingdom-api-cert-host"
	}
	_reportingApiTarget: #GrpcTarget & {
		serviceName:           "reporting-v2alpha-public-api-server"
		certificateHost:       "localhost"
		targetOption:          "--reporting-public-api-target"
		certificateHostOption: "--reporting-public-api-cert-host"
	}

	_imageSuffixes: [_=string]: string
	_imageSuffixes: {
		"update-reporting-spanner-schema":     string | *"reporting/v2/spanner-update-schema"
		"update-reporting-postgres-schema":    string | *"reporting/v2/postgres-update-schema"
		"postgres-internal-reporting-server":  string | *"reporting/v2/internal-server"
		"reporting-v2alpha-public-api-server": string | *"reporting/v2/v2alpha-public-api"
		"report-scheduling":                   string | *"reporting/v2/report-scheduling"
		"basic-reports-reports":               string | *"reporting/v2/basic-reports-reports"
		"basic-reports-multimeasurement":      string | *"reporting/v2/basic-reports-multimeasurement"
		"report-result-post-processor":        string | *"reporting/v2/report-result-post-processor"
		"reporting-grpc-gateway":              string | *"reporting/grpc-gateway"
		"reporting-mcp-server":                string | *"reporting/mcp/server"
		"update-access-schema":                string | *"access/update-schema"
		"access-internal-api-server":          string | *"access/internal-api"
		"access-public-api-server":            string | *"access/public-api"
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
	_basicReportsEnabled:                        string
	_reportingSetReportingUnitComponentsEnabled: string
	_secretName:                                 string
	_mcConfigSecretName:                         string
	_populationDataProviderName:                 string

	_tlsArgs: [
		"--tls-cert-file=/var/run/secrets/files/reporting_tls.pem",
		"--tls-key-file=/var/run/secrets/files/reporting_tls.key",
	]
	_eventMessageTypeUrl: string
	_eventDescriptorArgs: [
		"--event-message-type-url=\(_eventMessageTypeUrl)",
		"--event-message-descriptor-set=/etc/\(#AppName)/config-files/event_message_descriptor_set.pb",
	]
	_reportingCertCollectionFileFlag:             "--cert-collection-file=/var/run/secrets/files/all_root_certs.pem"
	_akidToPrincipalMapFileFlag:                  "--authority-key-identifier-to-principal-map-file=/etc/\(#AppName)/config-files/authority_key_identifier_to_principal_map.textproto"
	_measurementConsumerConfigFileFlag:           "--measurement-consumer-config-file=/var/run/secrets/files/config/mc/measurement_consumer_config.textproto"
	_signingPrivateKeyStoreDirFlag:               "--signing-private-key-store-dir=/var/run/secrets/files"
	_encryptionKeyPairDirFlag:                    "--key-pair-dir=/var/run/secrets/files"
	_encryptionKeyPairConfigFileFlag:             "--key-pair-config-file=/etc/\(#AppName)/config-files/encryption_key_pair_config.textproto"
	_impressionQualificationFilterConfigFileFlag: "--impression-qualification-filter-config-file=/etc/\(#AppName)/config-files/impression_qualification_filter_config.textproto"
	_metricSpecConfigFileFlag:                    "--metric-spec-config-file=/etc/\(#AppName)/config-files/metric_spec_config.textproto"
	_basicReportMetricSpecConfigFileFlag:         "--basic-report-metric-spec-config-file=/etc/\(#AppName)/config-files/basic_report_metric_spec_config.textproto"
	_debugVerboseGrpcClientLoggingFlag:           "--debug-verbose-grpc-client-logging=\(_verboseGrpcClientLogging)"
	_debugVerboseGrpcServerLoggingFlag:           "--debug-verbose-grpc-server-logging=\(_verboseGrpcServerLogging)"

	services: [Name=_]: #Service & {
		metadata: {
			_component: "reporting"
			name:       Name
		}
	}
	services: {
		"postgres-internal-reporting-server":  #GrpcService
		"reporting-v2alpha-public-api-server": #GrpcService & #ExternalService
		"access-internal-api-server":          #GrpcService
		"access-public-api-server":            #GrpcService & #ExternalService
		"reporting-grpc-gateway":              #ExternalService & {
			spec: {
				ports: [{
					port:        443
					targetPort:  8443
					appProtocol: "https"
				}]
			}
		}
		// Internal-only (ClusterIP) for the initial deployment. External exposure
		// following the `reporting-grpc-gateway` pattern (LoadBalancer + in-server
		// TLS termination) is tracked in
		// TODO(world-federation-of-advertisers/cross-media-measurement#3938).
		"reporting-mcp-server": {
			spec: ports: [{
				port:        8080
				targetPort:  8080
				appProtocol: "http"
			}]
		}
	}

	deployments: [Name=_]: #Deployment & {
		_name:       Name
		_secretName: Reporting._secretName
		_system:     "reporting"
		_container: {
			image: _images[_name]
		}
	}
	deployments: {
		"postgres-internal-reporting-server": #ServerDeployment & {
			_container: args: [
						_reportingCertCollectionFileFlag,
						_debugVerboseGrpcServerLoggingFlag,
						"--port=8443",
						"--health-port=8080",
						"--basic-reports-enabled=" + Reporting._basicReportsEnabled,
						"--disable-metrics-reuse=" + Reporting._disableMetricsReuse,
						_impressionQualificationFilterConfigFileFlag,
			] + _internalServerExtraArgs + _postgresConfig.flags + _reportingSpannerConfig.flags + _tlsArgs + _eventDescriptorArgs

			_updatePostgresSchemaContainer: Container=#Container & {
				image:            _images[Container.name]
				args:             _postgresConfig.flags
				imagePullPolicy?: _container.imagePullPolicy
			}

			_updateSpannerSchemaContainer: Container=#Container & {
				image:            _images[Container.name]
				args:             _reportingSpannerConfig.flags
				imagePullPolicy?: _container.imagePullPolicy
			}

			spec: template: spec: {
				_mounts: {
					"config-files": #ConfigMapMount
				}
				_initContainers: {
					"update-reporting-postgres-schema": _updatePostgresSchemaContainer
					"update-reporting-spanner-schema":  _updateSpannerSchemaContainer
				}
			}
		}

		"reporting-v2alpha-public-api-server": #ServerDeployment & {
			_container: args: [
						"--log-measurement-values=\(Reporting._logMeasurementValues)",
						_debugVerboseGrpcClientLoggingFlag,
						_debugVerboseGrpcServerLoggingFlag,
						_reportingCertCollectionFileFlag,
						_akidToPrincipalMapFileFlag,
						_measurementConsumerConfigFileFlag,
						_signingPrivateKeyStoreDirFlag,
						_encryptionKeyPairDirFlag,
						_encryptionKeyPairConfigFileFlag,
						_metricSpecConfigFileFlag,
						_basicReportMetricSpecConfigFileFlag,
						"--open-id-providers-config-file=/etc/\(#AppName)/config-files/open_id_providers_config.json",
						"--require-client-auth=false",
						"--event-group-metadata-descriptor-cache-duration=1h",
						"--certificate-cache-expiration-duration=\(_certificateCacheExpirationDuration)",
						"--data-provider-cache-expiration-duration=\(_dataProviderCacheExpirationDuration)",
						"--base-impression-qualification-filter=impressionQualificationFilters/ami",
						"--base-impression-qualification-filter=impressionQualificationFilters/mrc",
						"--pdp-name=\(_populationDataProviderName)",
						"--default-report-start-time-zone=America/New_York",
						"--default-report-start-hour=6",
						"--enable-reporting-set-reporting-unit-components=\(_reportingSetReportingUnitComponentsEnabled)",
						"--kingdom-measurement-batch-concurrency=\(Reporting._kingdomMeasurementBatchConcurrency)",
						"--reporting-metric-batch-size=\(Reporting._reportingMetricBatchSize)",
						"--reporting-metric-batch-concurrency=\(Reporting._reportingMetricBatchConcurrency)",
						"--kingdom-measurement-create-batch-size=\(Reporting._kingdomMeasurementCreateBatchSize)",
						"--kingdom-measurement-get-batch-size=\(Reporting._kingdomMeasurementGetBatchSize)",
						"--multimeasurement-basic-reports-enabled=\(Reporting._multimeasurementBasicReportsEnabled)",
			] + [ for measurementConsumer in Reporting._multimeasurementBasicReportsMeasurementConsumers {
				"--multimeasurement-basic-reports-measurement-consumer=\(measurementConsumer)"
			}] + _tlsArgs + _internalApiTarget.args + _kingdomApiTarget.args + _accessApiTarget.args + _eventDescriptorArgs

			spec: template: spec: {
				_mounts: {
					"mc-config": {
						volume: secret: secretName: Reporting._mcConfigSecretName
						volumeMount: mountPath: "/var/run/secrets/files/config/mc/"
					}
					"config-files": #ConfigMapMount
				}
				_dependencies: _ | *["postgres-internal-reporting-server", "access-public-api-server"]
			}
		}

		"reporting-grpc-gateway": {
			_container: {
				args: [
					"--port=8443",
					"--cert-collection-file=/var/run/secrets/files/reporting_root.pem",
				] + _tlsArgs + _reportingApiTarget.args
				ports: [{
					containerPort: 8443
				}]
				readinessProbe: {
					httpGet: {
						path:   "/healthz"
						port:   8443
						scheme: "HTTPS"
					}
					failureThreshold:    12
					timeoutSeconds:      2
					initialDelaySeconds: 10
				}
			}

			spec: template: spec: {
				// Give the gateway's two-minute HTTP drain time to complete.
				terminationGracePeriodSeconds: 130
				_dependencies:                 _ | *[_reportingApiTarget.serviceName]
			}
		}

		"reporting-mcp-server": {
			// OAuth flags are injected per environment by the overlay (empty by
			// default), so the base deployment stays OAuth-agnostic.
			_oauthArgs: [...string] | *[]
			_container: {
				args: [
					"--host=0.0.0.0",
					"--port=8080",
					"--cert-collection-file=/var/run/secrets/files/reporting_root.pem",
					_debugVerboseGrpcClientLoggingFlag,
				] + _tlsArgs + _reportingApiTarget.args + _oauthArgs
				ports: [{
					containerPort: 8080
				}]
				readinessProbe: {
					httpGet: {
						path:   "/healthz"
						port:   8080
						scheme: "HTTP"
					}
					failureThreshold:    12
					timeoutSeconds:      2
					initialDelaySeconds: 10
				}
			}

			spec: template: spec: {
				_dependencies: _ | *[_reportingApiTarget.serviceName]
			}
		}

		"access-internal-api-server": #ServerDeployment & {
			_container: args: [
						_debugVerboseGrpcServerLoggingFlag,
						_akidToPrincipalMapFileFlag,
						"--cert-collection-file=/var/run/secrets/files/reporting_root.pem",
						"--tls-cert-file=/var/run/secrets/files/access_tls.pem",
						"--tls-key-file=/var/run/secrets/files/access_tls.key",
						"--permissions-config=/etc/\(#AppName)/access-config/permissions_config.textproto",
			] + _accessSpannerConfig.flags

			_updateSchemaContainer: Container=#Container & {
				image:            _images[Container.name]
				args:             _accessSpannerConfig.flags
				imagePullPolicy?: _container.imagePullPolicy
			}

			spec: template: spec: {
				_mounts: {
					"config-files":  #ConfigMapMount
					"access-config": #ConfigMapMount
				}
				_initContainers: {
					"update-access-schema": _updateSchemaContainer
				}
			}
		}

		"access-public-api-server": #ServerDeployment & {
			_container: args: [
						_debugVerboseGrpcClientLoggingFlag,
						_debugVerboseGrpcServerLoggingFlag,
						"--cert-collection-file=/var/run/secrets/files/reporting_root.pem",
						"--tls-cert-file=/var/run/secrets/files/access_tls.pem",
						"--tls-key-file=/var/run/secrets/files/access_tls.key",
			] + _accessInternalApiTarget.args
			spec: template: spec: {
				_dependencies: ["access-internal-api-server"]
			}
		}
	}

	deploymentPodDisruptionBudgets: [Name=string]: #PodDisruptionBudget & {
		metadata: {
			_component: "reporting"
			name:       Name
		}
		spec: selector: deployments[Name].spec.selector
	}

	cronJobs: [Name=_]: #CronJob & {
		_name:       Name
		_secretName: Reporting._secretName
		_system:     "reporting"
		_container: {
			image: _images[_name]
		}
		spec: {
			concurrencyPolicy: "Forbid"
		}
	}
	cronJobs: {
		"report-scheduling": {
			_container: args: [
						"--log-measurement-values=\(Reporting._logMeasurementValues)",
						_debugVerboseGrpcClientLoggingFlag,
						_debugVerboseGrpcServerLoggingFlag,
						_reportingCertCollectionFileFlag,
						_measurementConsumerConfigFileFlag,
						_signingPrivateKeyStoreDirFlag,
						_encryptionKeyPairDirFlag,
						_encryptionKeyPairConfigFileFlag,
						_metricSpecConfigFileFlag,
						"--port=8443",
						"--health-port=8080",
						"--pdp-name=\(_populationDataProviderName)",
						"--kingdom-measurement-batch-concurrency=\(Reporting._kingdomMeasurementBatchConcurrency)",
						"--reporting-metric-batch-size=\(Reporting._reportingMetricBatchSize)",
						"--reporting-metric-batch-concurrency=\(Reporting._reportingMetricBatchConcurrency)",
						"--kingdom-measurement-create-batch-size=\(Reporting._kingdomMeasurementCreateBatchSize)",
						"--kingdom-measurement-get-batch-size=\(Reporting._kingdomMeasurementGetBatchSize)",
			] + _tlsArgs + _internalApiTarget.args + _kingdomApiTarget.args + _accessApiTarget.args
			spec: {
				jobTemplate: spec: template: spec: _mounts: {
					"mc-config": {
						volume: secret: secretName: Reporting._mcConfigSecretName
						volumeMount: mountPath: "/var/run/secrets/files/config/mc/"
					}
					"config-files": #ConfigMapMount
				}
				schedule: _reportSchedulingCronSchedule
			}
		}
		// Creates the CMMS Measurements of multimeasurement BasicReports and writes the results of those
		// whose Measurements have completed, for the post-processor to process. A CronJob of its own, so
		// that the BasicReports that create a Report never depend on it. It uses the job's default
		// --max-created-multimeasurement-basic-report-age.
		"basic-reports-multimeasurement": {
			_container: args: [
						_debugVerboseGrpcClientLoggingFlag,
						_debugVerboseGrpcServerLoggingFlag,
						_reportingCertCollectionFileFlag,
						_measurementConsumerConfigFileFlag,
						"--multimeasurement-vid-sampling-width=\(Reporting._multimeasurementVidSamplingWidth)",
						"--port=8443",
						"--health-port=8080",
			] + _tlsArgs + _internalApiTarget.args + _kingdomApiTarget.args
			spec: {
				jobTemplate: spec: template: spec: _mounts: "mc-config": {
					volume: secret: secretName: Reporting._mcConfigSecretName
					volumeMount: mountPath: "/var/run/secrets/files/config/mc/"
				}
				schedule: _reportResultProcessorCronSchedule
			}
		}
		"report-result-post-processor": {
			_container: {
				args: [
					"--cert-collection-file=/var/run/secrets/files/reporting_root.pem",
					"--log-noise-correction-values=\(_logNoiseCorrectionValues)",
					"--enable-validation=\(_reportResultValidationEnabled)",
					"--enable-correction=\(_reportResultCorrectionEnabled)",
					"--potential-direct-result-min-users=\(_potentialDirectResultMinUsers)",
					"--potential-direct-result-min-impressions=\(_potentialDirectResultMinImpressions)",
				] + [ for edp in _potentialDirectThresholdingEdps {
					"--potential-direct-thresholding-edp=\(edp)"
				}] + _tlsArgs + _internalApiTarget.args
			}
			spec: {
				schedule: _reportResultProcessorCronSchedule
				jobTemplate: spec: template: spec: {
					_mounts: {
						"mc-config": {
							volume: secret: secretName: Reporting._mcConfigSecretName
							volumeMount: mountPath: "/var/run/secrets/files/config/mc/"
						}
						"config-files": #ConfigMapMount
					}
					_initContainers: "basic-reports-reports": Container={
						image: _images[Container.name]
						args:  [
							"--log-measurement-values=\(Reporting._logMeasurementValues)",
							_debugVerboseGrpcClientLoggingFlag,
							_debugVerboseGrpcServerLoggingFlag,
							_reportingCertCollectionFileFlag,
							_measurementConsumerConfigFileFlag,
							_signingPrivateKeyStoreDirFlag,
							_encryptionKeyPairDirFlag,
							_encryptionKeyPairConfigFileFlag,
							_metricSpecConfigFileFlag,
							"--port=8443",
							"--health-port=8080",
							"--pdp-name=\(_populationDataProviderName)",
							"--max-created-basic-report-age=\(Reporting._maxCreatedBasicReportAge)",
							"--kingdom-measurement-batch-concurrency=\(Reporting._postProcessorKingdomBatchConcurrency)",
							"--reporting-metric-batch-size=\(Reporting._postProcessorMetricBatchSize)",
							"--reporting-metric-batch-concurrency=\(Reporting._reportingMetricBatchConcurrency)",
							"--kingdom-measurement-create-batch-size=\(Reporting._kingdomMeasurementCreateBatchSize)",
							"--kingdom-measurement-get-batch-size=\(Reporting._postProcessorKingdomGetBatchSize)",
						] + _tlsArgs + _internalApiTarget.args + _kingdomApiTarget.args + _accessApiTarget.args + _eventDescriptorArgs
					}
				}
			}
		}
	}

	networkPolicies: [Name=_]: #NetworkPolicy & {
		_name:      Name
		_app_label: _ | *"\(_name)-app"
	}

	networkPolicies: {
		"postgres-internal-reporting-server": {
			_sourceMatchLabels: [
				"reporting-v2alpha-public-api-server-app",
				"report-scheduling-app",
				"report-result-post-processor-app",
				"basic-reports-multimeasurement-app",
			]
			_egresses: {
				// Needs to call out to Postgres and Spanner.
				any: {}
			}
		}
		"reporting-v2alpha-public-api-server": {
			_destinationMatchLabels: ["postgres-internal-reporting-server-app"]
			_ingresses: {
				gRpc: {
					ports: [{
						port: #GrpcPort
					}]
				}
			}
			_egresses: {
				// Needs to call out to Kingdom.
				any: {}
			}
		}
		"reporting-grpc-gateway": {
			_destinationMatchLabels: ["reporting-v2alpha-public-api-server-app"]
			_ingresses: {
				https: {
					ports: [{
						port: 8443
					}]
				}
			}
		}
		"reporting-mcp-server": {
			// Egress: calls the Reporting public API.
			_destinationMatchLabels: ["reporting-v2alpha-public-api-server-app"]
			// Ingress: intentionally open to any in-cluster pod on 8080. There is no
			// dedicated in-cluster client, so no `_sourceMatchLabels` restriction is
			// applied. External exposure is tracked in
			// TODO(world-federation-of-advertisers/cross-media-measurement#3938).
			_ingresses: {
				http: {
					ports: [{
						port: 8080
					}]
				}
			}
		}
		"report-scheduling": {
			_destinationMatchLabels: ["postgres-internal-reporting-server-app"]
			_egresses: {
				// Needs to call out to Kingdom.
				any: {}
			}
		}
		"report-result-post-processor": {
			_destinationMatchLabels: ["postgres-internal-reporting-server-app"]
			_egresses: {
				// Needs to call out to Kingdom.
				any: {}
			}
		}
		"basic-reports-multimeasurement": {
			_destinationMatchLabels: ["postgres-internal-reporting-server-app"]
			_egresses: {
				// Needs to call out to Kingdom.
				any: {}
			}
		}
		"access-internal-api-server": {
			_sourceMatchLabels: ["access-public-api-server-app"]
			_egresses: {
				// Needs to call out to Spanner.
				any: {}
			}
		}
		"access-public-api-server": {
			_sourceMatchLabels: ["reporting-v2alpha-public-api-server-app"]
			_destinationMatchLabels: ["access-internal-api-server-app"]
			_ingresses: {
				gRpc: {
					ports: [{
						port: #GrpcPort
					}]
				}
			}
		}
	}

	configMaps: [Name=string]: #ConfigMap & {
		metadata: name: Name
	}
	configMaps: "access-config": {
		data: {
			"permissions_config.textproto": #PermissionsConfig
		}
	}

	serviceAccounts: [Name=string]: #ServiceAccount & {
		metadata: name: Name
	}
}

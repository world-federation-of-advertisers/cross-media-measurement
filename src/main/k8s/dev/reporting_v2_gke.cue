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

_pdpName:                                             string       @tag("pdp_name")
_reportingBasicReportsEnabled:                        string       @tag("basic_reports_enabled")
_reportingReportingSetReportingUnitComponentsEnabled: string       @tag("reporting_set_reporting_unit_components_enabled")
_reportingSecretName:                                 string       @tag("secret_name")
_reportingMcConfigSecretName:                         string       @tag("mc_config_secret_name")
_publicApiAddressName:                                string       @tag("public_api_address_name")
_mcpHost:                                             *"" | string @tag("mcp_host")
_oauthIssuer:                                         *"" | string @tag("oauth_issuer")
_oauthProtectedResource:                              *"" | string @tag("oauth_protected_resource")
_accessPublicApiAddressName:                          "access-public"

#KingdomApiTarget: #GrpcTarget & {
	target: string @tag("kingdom_public_api_target")
}

// Name of K8s service account for the internal API server.
#InternalServerServiceAccount: "internal-reporting-server"

// Name of K8s service account for the Access internal API server.
#InternalAccessServerServiceAccount: "internal-access-server"

// No CPU limit is set, matching this file's other services.
#InternalServerResourceRequirements: ResourceRequirements=#ResourceRequirements & {
	requests: {
		cpu:    "500m"
		memory: "1Gi"
	}
	limits: {
		memory: ResourceRequirements.requests.memory
	}
}

// Reserve CPU and memory for concurrent creation of large requisitions.
#PublicServerMaxHeapSize:          "512M"
#PublicServerResourceRequirements: ResourceRequirements=#ResourceRequirements & {
	requests: {
		cpu:    "1000m"
		memory: "1Gi"
	}
	limits: {
		memory: ResourceRequirements.requests.memory
	}
}

#CronJobResourceRequirements: ResourceRequirements=#ResourceRequirements & {
	requests: {
		cpu:    "10m"
		memory: "512Mi"
	}
	limits: {
		memory: ResourceRequirements.requests.memory
	}
}

// Measurement synchronization can hold several decoded gRPC responses at once. The generic
// cron-job heap is too small for large requisition specs, even when each response fits 4 MiB.
#BasicReportsReportsResourceRequirements: ResourceRequirements=#ResourceRequirements & {
	requests: {
		cpu:    "10m"
		memory: "1Gi"
	}
	limits: memory: ResourceRequirements.requests.memory
}

// External exposure for the MCP server (Option B): a GKE Ingress terminates
// HTTPS with a Google-managed certificate and forwards HTTP to the in-cluster
// plain-HTTP MCP service, so the server itself stays unchanged.
_reportingMcpManagedCertificate: {
	apiVersion: "networking.gke.io/v1"
	kind:       "ManagedCertificate"
	metadata: name: "reporting-mcp"
	spec: domains: [_mcpHost]
}

_reportingMcpIngress: {
	apiVersion: "networking.k8s.io/v1"
	kind:       "Ingress"
	metadata: {
		name: "reporting-mcp-ingress"
		annotations: {
			"kubernetes.io/ingress.class":                 "gce"
			"networking.gke.io/managed-certificates":      "reporting-mcp"
			"kubernetes.io/ingress.global-static-ip-name": "reporting-mcp"
		}
		labels: "app.kubernetes.io/part-of": #AppName
	}
	spec: rules: [{
		host: _mcpHost
		http: paths: [{
			path:     "/"
			pathType: "Prefix"
			backend: service: {
				name: "reporting-mcp-server"
				port: number: 8080
			}
		}]
	}]
}

objectSets: [
	defaultNetworkPolicies,
	reporting.serviceAccounts,
	reporting.configMaps,
	reporting.deployments,
	reporting.services,
	reporting.cronJobs,
	reporting.networkPolicies,
	reporting.deploymentPodDisruptionBudgets,
	if _mcpHost != "" && _oauthIssuer != "" {[_reportingMcpManagedCertificate, _reportingMcpIngress]},
]

reporting: #Reporting & {
	// Create fresh Metrics instead of searching older reports for reusable results.
	_disableMetricsReuse:             "true"
	_reportingMetricBatchSize:        "16"
	_reportingMetricBatchConcurrency: "8"
	// Bound polling independently while large reports are creating Measurements.
	_postProcessorKingdomBatchConcurrency: "8"
	_postProcessorKingdomGetBatchSize:     "4"
	_postProcessorMetricBatchSize:         "8"
	// TrusTEE v2 multimeasurements sample a tenth of the VIDs. The DataProviders still report
	// impressions over the whole population.
	_multimeasurementVidSamplingWidth: 0.1

	// The high-overlap test MeasurementConsumer computes its BasicReports by TrusTEE v2
	// multimeasurements.
	_multimeasurementBasicReportsMeasurementConsumers: ["measurementConsumers/VCTqwV_vFXw"]
	// Only the GCloud server accepts this flag. Local Reporting keeps its existing arguments.
	_postgresConnectionPoolSize: int & >=0 | *32
	_postgresPoolMaxAcquireTime: string | *"30s"
	_postgresPoolMaxIdleTime:    string | *"5m"
	_internalServerExtraArgs: [
		"--postgres-connection-pool-size=\(_postgresConnectionPoolSize)",
		"--postgres-connection-pool-max-acquire-time=\(_postgresPoolMaxAcquireTime)",
		"--postgres-connection-pool-max-idle-time=\(_postgresPoolMaxIdleTime)",
	]
	_populationDataProviderName:                 _pdpName
	_basicReportsEnabled:                        _reportingBasicReportsEnabled
	_reportingSetReportingUnitComponentsEnabled: _reportingReportingSetReportingUnitComponentsEnabled
	_secretName:                                 _reportingSecretName
	_mcConfigSecretName:                         _reportingMcConfigSecretName
	_imageSuffixes: {
		"update-reporting-postgres-schema":   "reporting/v2/gcloud-postgres-update-schema"
		"postgres-internal-reporting-server": "reporting/v2/gcloud-internal-server"
	}
	_kingdomApiTarget:    #KingdomApiTarget
	_eventMessageTypeUrl: string @tag("event_message_type_url")

	_postgresConfig: {
		iamUserLocal:     "reporting-v2-internal"
		database:         "reporting-v2"
		statementTimeout: "60s"
	}

	// Keep full RPC payload formatting off the request path; OpenTelemetry tracing stays enabled.
	_verboseGrpcServerLogging: false
	if _measurementValueLoggingEnabled {
		_logMeasurementValues: true
	}
	if !_measurementValueLoggingEnabled {
		_logMeasurementValues: false
	}
	if _noiseCorrectionValueLoggingEnabled {
		_logNoiseCorrectionValues: true
	}
	if !_noiseCorrectionValueLoggingEnabled {
		_logNoiseCorrectionValues: false
	}

	serviceAccounts: {
		"\(#InternalServerServiceAccount)": #WorkloadIdentityServiceAccount & {
			_iamServiceAccountName: "reporting-v2-internal"
		}
		"\(#InternalAccessServerServiceAccount)": #WorkloadIdentityServiceAccount & {
			_iamServiceAccountName: "access-internal"
		}
	}

	configMaps: "java": #JavaConfigMap

	// Keep a serving endpoint while GKE drains a node. These are stateless API replicas;
	// PostgreSQL connection-pool limits apply independently to each internal-server replica.
	for name in [
		"postgres-internal-reporting-server",
		"reporting-v2alpha-public-api-server",
		"reporting-grpc-gateway",
	] {
		deploymentPodDisruptionBudgets: "\(name)": spec: minAvailable: 1
		deployments: "\(name)": spec: {
			replicas: 2
			template: spec: topologySpreadConstraints: [{
				maxSkew:           1
				topologyKey:       "kubernetes.io/hostname"
				whenUnsatisfiable: "ScheduleAnyway"
				labelSelector:     reporting.deployments[name].spec.selector
			}]
		}
	}

	deploymentPodDisruptionBudgets: {
		"access-internal-api-server": spec: minAvailable: 1
		"access-public-api-server": spec: minAvailable:   1
	}

	deployments: {
		"postgres-internal-reporting-server": {
			_container: {
				_javaOptions: {
					maxHeapSize: "512M"
					// Netty's pooled buffers are off-heap and not bounded by maxHeapSize;
					// this keeps heap + direct + JVM overhead within the 1Gi container limit.
					maxDirectMemorySize: "256M"
				}
				resources: #InternalServerResourceRequirements
			}
			spec: template: spec: #ServiceAccountPodSpec & {
				serviceAccountName: #InternalServerServiceAccount
			}
		}
		"reporting-v2alpha-public-api-server": {
			_container: {
				_javaOptions: {
					maxHeapSize: #PublicServerMaxHeapSize
					// Netty's pooled buffers are off-heap and not bounded by maxHeapSize;
					// this keeps heap + direct + JVM overhead within the 1Gi container limit.
					maxDirectMemorySize: "256M"
				}
				resources: #PublicServerResourceRequirements
			}
		}
		"reporting-mcp-server": {
			_container: {
				_javaOptions: maxHeapSize: #PublicServerMaxHeapSize
				resources: #PublicServerResourceRequirements
			}
			if _mcpHost != "" && _oauthIssuer != "" {
				_oauthArgs: [
					// Use oauth_protected_resource if set, otherwise default to https://<mcp_host>.
					"--oauth-protected-resource=" + [ if _oauthProtectedResource != "" {_oauthProtectedResource}, "https://" + _mcpHost][0],
					"--oauth-authorization-server=" + _oauthIssuer,
					"--oauth-scope=reporting.*",
				]
			}
		}
		"access-internal-api-server": {
			spec: {
				replicas: 2
				template: spec: #ServiceAccountPodSpec & {
					serviceAccountName: #InternalAccessServerServiceAccount
					// Require separate nodes for authorization availability during node drains.
					topologySpreadConstraints: [{
						maxSkew:           1
						minDomains:        2
						topologyKey:       "kubernetes.io/hostname"
						whenUnsatisfiable: "DoNotSchedule"
						labelSelector:     reporting.deployments["access-internal-api-server"].spec.selector
					}]
				}
			}
		}
		"access-public-api-server": spec: {
			replicas: 2
			// Prefer separate nodes without blocking scheduling when capacity is limited.
			template: spec: topologySpreadConstraints: [{
				maxSkew:           1
				topologyKey:       "kubernetes.io/hostname"
				whenUnsatisfiable: "ScheduleAnyway"
				labelSelector:     reporting.deployments["access-public-api-server"].spec.selector
			}]
		}
	}

	cronJobs: {
		"report-scheduling": {
			_container: {
				resources: #CronJobResourceRequirements
			}
		}
		"basic-reports-multimeasurement": {
			_container: {
				resources: #CronJobResourceRequirements
			}
		}
		"report-result-post-processor": {
			_container: {
				resources: #CronJobResourceRequirements
			}
			spec: jobTemplate: spec: template: spec: _initContainers: "basic-reports-reports": {
				_javaOptions: {
					maxHeapSize: "512M"
					// Leave space for Netty's buffers and JVM overhead within the 1Gi container.
					maxDirectMemorySize: "256M"
				}
				resources: #BasicReportsReportsResourceRequirements
			}
		}
	}

	services: {
		"reporting-v2alpha-public-api-server": _ipAddressName: _publicApiAddressName
		"reporting-grpc-gateway": _ipAddressName:              _publicApiAddressName
		"access-public-api-server": _ipAddressName:            _accessPublicApiAddressName
		if _mcpHost != "" && _oauthIssuer != "" {
			"reporting-mcp-server": metadata: annotations: "cloud.google.com/neg": "{\"ingress\": true}"
		}
	}
}

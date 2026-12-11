// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// BootstrapIdentityType selects the credential source for kubelet's first CSR.
// +kubebuilder:validation:Enum=SPIRE;DSXIMDS;External
type BootstrapIdentityType string

const (
	// BootstrapIdentityTypeSPIRE configures a SPIRE agent and SPIRE JWT exec plugin.
	BootstrapIdentityTypeSPIRE BootstrapIdentityType = "SPIRE"

	// BootstrapIdentityTypeDSXIMDS configures the DSX IMDS exec plugin directly.
	BootstrapIdentityTypeDSXIMDS BootstrapIdentityType = "DSXIMDS"

	// BootstrapIdentityTypeExternal uses an operator-supplied bootstrap kubeconfig path.
	BootstrapIdentityTypeExternal BootstrapIdentityType = "External"
)

// SPIRENodeAttestorType selects how the host SPIRE agent attests to the SPIRE server.
// +kubebuilder:validation:Enum=TPM;JoinToken
type SPIRENodeAttestorType string

const (
	// SPIRENodeAttestorTypeTPM uses the TPM node attestor plugin.
	SPIRENodeAttestorTypeTPM SPIRENodeAttestorType = "TPM"

	// SPIRENodeAttestorTypeJoinToken uses SPIRE's built-in join_token attestor.
	SPIRENodeAttestorTypeJoinToken SPIRENodeAttestorType = "JoinToken"
)

// SecretKeyRef identifies a key inside a Secret in the NVKEConfig's namespace.
type SecretKeyRef struct {
	// name is the Secret name in the NVKEConfig's namespace.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// key is the key within the Secret's data map.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Key string `json:"key"`
}

// BootstrapIdentity configures how kubelet authenticates when requesting its
// first client certificate.
type BootstrapIdentity struct {
	// type selects the credential source for kubelet's first CSR.
	// +required
	Type BootstrapIdentityType `json:"type"`

	// spire configures SPIRE-backed bootstrap identity. Used when type is SPIRE.
	// +optional
	SPIRE *SPIREBootstrapIdentity `json:"spire,omitempty"`

	// dsxIMDS configures direct DSX IMDS bootstrap identity. Used when type is DSXIMDS.
	// +optional
	DSXIMDS *DSXIMDSBootstrapIdentity `json:"dsxIMDS,omitempty"`

	// external configures an operator-supplied bootstrap kubeconfig. Used when type is External.
	// +optional
	External *ExternalBootstrapIdentity `json:"external,omitempty"`
}

// SPIREBootstrapIdentity configures the SPIRE agent and kubelet exec plugin on a worker.
type SPIREBootstrapIdentity struct {
	// agentConfigPath is the destination path for the generated SPIRE agent config file.
	// Defaults to /etc/spire-agent/agent.conf.
	// +optional
	AgentConfigPath string `json:"agentConfigPath,omitempty"`

	// serverAddress is the SPIRE server host and port (host:port).
	// Defaults to the CABPNVKE controller configuration.
	// +optional
	ServerAddress string `json:"serverAddress,omitempty"`

	// trustDomain is the SPIFFE trust domain.
	// Defaults to the CABPNVKE controller configuration.
	// +optional
	TrustDomain string `json:"trustDomain,omitempty"`

	// trustBundleRef overrides the default SPIRE trust bundle with a Secret reference.
	// +optional
	TrustBundleRef *SecretKeyRef `json:"trustBundleRef,omitempty"`

	// trustBundlePath is the destination on the worker for the initial PEM trust bundle.
	// Defaults to /etc/spire-agent/initial-trust-bundle.pem.
	// +optional
	TrustBundlePath string `json:"trustBundlePath,omitempty"`

	// nodeAttestor configures how the host SPIRE agent authenticates to the SPIRE server.
	// +optional
	NodeAttestor *SPIRENodeAttestor `json:"nodeAttestor,omitempty"`

	// execPluginPath is the credential executable invoked by kubelet.
	// Defaults to /opt/spiffe/bin/k8s-spiffe-workload-jwt-exec-auth.
	// +optional
	ExecPluginPath string `json:"execPluginPath,omitempty"`

	// workloadAPIEndpoint is the Workload API socket used by the exec plugin.
	// Defaults to unix:///tmp/spire-agent/public/api.sock.
	// +optional
	WorkloadAPIEndpoint string `json:"workloadAPIEndpoint,omitempty"`

	// jwt configures the JWT-SVID requested by the exec plugin.
	// +optional
	JWT *SPIREJWTConfig `json:"jwt,omitempty"`
}

// SPIRENodeAttestor configures the SPIRE agent node attestor plugin.
type SPIRENodeAttestor struct {
	// type selects the node attestor: TPM or JoinToken.
	// +required
	Type SPIRENodeAttestorType `json:"type"`

	// pluginCmd overrides the external attestor plugin binary path.
	// Omit for JoinToken.
	// +optional
	PluginCmd string `json:"pluginCmd,omitempty"`

	// joinToken holds settings for the JoinToken node attestor.
	// +optional
	JoinToken *SPIREJoinTokenNodeAttestor `json:"joinToken,omitempty"`
}

// SPIREJoinTokenNodeAttestor configures the SPIRE join_token node attestor.
type SPIREJoinTokenNodeAttestor struct {
	// ttl overrides the per-Machine join token lifetime from CABPNVKE configuration.
	// +optional
	TTL *metav1.Duration `json:"ttl,omitempty"`
}

// SPIREJWTConfig configures the JWT-SVID requested by kubelet's SPIRE exec plugin.
type SPIREJWTConfig struct {
	// audience overrides the JWT audience for the workload Kubernetes API.
	// Defaults to the CAPI Cluster name.
	// +optional
	Audience string `json:"audience,omitempty"`

	// hint selects the bootstrap workload identity when multiple entries match.
	// Defaults to kubelet-bootstrap.
	// +optional
	Hint string `json:"hint,omitempty"`
}

// DSXIMDSBootstrapIdentity configures direct DSX IMDS exec authentication for kubelet.
type DSXIMDSBootstrapIdentity struct {
	// endpoint is the IMDS base URL used by the exec plugin.
	// Defaults to CABPNVKE configuration (http://169.254.169.254).
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// execPluginPath overrides the DSX IMDS exec plugin binary path.
	// +optional
	ExecPluginPath string `json:"execPluginPath,omitempty"`

	// audience overrides the audience for the workload Kubernetes API.
	// Defaults to the CAPI Cluster name.
	// +optional
	Audience string `json:"audience,omitempty"`
}

// ExternalBootstrapIdentity configures an operator-supplied bootstrap kubeconfig path.
type ExternalBootstrapIdentity struct {
	// bootstrapKubeconfigPath is the required absolute path on the worker where
	// the join process reads the bootstrap kubeconfig.
	// +required
	// +kubebuilder:validation:MinLength=1
	BootstrapKubeconfigPath string `json:"bootstrapKubeconfigPath"`
}

// NodeRegistrationOptions holds worker kubelet and Node registration overrides.
type NodeRegistrationOptions struct {
	// name sets the Node object name. Defaults to the node hostname.
	// +optional
	Name string `json:"name,omitempty"`

	// criSocket overrides the container runtime socket path.
	// +optional
	CRISocket string `json:"criSocket,omitempty"`

	// kubeletExtraArgs passes extra command-line arguments to kubelet.
	// +optional
	KubeletExtraArgs []Arg `json:"kubeletExtraArgs,omitempty"`
}

// BootstrapTimeouts configures worker bootstrap wait durations.
type BootstrapTimeouts struct {
	// tlsBootstrapSeconds sets how long bootstrap waits for kubelet to obtain its first client certificate.
	// +optional
	// +kubebuilder:validation:Minimum=1
	TLSBootstrapSeconds *int32 `json:"tlsBootstrapSeconds,omitempty"`
}

// NVKEConfigSpec defines the desired state of NVKEConfig for a worker Machine.
type NVKEConfigSpec struct {
	// bootstrapIdentity selects and configures how kubelet authenticates for TLS bootstrap.
	// +required
	BootstrapIdentity BootstrapIdentity `json:"bootstrapIdentity"`

	// files specifies extra files to write via cloud-init write_files.
	// +optional
	Files []File `json:"files,omitempty"`

	// users specifies extra users to create via cloud-init.
	// +optional
	Users []User `json:"users,omitempty"`

	// diskSetup specifies partition tables and filesystems to configure via cloud-init.
	// +optional
	DiskSetup DiskSetup `json:"diskSetup,omitempty,omitzero"`

	// mounts specifies mount points to configure via cloud-init.
	// +optional
	Mounts []MountPoints `json:"mounts,omitempty"`

	// ntp specifies NTP configuration for cloud-init.
	// +optional
	NTP NTP `json:"ntp,omitempty,omitzero"`

	// bootCommands specifies commands to run early in boot via cloud-init bootcmd.
	// +optional
	BootCommands []string `json:"bootCommands,omitempty"`

	// preBootstrapCommands specifies commands to run before worker join in cloud-init runcmd.
	// +optional
	PreBootstrapCommands []string `json:"preBootstrapCommands,omitempty"`

	// postBootstrapCommands specifies commands to run after worker join succeeds in cloud-init runcmd.
	// +optional
	PostBootstrapCommands []string `json:"postBootstrapCommands,omitempty"`

	// nodeRegistration holds worker kubelet and Node registration overrides.
	// +optional
	NodeRegistration NodeRegistrationOptions `json:"nodeRegistration,omitempty,omitzero"`

	// timeouts configures worker bootstrap timeouts.
	// +optional
	Timeouts BootstrapTimeouts `json:"timeouts,omitempty,omitzero"`
}

// NVKEConfigInitializationStatus reports bootstrap initialization state per the
// Cluster API v1beta2 bootstrap contract.
// +kubebuilder:validation:MinProperties=1
type NVKEConfigInitializationStatus struct {
	// dataSecretCreated is true once the bootstrap data Secret has been created.
	// +optional
	DataSecretCreated *bool `json:"dataSecretCreated,omitempty"`
}

// NVKEConfigStatus defines the observed state of NVKEConfig.
type NVKEConfigStatus struct {
	// conditions reports the current status of the NVKEConfig.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// initialization provides observations of the bootstrap initialization process.
	// +optional
	Initialization NVKEConfigInitializationStatus `json:"initialization,omitempty,omitzero"`

	// dataSecretName is the name of the Secret storing the rendered cloud-init user data.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	DataSecretName string `json:"dataSecretName,omitempty"`

	// observedGeneration is the latest generation observed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +kubebuilder:metadata:labels=cluster.x-k8s.io/provider=bootstrap-nvke
// +kubebuilder:metadata:labels=cluster.x-k8s.io/v1beta2=v1alpha1
// +kubebuilder:object:root=true
// +kubebuilder:resource:path=nvkeconfigs,scope=Namespaced,categories=cluster-api
// +kubebuilder:storageversion
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Cluster",type="string",JSONPath=".metadata.labels['cluster\\.x-k8s\\.io/cluster-name']",description="Cluster"
// +kubebuilder:printcolumn:name="DataSecretCreated",type="boolean",JSONPath=".status.initialization.dataSecretCreated",description="Bootstrap secret is created"
// +kubebuilder:printcolumn:name="DataSecret",type="string",JSONPath=".status.dataSecretName",description="Bootstrap secret name"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp",description="Age"

// NVKEConfig is the Schema for the nvkeconfigs API.
type NVKEConfig struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   NVKEConfigSpec   `json:"spec,omitempty"`
	Status NVKEConfigStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// NVKEConfigList contains a list of NVKEConfig.
type NVKEConfigList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NVKEConfig `json:"items"`
}

func init() {
	objectTypes = append(objectTypes, &NVKEConfig{}, &NVKEConfigList{})
}

// GetConditions returns the set of conditions for this object.
func (c *NVKEConfig) GetConditions() []metav1.Condition {
	return c.Status.Conditions
}

// SetConditions sets conditions for this object.
func (c *NVKEConfig) SetConditions(conditions []metav1.Condition) {
	c.Status.Conditions = conditions
}

var (
	_ runtime.Object = &NVKEConfig{}
	_ runtime.Object = &NVKEConfigList{}
)

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"context"
	"fmt"
	"slices"
	"time"

	nicov1 "github.com/dsx-ai-factory/cluster-api-provider-nico/api/v1alpha1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	spirev1alpha1 "github.com/spiffe/spire-controller-manager/api/v1alpha1"
	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kubeadmv1 "sigs.k8s.io/cluster-api/api/bootstrap/kubeadm/v1beta2"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/dsx-ai-factory/nvke/controller/internal/constants"
	bootstrapcontrollers "github.com/dsx-ai-factory/nvke/controller/internal/controllers/bootstrap"
	"github.com/dsx-ai-factory/nvke/controller/internal/controllers/kubeletcsr"
	"github.com/dsx-ai-factory/nvke/controller/internal/keys"
	e2econfig "github.com/dsx-ai-factory/nvke/controller/test/e2e/internal/config"
	"github.com/dsx-ai-factory/nvke/controller/test/e2e/internal/mgmtns"
)

const (
	bootstrapIdentityLabel = "bootstrap-identity"

	bootstrapIdentityBundleSecret = "spire-agent-initial-trust-bundle"
	bootstrapIdentityBundleKey    = "bundle.pem"
	bootstrapIdentityFieldOwner   = "nvke-bootstrap-identity-e2e"

	bootstrapIdentityExecAuthPath      = "/opt/spiffe/bin/k8s-spiffe-workload-jwt-exec-auth"
	bootstrapIdentitySpireSocket       = "unix:///tmp/spire-agent/public/api.sock"
	bootstrapIdentityHint              = "kubeadm-join"
	bootstrapIdentityDiscoveryPath     = "/run/nke/capi-discovery-kubeconfig"
	bootstrapIdentityKubeletConfigPath = "/var/lib/kubelet/config.yaml"

	bootstrapNodeBootstrapperBindingName = "nvke-bootstrap-node-bootstrapper"
	bootstrapKubeadmGetNodesBindingName  = "nvke-bootstrap-kubeadm-get-nodes"
	bootstrapKubeadmConfigBindingName    = "nvke-bootstrap-kubeadm-nodes-kubeadm-config"
	bootstrapKubeletConfigBindingName    = "nvke-bootstrap-kubeadm-kubelet-config"
	bootstrapKubeProxyBindingName        = "nvke-bootstrap-kube-proxy"
	bootstrapClusterInfoBindingName      = "nvke-bootstrap-kubeadm-bootstrap-signer-clusterinfo"
)

type capiMachineDeploymentRefs struct {
	namespace             string
	clusterName           string
	nicoMachineTemplate   types.NamespacedName
	kubeadmConfigTemplate types.NamespacedName
	machineDeployment     types.NamespacedName
}

func assertCABPKContainerWorkerJoinsWithSpireBootstrapIdentity(ctx context.Context, tenant *tenantTest) {
	GinkgoHelper()

	managementClient := tenant.k8sClient
	tenantClient := expectSucceed(tenant.tenantClients.GetClient(ctx, tenant.cluster.Name))
	adminClient := expectSucceed(tenant.tenantClients.GetAdminClient(ctx, tenant.cluster.Name))

	namespace := mgmtns.Namespace()
	name := tenant.cluster.Name + "-cabpk-spire-container"

	refs := capiMachineDeploymentRefs{
		namespace:             namespace,
		clusterName:           tenant.cluster.Name,
		nicoMachineTemplate:   types.NamespacedName{Namespace: namespace, Name: name},
		kubeadmConfigTemplate: types.NamespacedName{Namespace: namespace, Name: name},
		machineDeployment:     types.NamespacedName{Namespace: namespace, Name: name},
	}
	spire := tenant.cfg.Spire

	By("Publishing the initial SPIRE trust bundle")
	Expect(applyBootstrapIdentityTrustBundle(ctx, tenant, managementClient)).To(Succeed())

	previousBootstrapTokens := expectSucceed(tenantBootstrapTokenNames(ctx, adminClient))

	By("Creating the CABPK MachineDeployment and associated resources")
	Expect(applyCAPIMachineDeploymentResources(ctx, managementClient, tenant, refs, spire)).To(Succeed())
	defer cleanupCAPIMachineDeploymentResources(context.WithoutCancel(ctx), managementClient, refs)

	By("Waiting for the Machine to be created")
	waitForMachineDeploymentMachine(ctx, managementClient, refs)

	By("Waiting for the Machine's bootstrap identity to be resolved")
	identity := assertBootstrapIdentityResolved(ctx, managementClient, tenant, refs)

	By("Verifying the Machine's bootstrap identity is authorized in the workload cluster")
	assertBootstrapAuthorization(ctx, tenantClient, managementClient, refs, identity)

	By("Verifying the kubelet client CSR is approved for the bootstrap identity")
	assertKubeletClientCSRIssued(ctx, tenantClient, managementClient, refs, identity)

	// A new bootstrap token would mean CABPK fell back to token-based bootstrap.
	By("Verifying CABPK did not create a kubeadm bootstrap token")
	assertNoKubeadmBootstrapTokenCreated(ctx, adminClient, previousBootstrapTokens)

	By("Waiting for the Machine to join the workload cluster")
	nodeName := assertBootstrapIdentityNodeJoined(ctx, tenantClient, managementClient, refs)

	By("Verifying the kubelet serving CSR is approved and issued")
	assertKubeletServingCSRIssued(ctx, adminClient, tenantClient, managementClient, refs, nodeName)

	By("Waiting for bootstrap authorization and temporary SPIRE join entry cleanup")
	assertBootstrapAuthorizationDeleted(ctx, tenantClient, identity)
	assertTemporarySpireEntryDeleted(ctx, managementClient, refs)

	By("Deleting the bootstrap-identity MachineDeployment")
	deleteCAPIMachineDeploymentResources(ctx, managementClient, refs)
}

func applyBootstrapIdentityTrustBundle(ctx context.Context, tenant *tenantTest, managementClient client.Client) error {
	bundle, err := tenant.tenantClients.ShowSPIREBundle(ctx)
	if err != nil {
		return fmt.Errorf("getting SPIRE server bundle for %s/%s: %w", mgmtns.Namespace(), bootstrapIdentityBundleSecret, err)
	}
	secret := &corev1.Secret{
		TypeMeta: metav1.TypeMeta{APIVersion: corev1.SchemeGroupVersion.String(), Kind: "Secret"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: mgmtns.Namespace(),
			Name:      bootstrapIdentityBundleSecret,
		},
		Data: map[string][]byte{bootstrapIdentityBundleKey: []byte(bundle)},
	}
	if err := managementClient.Patch(ctx, secret, client.Apply, client.FieldOwner(bootstrapIdentityFieldOwner), client.ForceOwnership); err != nil {
		return fmt.Errorf("applying %s/%s: %w", secret.Namespace, secret.Name, err)
	}
	return nil
}

func applyCAPIMachineDeploymentResources(
	ctx context.Context,
	c client.Client,
	tenant *tenantTest,
	refs capiMachineDeploymentRefs,
	spire e2econfig.Spire,
) error {
	for _, obj := range []client.Object{
		capiMachineDeploymentNicoContainersMachineTemplate(tenant, refs),
		capiMachineDeploymentKubeadmConfigTemplate(tenant, refs, spire, cabpkPreKubeadmCommands()),
		capiMachineDeployment(tenant, refs),
	} {
		if err := c.Patch(ctx, obj, client.Apply, client.FieldOwner(bootstrapIdentityFieldOwner), client.ForceOwnership); err != nil {
			return fmt.Errorf("applying %s %s: %w", obj.GetObjectKind().GroupVersionKind().Kind, client.ObjectKeyFromObject(obj), err)
		}
	}
	return nil
}

func capiMachineDeploymentNicoContainersMachineTemplate(tenant *tenantTest, refs capiMachineDeploymentRefs) *nicov1.NicoMachineTemplate {
	const ipxeScript = `#!ipxe
echo local-nico-cabpk-bootstrap-identity
`
	return &nicov1.NicoMachineTemplate{
		TypeMeta: metav1.TypeMeta{APIVersion: nicov1.GroupVersion.String(), Kind: "NicoMachineTemplate"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: refs.nicoMachineTemplate.Namespace,
			Name:      refs.nicoMachineTemplate.Name,
			Labels:    map[string]string{clusterv1.ClusterNameLabel: refs.clusterName},
		},
		Spec: nicov1.NicoMachineTemplateSpec{
			Template: nicov1.NicoMachineTemplateResource{
				Spec: nicov1.NicoMachineSpec{
					VPCID:                   nicoVpcID,
					InstanceTypeID:          nicoInstanceTypeID,
					Interfaces:              []nicov1.NicoMachineInterface{{SubnetID: nicoSubnetID}},
					SSHKeyGroupIDs:          []string{nicoSSHKeyGroupID},
					IpxeScript:              ipxeScript,
					CloudInitInjectHostname: true,
					Labels: map[string]string{
						keys.ClusterID.String(): tenant.cluster.ID.String(),
					},
				},
			},
		},
	}
}

func capiMachineDeploymentKubeadmConfigTemplate(
	tenant *tenantTest,
	refs capiMachineDeploymentRefs,
	spire e2econfig.Spire,
	preKubeadmCommands []string,
) *kubeadmv1.KubeadmConfigTemplate {
	return &kubeadmv1.KubeadmConfigTemplate{
		TypeMeta: metav1.TypeMeta{APIVersion: kubeadmv1.GroupVersion.String(), Kind: "KubeadmConfigTemplate"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: refs.kubeadmConfigTemplate.Namespace,
			Name:      refs.kubeadmConfigTemplate.Name,
			Labels:    map[string]string{clusterv1.ClusterNameLabel: refs.clusterName},
		},
		Spec: kubeadmv1.KubeadmConfigTemplateSpec{
			Template: kubeadmv1.KubeadmConfigTemplateResource{
				ObjectMeta: clusterv1.ObjectMeta{
					Labels: map[string]string{
						keys.BootstrapIdentityResolver.String(): constants.LabelValueBootstrapIdentityResolverSpireNicoTPM,
					},
				},
				Spec: kubeadmv1.KubeadmConfigSpec{
					Files:              cabpkFiles(tenant.trustDomain, spire),
					JoinConfiguration:  cabpkJoinConfiguration(refs.clusterName),
					PreKubeadmCommands: preKubeadmCommands,
				},
			},
		},
	}
}

func capiMachineDeployment(tenant *tenantTest, refs capiMachineDeploymentRefs) *clusterv1.MachineDeployment {
	replicas := int32(1)
	labels := map[string]string{
		clusterv1.ClusterNameLabel:               refs.clusterName,
		keys.SyncBootstrapAuthorization.String(): "true",
		keys.ApproveKubeletClientCSR.String():    "true",
		keys.ApproveKubeletServingCSRs.String():  "true",
	}
	return &clusterv1.MachineDeployment{
		TypeMeta: metav1.TypeMeta{APIVersion: clusterv1.GroupVersion.String(), Kind: "MachineDeployment"},
		ObjectMeta: metav1.ObjectMeta{
			Namespace: refs.machineDeployment.Namespace,
			Name:      refs.machineDeployment.Name,
			Labels:    map[string]string{clusterv1.ClusterNameLabel: refs.clusterName},
		},
		Spec: clusterv1.MachineDeploymentSpec{
			ClusterName: refs.clusterName,
			Replicas:    &replicas,
			Rollout: clusterv1.MachineDeploymentRolloutSpec{
				Strategy: clusterv1.MachineDeploymentRolloutStrategy{Type: clusterv1.OnDeleteMachineDeploymentStrategyType},
			},
			Selector: metav1.LabelSelector{MatchLabels: labels},
			Template: clusterv1.MachineTemplateSpec{
				ObjectMeta: clusterv1.ObjectMeta{Labels: labels},
				Spec: clusterv1.MachineSpec{
					ClusterName: refs.clusterName,
					Bootstrap: clusterv1.Bootstrap{ConfigRef: clusterv1.ContractVersionedObjectReference{
						APIGroup: kubeadmv1.GroupVersion.Group,
						Kind:     "KubeadmConfigTemplate",
						Name:     refs.kubeadmConfigTemplate.Name,
					}},
					InfrastructureRef: clusterv1.ContractVersionedObjectReference{
						APIGroup: nicov1.GroupVersion.Group,
						Kind:     "NicoMachineTemplate",
						Name:     refs.nicoMachineTemplate.Name,
					},
					Version: tenant.spec.KubernetesVersion,
				},
			},
		},
	}
}

func cabpkFiles(trustDomain string, spire e2econfig.Spire) []kubeadmv1.File {
	return []kubeadmv1.File{
		{
			Path:        "/etc/spire-agent/agent.conf",
			Owner:       "root:root",
			Permissions: "0644",
			Content:     spireAgentConfig(trustDomain, spire),
		},
		{
			Path:        "/etc/spire-agent/initial-trust-bundle.pem",
			Owner:       "root:root",
			Permissions: "0644",
			ContentFrom: kubeadmv1.FileSource{Secret: kubeadmv1.SecretFileSource{
				Name: bootstrapIdentityBundleSecret,
				Key:  bootstrapIdentityBundleKey,
			}},
		},
		{
			Path:        "/etc/systemd/system/spire-agent.service.d/10-workload-path.conf",
			Owner:       "root:root",
			Permissions: "0644",
			Content: `[Service]
AmbientCapabilities=CAP_SYS_PTRACE
`,
		},
		{
			Path:        "/etc/kubernetes/patches/kubeletconfiguration0+merge.yaml",
			Owner:       "root:root",
			Permissions: "0644",
			Content: `apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
kubeReserved:
  cpu: "100m"
  memory: "250Mi"
  ephemeral-storage: "250Mi"
systemReserved:
  memory: "250Mi"
`,
		},
	}
}

func spireAgentConfig(trustDomain string, spire e2econfig.Spire) string {
	return `agent {
    data_dir = "/var/lib/spire-agent"
    log_level = "DEBUG"
    server_address = "` + spire.ServerAddress + `"
    server_port = "` + spire.ServerPort + `"
    trust_domain = "` + trustDomain + `"
    trust_bundle_path = "/etc/spire-agent/initial-trust-bundle.pem"
}

plugins {
    KeyManager "disk" {
        plugin_data {
            directory = "/var/lib/spire-agent"
        }
    }

    NodeAttestor "tpm" {
        plugin_cmd = "/usr/local/lib/spire-agent/tpm_attestor_agent"
        plugin_checksum = "${TPM_PLUGIN_CHECKSUM}"
        plugin_data {}
    }

    WorkloadAttestor "unix" {
        plugin_data {
            discover_workload_path = true
        }
    }
}
`
}

func cabpkJoinConfiguration(clusterName string) kubeadmv1.JoinConfiguration {
	return kubeadmv1.JoinConfiguration{
		Discovery: kubeadmv1.Discovery{
			File: kubeadmv1.FileDiscovery{
				KubeConfigPath: bootstrapIdentityDiscoveryPath,
				KubeConfig: kubeadmv1.FileDiscoveryKubeConfig{
					User: kubeadmv1.KubeConfigUser{
						Exec: kubeadmv1.KubeConfigAuthExec{
							APIVersion: "client.authentication.k8s.io/v1",
							Command:    bootstrapIdentityExecAuthPath,
							Env: []kubeadmv1.KubeConfigAuthExecEnv{
								{Name: "SPIFFE_ENDPOINT_SOCKET", Value: bootstrapIdentitySpireSocket},
								{Name: "SPIFFE_JWT_AUDIENCE", Value: clusterName},
								{Name: "SPIFFE_JWT_HINT", Value: bootstrapIdentityHint},
							},
						},
					},
				},
			},
		},
		NodeRegistration: kubeadmv1.NodeRegistrationOptions{
			CRISocket: "unix:///var/run/containerd/containerd.sock",
			Taints: &[]corev1.Taint{{
				Key:    "nke.nvidia.com/provisioning",
				Value:  "true",
				Effect: corev1.TaintEffectNoSchedule,
			}},
		},
		Patches: kubeadmv1.Patches{Directory: "/etc/kubernetes/patches"},
	}
}

func cabpkPreKubeadmCommands() []string {
	return []string{
		"if dpkg-query -W nvke-agent >/dev/null 2>&1; then DEBIAN_FRONTEND=noninteractive apt-get purge -y nvke-agent; fi",
		"systemctl daemon-reload",
		"systemctl restart spire-agent.service",
	}
}

func machineDeploymentMachine(ctx context.Context, c client.Client, refs capiMachineDeploymentRefs) (*clusterv1.Machine, error) {
	list := &clusterv1.MachineList{}
	if err := c.List(ctx, list,
		client.InNamespace(refs.namespace),
		client.MatchingLabels{
			clusterv1.ClusterNameLabel:           refs.clusterName,
			clusterv1.MachineDeploymentNameLabel: refs.machineDeployment.Name,
		},
	); err != nil {
		return nil, fmt.Errorf("listing Machines for MachineDeployment %s: %w", refs.machineDeployment, err)
	}
	if len(list.Items) != 1 {
		return nil, fmt.Errorf("found %d Machines for MachineDeployment %s, want 1", len(list.Items), refs.machineDeployment)
	}
	return list.Items[0].DeepCopy(), nil
}

func waitForMachineDeploymentMachine(ctx context.Context, c client.Client, refs capiMachineDeploymentRefs) {
	Eventually(func(ctx context.Context) error {
		_, err := machineDeploymentMachine(ctx, c, refs)
		return err
	}).WithContext(ctx).WithTimeout(10 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())
}

func assertBootstrapIdentityResolved(ctx context.Context, c client.Client, tenant *tenantTest, refs capiMachineDeploymentRefs) string {
	var identity string
	By("Waiting for the Machine bootstrap identity annotation, resolved condition, and SPIRE entry")
	Eventually(func(ctx context.Context) error {
		current, err := machineDeploymentMachine(ctx, c, refs)
		if err != nil {
			return err
		}

		identity = keys.MachineBootstrapIdentity.Value(current.Annotations)
		if identity == "" {
			return fmt.Errorf("Machine %s has no bootstrap identity yet", current.Name)
		}

		expectedIdentity := "spiffe://" + tenant.trustDomain + constants.BootstrapSpiffeIDPathPrefix + string(current.UID)
		if identity != expectedIdentity {
			return fmt.Errorf("bootstrap identity = %q, want %q", identity, expectedIdentity)
		}

		if err := requireMachineCondition(current, bootstrapcontrollers.BootstrapIdentityResolvedCondition, metav1.ConditionTrue, bootstrapcontrollers.BootstrapIdentityResolvedReason); err != nil {
			return err
		}

		if err := assertSpireEntry(ctx, c, tenant, refs, current, expectedIdentity); err != nil {
			return err
		}

		return nil
	}).WithContext(ctx).WithTimeout(20 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())

	return identity
}

func assertSpireEntry(ctx context.Context, c client.Client, tenant *tenantTest, refs capiMachineDeploymentRefs, machine *clusterv1.Machine, expectedIdentity string) error {
	nicoMachine := &nicov1.NicoMachine{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: refs.namespace, Name: machine.Spec.InfrastructureRef.Name}, nicoMachine); err != nil {
		return fmt.Errorf("getting NicoMachine %s: %w", machine.Spec.InfrastructureRef.Name, err)
	}
	if nicoMachine.Status.TpmEkPubHash == "" {
		return fmt.Errorf("NicoMachine %s has no tpmEkPubHash yet", nicoMachine.Name)
	}

	entry := &spirev1alpha1.ClusterStaticEntry{}
	if err := c.Get(ctx, types.NamespacedName{Name: bootstrapClusterStaticEntryName(machine)}, entry); err != nil {
		return fmt.Errorf("getting bootstrap ClusterStaticEntry: %w", err)
	}

	expectedParent := "spiffe://" + tenant.trustDomain + constants.TPMSpireAgentPath + nicoMachine.Status.TpmEkPubHash
	if entry.Spec.ParentID != expectedParent || entry.Spec.SPIFFEID != expectedIdentity {
		return fmt.Errorf("ClusterStaticEntry parentID/SPIFFEID = %q/%q, want %q/%q", entry.Spec.ParentID, entry.Spec.SPIFFEID, expectedParent, expectedIdentity)
	}

	if entry.Spec.Hint != bootstrapIdentityHint || !slices.Contains(entry.Spec.Selectors, "unix:path:"+bootstrapIdentityExecAuthPath) {
		return fmt.Errorf("ClusterStaticEntry selectors/hint = %v/%q", entry.Spec.Selectors, entry.Spec.Hint)
	}
	return nil
}

func bootstrapClusterStaticEntryName(machine *clusterv1.Machine) string {
	return "bootstrap-" + string(machine.UID)
}

func assertBootstrapAuthorization(ctx context.Context, tenantClient client.Client, managementClient client.Client, refs capiMachineDeploymentRefs, identity string) {
	By("Waiting for bootstrap RBAC to include the resolved identity")
	Eventually(func(ctx context.Context) error {
		if err := assertBootstrapSubjectPresent(ctx, tenantClient, identity); err != nil {
			return err
		}
		machine, err := machineDeploymentMachine(ctx, managementClient, refs)
		if err != nil {
			return err
		}
		if err := requireMachineCondition(machine, bootstrapcontrollers.BootstrapAuthorizationSyncedCondition, metav1.ConditionTrue, bootstrapcontrollers.BootstrapAuthorizationSyncedReason); err != nil {
			return err
		}
		return nil
	}).WithContext(ctx).WithTimeout(5 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())
}

func tenantBootstrapTokenNames(ctx context.Context, tenantClient client.Client) (map[string]struct{}, error) {
	var secrets corev1.SecretList
	if err := tenantClient.List(ctx, &secrets, client.InNamespace("kube-system")); err != nil {
		return nil, fmt.Errorf("listing bootstrap token Secrets: %w", err)
	}
	names := make(map[string]struct{})
	for i := range secrets.Items {
		if secrets.Items[i].Type == corev1.SecretTypeBootstrapToken {
			names[secrets.Items[i].Name] = struct{}{}
		}
	}
	return names, nil
}

func assertNoKubeadmBootstrapTokenCreated(ctx context.Context, adminClient client.Client, previousBootstrapTokens map[string]struct{}) {
	currentBootstrapTokens := expectSucceed(tenantBootstrapTokenNames(ctx, adminClient))
	for name := range currentBootstrapTokens {
		if _, found := previousBootstrapTokens[name]; !found {
			Fail(fmt.Sprintf("unexpected bootstrap token Secret %s for bootstrap-identity worker", name))
		}
	}
}

func findIssuedCSR(ctx context.Context, tenantClient client.Client, signerName, username, approvalReason string) (*certificatesv1.CertificateSigningRequest, error) {
	var csrs certificatesv1.CertificateSigningRequestList
	if err := tenantClient.List(ctx, &csrs); err != nil {
		return nil, fmt.Errorf("listing tenant CSRs: %w", err)
	}
	for i := range csrs.Items {
		csr := &csrs.Items[i]
		if csr.Spec.SignerName != signerName || csr.Spec.Username != username {
			continue
		}
		if denied := csrCondition(csr, certificatesv1.CertificateDenied); denied != nil {
			return nil, fmt.Errorf("CSR %s was denied: reason=%q message=%q", csr.Name, denied.Reason, denied.Message)
		}
		approved := csrCondition(csr, certificatesv1.CertificateApproved)
		if approved == nil {
			return nil, fmt.Errorf("CSR %s is still pending", csr.Name)
		}
		if approved.Reason != approvalReason {
			return nil, fmt.Errorf("CSR %s was approved by %q, want %q", csr.Name, approved.Reason, approvalReason)
		}
		if len(csr.Status.Certificate) == 0 {
			return nil, fmt.Errorf("CSR %s is approved but has no issued certificate", csr.Name)
		}
		return csr, nil
	}
	return nil, fmt.Errorf("no issued CSR found for signer %s and username %s", signerName, username)
}

func assertKubeletClientCSRIssued(ctx context.Context, tenantClient client.Client, managementClient client.Client, refs capiMachineDeploymentRefs, identity string) {
	By("Waiting for the kubelet client CSR to be approved and issued")
	Eventually(func(ctx context.Context) error {
		if _, err := findIssuedCSR(ctx, tenantClient, certificatesv1.KubeAPIServerClientKubeletSignerName, identity, kubeletcsr.KubeletClientCSRApprovalReason); err != nil {
			return err
		}
		machine, err := machineDeploymentMachine(ctx, managementClient, refs)
		if err != nil {
			return err
		}
		return requireMachineCondition(machine, kubeletcsr.KubeletClientCertificateIssuedCondition, metav1.ConditionTrue, kubeletcsr.KubeletClientCertificateIssuedReason)
	}).WithContext(ctx).WithTimeout(20 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())
}

func assertBootstrapIdentityNodeJoined(ctx context.Context, tenantClient client.Client, managementClient client.Client, refs capiMachineDeploymentRefs) string {
	By("Waiting for node join")
	var nodeName string
	Eventually(func(ctx context.Context) error {
		machine, err := machineDeploymentMachine(ctx, managementClient, refs)
		if err != nil {
			return err
		}
		if !machine.Status.NodeRef.IsDefined() {
			return fmt.Errorf("Machine %s has no nodeRef yet", machine.Name)
		}
		nodeName = machine.Status.NodeRef.Name
		if got := keys.MachineBootstrapIdentity.Value(machine.Annotations); got != "" {
			return fmt.Errorf("Machine %s still has bootstrap identity %q", machine.Name, got)
		}
		node := &corev1.Node{}
		if err := tenantClient.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
			return fmt.Errorf("getting tenant Node %s: %w", nodeName, err)
		}
		return nil
	}).WithContext(ctx).WithTimeout(30 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())
	return nodeName
}

func assertBootstrapAuthorizationDeleted(ctx context.Context, tenantClient client.Client, identity string) {
	Eventually(func(ctx context.Context) error {
		return assertBootstrapSubjectAbsent(ctx, tenantClient, identity)
	}).WithContext(ctx).WithTimeout(5 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())
}

func assertTemporarySpireEntryDeleted(ctx context.Context, managementClient client.Client, refs capiMachineDeploymentRefs) {
	Eventually(func(ctx context.Context) error {
		machine, err := machineDeploymentMachine(ctx, managementClient, refs)
		if err != nil {
			return err
		}
		entry := &spirev1alpha1.ClusterStaticEntry{}
		err = managementClient.Get(ctx, types.NamespacedName{Name: bootstrapClusterStaticEntryName(machine)}, entry)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("checking temporary ClusterStaticEntry: %w", err)
		}
		return fmt.Errorf("temporary ClusterStaticEntry %s still exists", entry.Name)
	}).WithContext(ctx).WithTimeout(5 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())
}

func assertKubeletServingCSRIssued(ctx context.Context, _ client.Client, tenantClient client.Client, managementClient client.Client, refs capiMachineDeploymentRefs, nodeName string) {
	waitForIssuedServingCSR(ctx, tenantClient, nodeName)
	machine := expectSucceed(machineDeploymentMachine(ctx, managementClient, refs))
	Expect(requireMachineCondition(machine, kubeletcsr.KubeletServingCSRApprovalReadyCondition, metav1.ConditionTrue, kubeletcsr.KubeletServingCSRApprovalReadyReason)).To(Succeed())
}

func waitForIssuedServingCSR(ctx context.Context, tenantClient client.Client, nodeName string) {
	Eventually(func(ctx context.Context) error {
		if _, err := findIssuedCSR(ctx, tenantClient, certificatesv1.KubeletServingSignerName, "system:node:"+nodeName, kubeletcsr.KubeletServingCSRApprovalReason); err != nil {
			return err
		}
		return nil
	}).WithContext(ctx).WithTimeout(5 * time.Minute).WithPolling(time.Second).Should(Succeed())
}

func cleanupCAPIMachineDeploymentResources(ctx context.Context, managementClient client.Client, refs capiMachineDeploymentRefs) {
	deleteCAPIMachineDeploymentResources(ctx, managementClient, refs)
}

func deleteCAPIMachineDeploymentResources(ctx context.Context, c client.Client, refs capiMachineDeploymentRefs) {
	Eventually(func(ctx context.Context) error {
		resources := []client.Object{
			&clusterv1.MachineDeployment{ObjectMeta: metav1.ObjectMeta{Namespace: refs.machineDeployment.Namespace, Name: refs.machineDeployment.Name}},
			&kubeadmv1.KubeadmConfigTemplate{ObjectMeta: metav1.ObjectMeta{Namespace: refs.kubeadmConfigTemplate.Namespace, Name: refs.kubeadmConfigTemplate.Name}},
			&nicov1.NicoMachineTemplate{ObjectMeta: metav1.ObjectMeta{Namespace: refs.nicoMachineTemplate.Namespace, Name: refs.nicoMachineTemplate.Name}},
		}

		for _, obj := range resources {
			if err := c.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("deleting %T %s: %w", obj, client.ObjectKeyFromObject(obj), err)
			}
		}

		for _, obj := range resources {
			if err := c.Get(ctx, client.ObjectKeyFromObject(obj), obj); err == nil {
				return fmt.Errorf("%T %s still exists", obj, client.ObjectKeyFromObject(obj))
			} else if !apierrors.IsNotFound(err) {
				return fmt.Errorf("checking %T %s: %w", obj, client.ObjectKeyFromObject(obj), err)
			}
		}
		return nil
	}).WithContext(ctx).WithTimeout(20 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())
}

func assertBootstrapSubjectPresent(ctx context.Context, tenantClient client.Client, identity string) error {
	return assertBootstrapSubjectPresence(ctx, tenantClient, identity, true)
}

func assertBootstrapSubjectAbsent(ctx context.Context, tenantClient client.Client, identity string) error {
	return assertBootstrapSubjectPresence(ctx, tenantClient, identity, false)
}

func assertBootstrapSubjectPresence(ctx context.Context, tenantClient client.Client, identity string, wantPresent bool) error {
	for _, name := range []string{bootstrapNodeBootstrapperBindingName, bootstrapKubeadmGetNodesBindingName} {
		binding := &rbacv1.ClusterRoleBinding{}
		if err := tenantClient.Get(ctx, types.NamespacedName{Name: name}, binding); err != nil {
			return fmt.Errorf("getting tenant ClusterRoleBinding %s: %w", name, err)
		}
		if subjectPresent(binding.Subjects, identity) != wantPresent {
			return fmt.Errorf("ClusterRoleBinding %s subject presence = %t, want %t", name, !wantPresent, wantPresent)
		}
	}
	for _, key := range []types.NamespacedName{
		{Namespace: "kube-system", Name: bootstrapKubeadmConfigBindingName},
		{Namespace: "kube-system", Name: bootstrapKubeletConfigBindingName},
		{Namespace: "kube-system", Name: bootstrapKubeProxyBindingName},
		{Namespace: "kube-public", Name: bootstrapClusterInfoBindingName},
	} {
		binding := &rbacv1.RoleBinding{}
		if err := tenantClient.Get(ctx, key, binding); err != nil {
			return fmt.Errorf("getting tenant RoleBinding %s: %w", key, err)
		}
		if subjectPresent(binding.Subjects, identity) != wantPresent {
			return fmt.Errorf("RoleBinding %s subject presence = %t, want %t", key, !wantPresent, wantPresent)
		}
	}
	return nil
}

func subjectPresent(subjects []rbacv1.Subject, name string) bool {
	return slices.ContainsFunc(subjects, func(subject rbacv1.Subject) bool {
		return subject.Kind == rbacv1.UserKind && subject.Name == name
	})
}

func requireMachineCondition(machine *clusterv1.Machine, conditionType string, status metav1.ConditionStatus, reason string) error {
	condition := meta.FindStatusCondition(machine.Status.Conditions, conditionType)
	if condition == nil {
		return fmt.Errorf("Machine %s has no %s condition", machine.Name, conditionType)
	}
	if condition.Status != status || condition.Reason != reason {
		return fmt.Errorf("Machine %s condition %s = %s/%s, want %s/%s", machine.Name, conditionType, condition.Status, condition.Reason, status, reason)
	}
	return nil
}

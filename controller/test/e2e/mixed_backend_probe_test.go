// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	nicov1 "github.com/dsx-ai-factory/cluster-api-provider-nico/api/v1alpha1"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/dsx-ai-factory/nvke/controller/internal/keys"
	e2econfig "github.com/dsx-ai-factory/nvke/controller/test/e2e/internal/config"
	"github.com/dsx-ai-factory/nvke/controller/test/e2e/internal/mgmtns"
	"github.com/dsx-ai-factory/nvke/controller/test/e2e/internal/nvke"
)

const (
	mixedBackendLabel          = "mixed-backend-probe"
	mixedBackendVMInstanceType = "00000000-0000-0000-0000-000000000006"
	mixedBackendVMVpcPrefix    = "00000000-0000-0000-0000-000000000007"
	mixedBackendExecAuthURL    = "https://github.com/spiffe/k8s-spiffe-workload-jwt-exec-auth/releases/download/v0.3.0/k8s-spiffe-workload-jwt-exec-auth_Linux_x86_64.tar.gz"
)

var _ = Describe("NVKE mixed nico-sim backends", Label(mixedBackendLabel), Ordered, ContinueOnFailure, func() {
	var (
		clusterSpec = testSpec{
			buildSpec: mixedBackendSpec,
			shape: clusterShape{
				controlPlaneConfig:     &nvke.ControlPlaneConfigSpec{DesiredCount: 1},
			},
			options: nvke.Options{Provision: 30 * time.Minute, Delete: 10 * time.Minute, Poll: 5 * time.Second},
		}

		tenant            tenantTest
		failed            bool
		clusterCreateTime time.Duration
	)

	BeforeAll(func(ctx context.Context) {
		tenant = expectSucceed(setupTenantTest(ctx, expectSucceed(configuredManagement()), clusterSpec.options))
		start := time.Now()
		tenant.initCluster(ctx, clusterSpec)
		clusterCreateTime = time.Since(start)
	}, NodeTimeout(60*time.Minute))

	BeforeEach(func() {
		if tenant.cluster == nil {
			Skip("Cluster creation failed")
		}
	})

	AfterEach(func() { failed = failed || CurrentSpecReport().Failed() })

	AfterAll(func(ctx context.Context) {
		keepCluster := tenant.cfg.Lifecycle.ReuseCluster != "" || tenant.cfg.Lifecycle.SkipDelete || (tenant.cfg.Lifecycle.PreserveOnFailure && failed)
		if tenant.cluster == nil || keepCluster {
			return
		}
		tenant.deleteClusterAndWait(ctx, nil)
	}, NodeTimeout(15*time.Minute))

	It("joins a CABPK VM worker to a container control plane", func(ctx context.Context) {
		assertCABPKVMWorkerJoinsMixedBackendCluster(ctx, &tenant, clusterCreateTime)
	}, Label("lifecycle", "tpm-attestation", bootstrapIdentityLabel), NodeTimeout(60*time.Minute))
})

func mixedBackendSpec(cfg e2econfig.Config, name string, shape clusterShape) nvke.ClusterSpec {
	if os.Getenv("NKE_E2E_MIXED_PROBE_CP") != "vm" {
		return nicoSpec(cfg, name, shape)
	}

	spec := nicoSpec(cfg, name, shape)
	spec.Backend = nvke.BackendNicoForge
	spec.ControlPlane.Config = &nvke.ControlPlaneConfigSpec{
		DesiredCount:         shape.controlPlaneConfig.DesiredCount,
		InstanceTypeID:       mixedBackendVMInstanceType,
		VpcPrefixIDs:         []string{mixedBackendVMVpcPrefix},
		SSHKeyGroupIDs:       []string{nicoSSHKeyGroupID},
		SystemReservedMemory: "250Mi",
	}
	spec.NodePayloads = &nvke.RolePayloads{
		ControlPlane: nvke.NodePayloads{
			IPXEScript:         mixedBackendVMIpxeScript(),
			PreKubeadmCommands: []string{"systemctl disable --now nvke-agent.service || true"},
		},
		Worker: nvke.NodePayloads{
			IPXEScript:         mixedBackendVMIpxeScript(),
			PreKubeadmCommands: mixedBackendVMWorkerPreKubeadmCommands(spec.KubernetesVersion, spec.CNIVersion),
		},
	}
	return spec
}

func assertCABPKVMWorkerJoinsMixedBackendCluster(ctx context.Context, tenant *tenantTest, clusterCreateTime time.Duration) {
	GinkgoHelper()

	managementClient := tenant.k8sClient
	tenantClient := expectSucceed(tenant.tenantClients.GetClient(ctx, tenant.cluster.Name))
	adminClient := expectSucceed(tenant.tenantClients.GetAdminClient(ctx, tenant.cluster.Name))

	namespace := mgmtns.Namespace()
	name := tenant.cluster.Name + "-mixed-vm-worker"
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

	By("Creating the mixed-backend CABPK MachineDeployment and associated resources")
	applyStart := time.Now()
	Expect(applyMixedBackendMachineDeploymentResources(ctx, managementClient, tenant, refs, spire)).To(Succeed())
	defer cleanupCAPIMachineDeploymentResources(context.WithoutCancel(ctx), managementClient, refs)

	By("Waiting for the Machine to be created")
	waitForMachineDeploymentMachine(ctx, managementClient, refs)

	By("Waiting for the VM-backed NicoMachine to be provisioned")
	instanceID, provisionedAfterApply := waitForMixedBackendNicoMachineProvisioned(ctx, managementClient, refs, applyStart)
	GinkgoWriter.Printf("mixed-backend VM instanceID=%s\n", instanceID)

	By("Waiting for the Machine's bootstrap identity to be resolved")
	identityStart := time.Now()
	identity := assertBootstrapIdentityResolved(ctx, managementClient, tenant, refs)
	identityAfterProvision := time.Since(identityStart)

	By("Verifying the Machine's bootstrap identity is authorized in the workload cluster")
	assertBootstrapAuthorization(ctx, tenantClient, managementClient, refs, identity)

	By("Verifying the kubelet client CSR is approved for the bootstrap identity")
	assertKubeletClientCSRIssued(ctx, tenantClient, managementClient, refs, identity)

	By("Verifying CABPK did not create a kubeadm bootstrap token")
	assertNoKubeadmBootstrapTokenCreated(ctx, adminClient, previousBootstrapTokens)

	By("Waiting for the VM worker to join the workload cluster")
	joinStart := time.Now()
	nodeName := assertBootstrapIdentityNodeJoined(ctx, tenantClient, managementClient, refs)
	joinAfterIdentity := time.Since(joinStart)

	By("Verifying the kubelet serving CSR is approved and issued")
	assertKubeletServingCSRIssued(ctx, adminClient, tenantClient, managementClient, refs, nodeName)

	By("Waiting for bootstrap authorization and temporary SPIRE join entry cleanup")
	assertBootstrapAuthorizationDeleted(ctx, tenantClient, identity)
	assertTemporarySpireEntryDeleted(ctx, managementClient, refs)

	By("Deleting the mixed-backend MachineDeployment")
	deleteCAPIMachineDeploymentResources(ctx, managementClient, refs)

	AddReportEntry("mixed-backend timings", map[string]string{
		"clusterCreateToControlPlaneReady": clusterCreateTime.String(),
		"machineDeploymentToProvisioned":   provisionedAfterApply.String(),
		"provisionedToIdentityResolved":    identityAfterProvision.String(),
		"identityResolvedToNodeJoined":     joinAfterIdentity.String(),
		"totalWorkerApplyToNodeJoined":     time.Since(applyStart).String(),
	})
}

func applyMixedBackendMachineDeploymentResources(
	ctx context.Context,
	c client.Client,
	tenant *tenantTest,
	refs capiMachineDeploymentRefs,
	spire e2econfig.Spire,
) error {
	for _, obj := range []client.Object{
		mixedBackendVMWorkerMachineTemplate(tenant, refs),
		capiMachineDeploymentKubeadmConfigTemplate(tenant, refs, spire, mixedBackendVMWorkerPreKubeadmCommands(tenant.spec.KubernetesVersion, tenant.spec.CNIVersion)),
		capiMachineDeployment(tenant, refs),
	} {
		if err := c.Patch(ctx, obj, client.Apply, client.FieldOwner(bootstrapIdentityFieldOwner), client.ForceOwnership); err != nil {
			return fmt.Errorf("applying %s %s: %w", obj.GetObjectKind().GroupVersionKind().Kind, client.ObjectKeyFromObject(obj), err)
		}
	}
	return nil
}

func mixedBackendVMWorkerMachineTemplate(tenant *tenantTest, refs capiMachineDeploymentRefs) *nicov1.NicoMachineTemplate {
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
					InstanceTypeID:          mixedBackendVMInstanceType,
					Interfaces:              []nicov1.NicoMachineInterface{{VPCPrefixID: mixedBackendVMVpcPrefix}},
					SSHKeyGroupIDs:          []string{nicoSSHKeyGroupID},
					IpxeScript:              mixedBackendVMIpxeScript(),
					CloudInitInjectHostname: true,
					Labels: map[string]string{
						keys.ClusterID.String(): tenant.cluster.ID.String(),
					},
				},
			},
		},
	}
}

func waitForMixedBackendNicoMachineProvisioned(ctx context.Context, c client.Client, refs capiMachineDeploymentRefs, started time.Time) (string, time.Duration) {
	GinkgoHelper()
	var instanceID string
	Eventually(func(ctx context.Context) error {
		machine, err := machineDeploymentMachine(ctx, c, refs)
		if err != nil {
			return err
		}
		if !machine.Spec.InfrastructureRef.IsDefined() {
			return fmt.Errorf("Machine %s has no infrastructure ref yet", machine.Name)
		}
		nicoMachine := &nicov1.NicoMachine{}
		key := client.ObjectKey{Namespace: refs.namespace, Name: machine.Spec.InfrastructureRef.Name}
		if err := c.Get(ctx, key, nicoMachine); err != nil {
			return fmt.Errorf("getting NicoMachine %s: %w", key, err)
		}
		if nicoMachine.Status.InstanceID == "" {
			return fmt.Errorf("NicoMachine %s has no instanceID yet", key)
		}
		instanceID = nicoMachine.Status.InstanceID
		if !nicoMachine.Status.Ready {
			return fmt.Errorf("NicoMachine %s instance %s is not ready yet", key, instanceID)
		}
		return nil
	}).WithContext(ctx).WithTimeout(30 * time.Minute).WithPolling(5 * time.Second).Should(Succeed())
	return instanceID, time.Since(started)
}

func mixedBackendVMWorkerPreKubeadmCommands(kubernetesVersion, cniVersion string) []string {
	commands := []string{
		"DEBIAN_FRONTEND=noninteractive apt-get purge -y nvke-agent",
		"sed -i 's#nke-prod-assets.s3.us-west-2.amazonaws.com#d1veq6e8nuk2fy.cloudfront.net#' /etc/apt/sources.list.d/*.list /etc/apt/sources.list.d/*.sources 2>/dev/null || true",
		"apt-get update",
		"mkdir -p /opt/spiffe/bin /tmp/spiffe-exec-auth",
		"curl -fsSL " + mixedBackendExecAuthURL + " -o /tmp/spiffe-exec-auth/k8s-spiffe-workload-jwt-exec-auth.tar.gz",
		"printf '0f55d73172b8f18eb4a567f59b3c9e0a84190dca4d5dd536fc90206f0339f2f2  /tmp/spiffe-exec-auth/k8s-spiffe-workload-jwt-exec-auth.tar.gz\n' | sha256sum -c -",
		"tar -xzf /tmp/spiffe-exec-auth/k8s-spiffe-workload-jwt-exec-auth.tar.gz -C /tmp/spiffe-exec-auth",
		"install -m 0755 /tmp/spiffe-exec-auth/k8s-spiffe-workload-jwt-exec-auth /opt/spiffe/bin/k8s-spiffe-workload-jwt-exec-auth",
		fmt.Sprintf("DEBIAN_FRONTEND=noninteractive apt-get install -y nke-kubeadm-distro-%s spire-agent", strings.TrimPrefix(kubernetesVersion, "v")),
	}
	if cniVersion != "" {
		commands = append(commands, fmt.Sprintf("DEBIAN_FRONTEND=noninteractive apt-get install -y nke-cni-ovn-images-%s", cniVersion))
	}
	commands = append(commands,
		"curl -fsSL http://carbide-pxe.forge:18080/files/runbooks/configure-openvswitch.sh -o /usr/sbin/configure-openvswitch",
		"chmod 0755 /usr/sbin/configure-openvswitch",
		"systemctl daemon-reload",
		"systemctl restart spire-agent.service",
		"configure-openvswitch",
	)
	return commands
}

func mixedBackendVMIpxeScript() string {
	return `#!ipxe
set boot-loader http://127.0.0.1/qcow-imager.efi
set image-url http://127.0.0.1:18080/files/images/nvke-node.qcow2
set disk-strategy smallest
set console-config console=tty0 console=ttyS1,115200
set kernel-params pci=realloc=off reboot=pci loglevel=1 iommu=pt intel_iommu=on
set luks-key luks.key=changeit
set cloud-init-ds ds=nocloud-net;s=${cloudinit-url}

chain ${boot-loader} ${console-config} ${kernel-params} ${luks-key} image_url=${image-url} disk_strategy=${disk-strategy} ${cloud-init-ds} update_grub_template=yes update_grub_cfg=yes
boot
`
}

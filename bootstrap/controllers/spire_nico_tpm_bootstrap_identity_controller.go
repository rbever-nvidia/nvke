// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	nicov1 "github.com/dsx-ai-factory/cluster-api-provider-nico/api/v1alpha1"
	spirev1alpha1 "github.com/spiffe/spire-controller-manager/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	bootstrapv1alpha1 "github.com/dsx-ai-factory/nvke/bootstrap/api/v1alpha1"
	"github.com/dsx-ai-factory/nvke/bootstrap/internal/config"
	"github.com/dsx-ai-factory/nvke/bootstrap/internal/identity"
)

const (
	spireNicoTPMBootstrapIdentityFinalizer = nvkeDomain + "/spire-nico-tpm-bootstrap-identity"
	tpmSpireAgentPath                      = "/spire/agent/tpm/"
	bootstrapSpiffeIDPathPrefix            = "/bootstrap/"
)

// +kubebuilder:rbac:groups=infrastructure.cluster.x-k8s.io,resources=nicomachines,verbs=get;list;watch
// +kubebuilder:rbac:groups=spire.spiffe.io,resources=clusterstaticentries,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=machines,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=cluster.x-k8s.io,resources=machines/status,verbs=get;update;patch

// SpireNicoTPMBootstrapIdentityController gives a Machine a temporary SPIRE workload identity
// for kubelet TLS bootstrap when its NVKEConfig configures SPIRE with TPM node attestation.
//
// For a NicoMachine with status.tpmEkPubHash set, it derives the SPIRE agent parent ID:
//
//	spiffe://<trust-domain>/spire/agent/tpm/<hash>
//
// It creates a ClusterStaticEntry that allows the kubelet SPIRE exec-auth plugin to receive
// the workload identity spiffe://<trust-domain>/bootstrap/<machine-uid>, using the execPluginPath
// and jwt.hint from NVKEConfig (falling back to provider defaults), and publishes that SPIFFE ID
// in the Machine's nvke.nvidia.com/bootstrap-identity annotation. Once CAPI reports a nodeRef,
// the temporary ClusterStaticEntry and annotation are removed.
type SpireNicoTPMBootstrapIdentityController struct {
	Client              client.Client
	Config              config.Config
	TrustBundleProvider identity.TrustBundleProvider
	Logger              *slog.Logger
}

// SetupWithManager wires the controller to reconcile Machines, NVKEConfigs, and NicoMachines.
func (c *SpireNicoTPMBootstrapIdentityController) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&clusterv1.Machine{}).
		Watches(
			&bootstrapv1alpha1.NVKEConfig{},
			handler.EnqueueRequestsFromMapFunc(machineRequestForNVKEConfig),
		).
		Watches(
			&nicov1.NicoMachine{},
			handler.EnqueueRequestsFromMapFunc(machineRequestForNicoMachine),
			builder.WithPredicates(nicoMachineTPMHashChanged()),
		).
		Named(FieldManagerSpireNicoTPMBootstrapIdentity).
		Complete(c)
}

func machineRequestForNVKEConfig(_ context.Context, obj client.Object) []reconcile.Request {
	if _, ok := obj.(*bootstrapv1alpha1.NVKEConfig); !ok {
		return nil
	}
	return machineRequestForControllerOwner(obj)
}

func machineRequestForNicoMachine(_ context.Context, obj client.Object) []reconcile.Request {
	if _, ok := obj.(*nicov1.NicoMachine); !ok {
		return nil
	}
	return machineRequestForControllerOwner(obj)
}

func nicoMachineTPMHashChanged() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldMachine, ok := e.ObjectOld.(*nicov1.NicoMachine)
			if !ok {
				return false
			}
			newMachine, ok := e.ObjectNew.(*nicov1.NicoMachine)
			if !ok {
				return false
			}
			return oldMachine.Status.TpmEkPubHash != newMachine.Status.TpmEkPubHash
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// Reconcile resolves and publishes the temporary SPIRE NICo TPM bootstrap identity for a Machine.
func (c *SpireNicoTPMBootstrapIdentityController) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := c.Logger.With("machineNamespace", req.Namespace, "machineName", req.Name)

	machine := &clusterv1.Machine{}
	if err := c.Client.Get(ctx, req.NamespacedName, machine); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("getting machine: %w", err)
	}

	if !machine.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, c.cleanupBootstrapIdentity(ctx, machine, c.Config.SpireTrustDomain)
	}

	nvkeConfig, selected, err := c.nvkeConfigForMachine(ctx, machine)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !selected {
		return ctrl.Result{}, c.cleanupBootstrapIdentity(ctx, machine, c.Config.SpireTrustDomain)
	}

	spireCfg := identity.ResolveSPIREConfig(nvkeConfig.Spec.BootstrapIdentity.SPIRE, c.Config, machine.Spec.ClusterName)
	trustDomain, err := resolveSpireTrustDomain(ctx, spireCfg, c.TrustBundleProvider)
	if err != nil {
		return ctrl.Result{}, c.setCondition(ctx, machine, metav1.ConditionFalse, BootstrapIdentityConfigurationInvalidReason, err.Error())
	}

	if machine.Status.NodeRef.IsDefined() {
		// The node has joined the cluster, so the temporary bootstrap identity is no longer needed.
		return ctrl.Result{}, c.cleanupBootstrapIdentity(ctx, machine, trustDomain)
	}

	parentIDResolution, err := c.resolveSpireAgentParentID(ctx, machine, trustDomain)
	if err != nil {
		return ctrl.Result{}, err
	}
	if parentIDResolution.parentID == "" {
		logger.Info("SPIRE agent parent ID not resolved", "reason", parentIDResolution.reason, "message", parentIDResolution.message)
		// The NicoMachine may have been deleted after publication, so remove any bootstrap authorization tied to it.
		if err := c.cleanupBootstrapIdentity(ctx, machine, trustDomain); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, c.setCondition(ctx, machine, metav1.ConditionFalse, parentIDResolution.reason, parentIDResolution.message)
	}

	if spireCfg.ExecPluginPath == "" {
		return ctrl.Result{}, c.setCondition(
			ctx,
			machine,
			metav1.ConditionFalse,
			BootstrapIdentityConfigurationInvalidReason,
			"SPIRE execPluginPath must be set in spec.bootstrapIdentity.spire.execPluginPath or --spire-exec-plugin-path",
		)
	}
	if c.Config.SpireClassName == "" {
		return ctrl.Result{}, c.setCondition(
			ctx,
			machine,
			metav1.ConditionFalse,
			BootstrapIdentityConfigurationInvalidReason,
			"SPIRE className must be configured with --spire-class-name",
		)
	}

	if err := ensureMachineFinalizer(ctx, c.Client, machine, spireNicoTPMBootstrapIdentityFinalizer); err != nil {
		return ctrl.Result{}, err
	}

	bootstrapSpiffeID := spireBootstrapID(trustDomain, machine.UID)
	if err := c.publishBootstrapIdentity(ctx, machine, bootstrapSpiffeID, parentIDResolution.parentID, spireCfg); err != nil {
		conditionErr := c.setCondition(ctx, machine, metav1.ConditionFalse, BootstrapIdentityFailedReason, err.Error())
		return ctrl.Result{}, errors.Join(err, conditionErr)
	}

	return ctrl.Result{}, c.setCondition(
		ctx,
		machine,
		metav1.ConditionTrue,
		BootstrapIdentityResolvedReason,
		fmt.Sprintf("Published bootstrap identity %s", bootstrapSpiffeID),
	)
}

func (c *SpireNicoTPMBootstrapIdentityController) setCondition(
	ctx context.Context,
	machine *clusterv1.Machine,
	status metav1.ConditionStatus,
	reason string,
	message string,
) error {
	return setBootstrapIdentityResolvedCondition(ctx, c.Client, machine, status, reason, message, FieldManagerSpireNicoTPMBootstrapIdentity)
}

func (c *SpireNicoTPMBootstrapIdentityController) nvkeConfigForMachine(ctx context.Context, machine *clusterv1.Machine) (*bootstrapv1alpha1.NVKEConfig, bool, error) {
	if !isNVKEConfigRef(machine.Spec.Bootstrap.ConfigRef) {
		return nil, false, nil
	}

	nvkeConfig := &bootstrapv1alpha1.NVKEConfig{}
	key := client.ObjectKey{Namespace: machine.Namespace, Name: machine.Spec.Bootstrap.ConfigRef.Name}
	if err := c.Client.Get(ctx, key, nvkeConfig); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("getting NVKEConfig %s/%s: %w", key.Namespace, key.Name, err)
	}

	bi := nvkeConfig.Spec.BootstrapIdentity
	selected := bi.Type == bootstrapv1alpha1.BootstrapIdentityTypeSPIRE &&
		bi.SPIRE != nil &&
		bi.SPIRE.NodeAttestor != nil &&
		bi.SPIRE.NodeAttestor.Type == bootstrapv1alpha1.SPIRENodeAttestorTypeTPM
	return nvkeConfig, selected, nil
}

type spireAgentParentIDResolution struct {
	parentID string
	reason   string
	message  string
}

func (c *SpireNicoTPMBootstrapIdentityController) resolveSpireAgentParentID(ctx context.Context, machine *clusterv1.Machine, trustDomain string) (spireAgentParentIDResolution, error) {
	if !isNicoMachineRef(machine.Spec.InfrastructureRef) {
		return spireAgentParentIDResolution{
			reason:  BootstrapIdentityInfrastructureInvalidReason,
			message: "Machine infrastructure ref is not a NicoMachine",
		}, nil
	}

	nicoMachine := &nicov1.NicoMachine{}
	nicoKey := client.ObjectKey{Namespace: machine.Namespace, Name: machine.Spec.InfrastructureRef.Name}
	if err := c.Client.Get(ctx, nicoKey, nicoMachine); err != nil {
		if apierrors.IsNotFound(err) {
			return spireAgentParentIDResolution{
				reason:  BootstrapIdentityWaitingForInfrastructureReason,
				message: fmt.Sprintf("Waiting for referenced NicoMachine %s", nicoKey.Name),
			}, nil
		}
		return spireAgentParentIDResolution{}, fmt.Errorf("getting nico machine %s/%s: %w", nicoKey.Namespace, nicoKey.Name, err)
	}

	if !isControlledByMachine(nicoMachine, machine) {
		return spireAgentParentIDResolution{
			reason:  BootstrapIdentityInfrastructureInvalidReason,
			message: fmt.Sprintf("Referenced NicoMachine %s is not controlled by Machine %s", nicoMachine.Name, machine.Name),
		}, nil
	}

	if nicoMachine.Status.TpmEkPubHash == "" {
		return spireAgentParentIDResolution{
			reason:  BootstrapIdentityWaitingForIdentityDataReason,
			message: fmt.Sprintf("Waiting for NICo TPM EK public hash on NicoMachine %s", nicoMachine.Name),
		}, nil
	}

	return spireAgentParentIDResolution{
		parentID: spireTPMAgentParentID(trustDomain, nicoMachine.Status.TpmEkPubHash),
	}, nil
}

func (c *SpireNicoTPMBootstrapIdentityController) publishBootstrapIdentity(
	ctx context.Context,
	machine *clusterv1.Machine,
	bootstrapSpiffeID string,
	parentID string,
	spireCfg identity.SPIREConfig,
) error {
	if err := applyClusterStaticEntry(
		ctx,
		c.Client,
		machine,
		c.Config.SpireClassName,
		bootstrapSpiffeID,
		parentID,
		spireCfg,
		FieldManagerSpireNicoTPMBootstrapIdentity,
	); err != nil {
		return err
	}

	return applyBootstrapIdentityAnnotation(
		ctx,
		c.Client,
		machine,
		bootstrapSpiffeID,
		FieldManagerSpireNicoTPMBootstrapIdentity,
	)
}

func (c *SpireNicoTPMBootstrapIdentityController) cleanupBootstrapIdentity(ctx context.Context, machine *clusterv1.Machine, trustDomain string) error {
	currentIdentity := bootstrapIdentityAnnotationValue(machine.GetAnnotations())
	hasFinalizer := controllerutil.ContainsFinalizer(machine, spireNicoTPMBootstrapIdentityFinalizer)

	ownsIdentity := false
	if currentIdentity != "" {
		if trustDomain != "" && currentIdentity == spireBootstrapID(trustDomain, machine.UID) {
			ownsIdentity = true
		} else if hasFinalizer && isSpireBootstrapIDForMachine(currentIdentity, machine.UID) {
			ownsIdentity = true
		}
	}

	if !ownsIdentity && !hasFinalizer {
		return nil
	}

	if err := deleteClusterStaticEntry(ctx, c.Client, machine); err != nil {
		return err
	}

	if err := removeBootstrapIdentityAndFinalizer(ctx, c.Client, machine, ownsIdentity, spireNicoTPMBootstrapIdentityFinalizer); err != nil {
		return err
	}

	c.Logger.Info(
		"Removed SPIRE NICo TPM bootstrap identity state",
		"machineNamespace", machine.Namespace,
		"machineName", machine.Name,
		"clusterStaticEntry", clusterStaticEntryName(machine.UID),
	)
	return nil
}

func isNicoMachineRef(ref clusterv1.ContractVersionedObjectReference) bool {
	return ref.IsDefined() && ref.GroupKind() == nicov1.GroupVersion.WithKind("NicoMachine").GroupKind()
}

func applyClusterStaticEntry(
	ctx context.Context,
	k8sClient client.Client,
	machine *clusterv1.Machine,
	spireClassName string,
	bootstrapSpiffeID string,
	parentID string,
	spireCfg identity.SPIREConfig,
	fieldOwner string,
) error {
	cse := &spirev1alpha1.ClusterStaticEntry{
		TypeMeta: metav1.TypeMeta{
			APIVersion: spirev1alpha1.SchemeGroupVersion.String(),
			Kind:       "ClusterStaticEntry",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: clusterStaticEntryName(machine.UID),
			Labels: map[string]string{
				ManagedByLabel: fieldOwner,
			},
		},
		Spec: spirev1alpha1.ClusterStaticEntrySpec{
			ClassName: spireClassName,
			ParentID:  parentID,
			Selectors: spireWorkloadSelectors(spireCfg.ExecPluginPath),
			SPIFFEID:  bootstrapSpiffeID,
			Hint:      spireCfg.JWTHint,
		},
	}

	if err := k8sClient.Patch(
		ctx,
		cse,
		client.Apply,
		client.FieldOwner(fieldOwner),
		client.ForceOwnership,
	); err != nil {
		return fmt.Errorf("applying cluster static entry %s: %w", cse.Name, err)
	}
	return nil
}

func deleteClusterStaticEntry(ctx context.Context, k8sClient client.Client, machine *clusterv1.Machine) error {
	cse := &spirev1alpha1.ClusterStaticEntry{}
	cse.SetName(clusterStaticEntryName(machine.UID))

	if err := k8sClient.Delete(ctx, cse); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting cluster static entry %s: %w", cse.GetName(), err)
	}
	return nil
}

func resolveSpireTrustDomain(ctx context.Context, cfg identity.SPIREConfig, trustBundleProvider identity.TrustBundleProvider) (string, error) {
	if cfg.TrustDomain != "" {
		return cfg.TrustDomain, nil
	}
	if trustBundleProvider != nil {
		td, _, err := trustBundleProvider.GetTrustBundle(ctx, "")
		if err != nil {
			return "", fmt.Errorf("resolving SPIRE trust domain: %w", err)
		}
		if td != "" {
			return td, nil
		}
	}
	return "", errors.New("SPIRE trustDomain must be set in spec.bootstrapIdentity.spire.trustDomain or --spire-trust-domain")
}

func spireBootstrapID(trustDomain string, machineUID types.UID) string {
	return fmt.Sprintf("spiffe://%s%s%s", trustDomain, bootstrapSpiffeIDPathPrefix, machineUID)
}

func isSpireBootstrapIDForMachine(spiffeID string, machineUID types.UID) bool {
	return strings.HasPrefix(spiffeID, "spiffe://") &&
		strings.HasSuffix(spiffeID, bootstrapSpiffeIDPathPrefix+string(machineUID))
}

func spireTPMAgentParentID(trustDomain, tpmEkPubHash string) string {
	return fmt.Sprintf("spiffe://%s%s%s", trustDomain, tpmSpireAgentPath, tpmEkPubHash)
}

func clusterStaticEntryName(machineUID types.UID) string {
	return "bootstrap-" + string(machineUID)
}

func spireWorkloadSelectors(execPluginPath string) []string {
	return []string{"unix:path:" + execPluginPath}
}

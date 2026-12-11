// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	nvkeDomain = "nvke.nvidia.com"

	// MachineBootstrapIdentityAnnotation carries the resolved Kubernetes bootstrap username for a Machine.
	MachineBootstrapIdentityAnnotation = nvkeDomain + "/bootstrap-identity"

	// ManagedByLabel marks resources owned by a specific NVKE controller.
	ManagedByLabel = nvkeDomain + "/managed-by"

	// FieldManagerSpireNicoTPMBootstrapIdentity identifies the SPIRE NICo TPM bootstrap identity resolver.
	FieldManagerSpireNicoTPMBootstrapIdentity = "spire-nico-tpm-bootstrap-identity-controller"

	// BootstrapIdentityResolvedCondition reports whether the Machine's expected bootstrap username has been resolved.
	BootstrapIdentityResolvedCondition = nvkeDomain + "/BootstrapIdentityResolved"

	// BootstrapIdentityResolvedReason means the Machine bootstrap identity annotation was published.
	BootstrapIdentityResolvedReason = "BootstrapIdentityResolved"
	// BootstrapIdentityFailedReason means an operational failure prevented the bootstrap identity from being resolved or published.
	BootstrapIdentityFailedReason = "BootstrapIdentityFailed"
	// BootstrapIdentityInfrastructureInvalidReason means the Machine infrastructure is incompatible with the selected resolver.
	BootstrapIdentityInfrastructureInvalidReason = "InfrastructureInvalid"
	// BootstrapIdentityWaitingForInfrastructureReason means the controller is waiting for the Machine infrastructure resource.
	BootstrapIdentityWaitingForInfrastructureReason = "WaitingForInfrastructure"
	// BootstrapIdentityWaitingForIdentityDataReason means the controller is waiting for identity data from the infrastructure provider.
	BootstrapIdentityWaitingForIdentityDataReason = "WaitingForIdentityData"
	// BootstrapIdentityConfigurationInvalidReason means the selected resolver configuration is invalid.
	BootstrapIdentityConfigurationInvalidReason = "ConfigurationInvalid"
)

func bootstrapIdentityAnnotationValue(annotations map[string]string) string {
	return annotations[MachineBootstrapIdentityAnnotation]
}

func hasBootstrapIdentityAnnotation(annotations map[string]string) bool {
	_, ok := annotations[MachineBootstrapIdentityAnnotation]
	return ok
}

func ensureMachineFinalizer(ctx context.Context, k8sClient client.Client, machine *clusterv1.Machine, finalizer string) error {
	if controllerutil.ContainsFinalizer(machine, finalizer) {
		return nil
	}

	patchBase := machine.DeepCopy()
	controllerutil.AddFinalizer(machine, finalizer)
	patch := client.MergeFromWithOptions(patchBase, client.MergeFromWithOptimisticLock{})
	if err := k8sClient.Patch(ctx, machine, patch); err != nil {
		return fmt.Errorf("adding finalizer %s to Machine: %w", finalizer, err)
	}
	return nil
}

func applyBootstrapIdentityAnnotation(
	ctx context.Context,
	k8sClient client.Client,
	machine *clusterv1.Machine,
	bootstrapIdentity string,
	fieldOwner string,
) error {
	applyMachine := &clusterv1.Machine{
		TypeMeta: metav1.TypeMeta{
			APIVersion: clusterv1.GroupVersion.String(),
			Kind:       "Machine",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      machine.Name,
			Namespace: machine.Namespace,
			Annotations: map[string]string{
				MachineBootstrapIdentityAnnotation: bootstrapIdentity,
			},
		},
	}

	if err := k8sClient.Patch(
		ctx,
		applyMachine,
		client.Apply,
		client.FieldOwner(fieldOwner),
		client.ForceOwnership,
	); err != nil {
		return fmt.Errorf("applying machine bootstrap identity annotation: %w", err)
	}
	return nil
}

func removeBootstrapIdentityAndFinalizer(
	ctx context.Context,
	k8sClient client.Client,
	machine *clusterv1.Machine,
	removeIdentity bool,
	finalizer string,
) error {
	patchMachine := machine.DeepCopy()
	controllerutil.RemoveFinalizer(patchMachine, finalizer)

	if removeIdentity {
		annotations := patchMachine.GetAnnotations()
		delete(annotations, MachineBootstrapIdentityAnnotation)
		patchMachine.SetAnnotations(annotations)
	}

	patch := client.MergeFromWithOptions(machine, client.MergeFromWithOptimisticLock{})
	if err := k8sClient.Patch(ctx, patchMachine, patch); err != nil {
		return fmt.Errorf("removing machine bootstrap identity state: %w", err)
	}
	return nil
}

func setBootstrapIdentityResolvedCondition(
	ctx context.Context,
	k8sClient client.Client,
	machine *clusterv1.Machine,
	status metav1.ConditionStatus,
	reason string,
	message string,
	fieldOwner string,
) error {
	conditions := []metav1.Condition{}
	if current := meta.FindStatusCondition(machine.Status.Conditions, BootstrapIdentityResolvedCondition); current != nil {
		conditions = append(conditions, *current)
	}

	if !meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               BootstrapIdentityResolvedCondition,
		Status:             status,
		ObservedGeneration: machine.Generation,
		Reason:             reason,
		Message:            message,
	}) {
		return nil
	}

	applyMachine := &clusterv1.Machine{
		TypeMeta: metav1.TypeMeta{
			APIVersion: clusterv1.GroupVersion.String(),
			Kind:       "Machine",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      machine.Name,
			Namespace: machine.Namespace,
		},
		Status: clusterv1.MachineStatus{
			Conditions: conditions,
		},
	}

	if err := k8sClient.Status().Patch(
		ctx,
		applyMachine,
		client.Apply,
		client.FieldOwner(fieldOwner),
		client.ForceOwnership,
	); err != nil {
		return fmt.Errorf("patching Machine %s condition: %w", BootstrapIdentityResolvedCondition, err)
	}

	return nil
}

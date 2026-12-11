// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	bootstrapv1alpha1 "github.com/dsx-ai-factory/nvke/bootstrap/api/v1alpha1"
)

// CRDInstalled reports whether the management cluster serves the given GroupVersion and Kind.
func CRDInstalled(mapper meta.RESTMapper, gv schema.GroupVersion, kind string) (bool, error) {
	gk := schema.GroupKind{Group: gv.Group, Kind: kind}

	switch _, err := mapper.RESTMapping(gk, gv.Version); {
	case err == nil:
		return true, nil
	case meta.IsNoMatchError(err):
		return false, nil
	default:
		return false, fmt.Errorf("looking up %s: %w", gk, err)
	}
}

func isNVKEConfigRef(ref clusterv1.ContractVersionedObjectReference) bool {
	return ref.IsDefined() && ref.GroupKind() == bootstrapv1alpha1.GroupVersion.WithKind("NVKEConfig").GroupKind()
}

func isMachineOwnerRef(ref metav1.OwnerReference) bool {
	if ref.Kind != "Machine" || ref.Name == "" {
		return false
	}
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	return err == nil && gv.Group == clusterv1.GroupVersion.Group && gv.Version != ""
}

func isControlledByMachine(obj client.Object, machine *clusterv1.Machine) bool {
	owner := metav1.GetControllerOf(obj)
	return owner != nil && owner.UID == machine.UID && owner.Name == machine.Name && isMachineOwnerRef(*owner)
}

func getOwningMachine(ctx context.Context, reader client.Reader, obj client.Object) (*clusterv1.Machine, error) {
	for _, ref := range obj.GetOwnerReferences() {
		if !isMachineOwnerRef(ref) {
			continue
		}
		machine := &clusterv1.Machine{}
		if err := reader.Get(ctx, types.NamespacedName{Namespace: obj.GetNamespace(), Name: ref.Name}, machine); err != nil {
			return nil, err
		}
		return machine, nil
	}
	return nil, nil
}

func machineRequestForControllerOwner(obj client.Object) []reconcile.Request {
	owner := metav1.GetControllerOf(obj)
	if owner == nil || !isMachineOwnerRef(*owner) {
		return nil
	}
	return []reconcile.Request{{NamespacedName: client.ObjectKey{
		Namespace: obj.GetNamespace(),
		Name:      owner.Name,
	}}}
}

/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package pods

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	provreqv1 "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"
	"k8s.io/autoscaler/cluster-autoscaler/provisioningrequest/provreqwrapper"
	resourcelisters "k8s.io/client-go/listers/resource/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
)

func TestSimulationWorkloadBuilderForProvisioningRequestMaterializesEveryPod(t *testing.T) {
	claimTemplate := &resourcev1.ResourceClaimTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-template", Namespace: "test-ns"},
	}
	podTemplate := &corev1.PodTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-template", Namespace: "test-ns"},
		Template: corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{
				ResourceClaims: []corev1.PodResourceClaim{
					{Name: "gpu", ResourceClaimTemplateName: ptr.To(claimTemplate.Name)},
				},
			},
		},
	}
	pr := &provreqv1.ProvisioningRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "test-pr", Namespace: "test-ns", UID: types.UID("pr-uid")},
		Spec: provreqv1.ProvisioningRequestSpec{
			ProvisioningClassName: "test-class",
			PodSets: []provreqv1.PodSet{
				{Count: 3, PodTemplateRef: provreqv1.Reference{Name: podTemplate.Name}},
			},
		},
	}
	builder := NewSimulationWorkloadBuilder(newResourceClaimTemplateLister(t, claimTemplate))
	wrapped := provreqwrapper.NewProvisioningRequest(pr, []*corev1.PodTemplate{podTemplate})

	workload, err := builder.ForProvisioningRequest(wrapped)
	require.NoError(t, err)
	require.Len(t, workload.Pods, 3)
	require.Len(t, workload.Claims, 3)

	claimNames := make(map[string]struct{})
	for i := range workload.Pods {
		pod := workload.Pods[i]
		claim := workload.Claims[i]
		require.Len(t, pod.Status.ResourceClaimStatuses, 1)
		assert.Equal(t, claim.Name, ptr.Deref(pod.Status.ResourceClaimStatuses[0].ResourceClaimName, ""))
		claimNames[claim.Name] = struct{}{}
	}
	assert.Len(t, claimNames, 3)
	replayed, err := builder.ForProvisioningRequest(wrapped)
	require.NoError(t, err)
	assert.Equal(t, workload, replayed)
}

func TestSimulationWorkloadBuilderForPodsMaterializesWithoutMutatingSources(t *testing.T) {
	claimTemplate := &resourcev1.ResourceClaimTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-template", Namespace: "test-ns"},
		Spec: resourcev1.ResourceClaimTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{
				Labels:      map[string]string{"template-label": "original"},
				Annotations: map[string]string{"template-annotation": "original"},
			},
			Spec: resourcev1.ResourceClaimSpec{
				Devices: resourcev1.DeviceClaim{
					Requests: []resourcev1.DeviceRequest{
						{Name: "device", Exactly: &resourcev1.ExactDeviceRequest{DeviceClassName: "gpu.example.com"}},
					},
				},
			},
		},
	}
	networkTemplate := &resourcev1.ResourceClaimTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "network-template", Namespace: "test-ns"},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      strings.Repeat("a", 245),
			Namespace: "test-ns",
			UID:       types.UID("pod-uid"),
		},
		Spec: corev1.PodSpec{
			ResourceClaims: []corev1.PodResourceClaim{
				{Name: "gpu", ResourceClaimTemplateName: ptr.To(claimTemplate.Name)},
				{Name: "shared", ResourceClaimName: ptr.To("shared-claim")},
				{Name: "network", ResourceClaimTemplateName: ptr.To(networkTemplate.Name)},
			},
		},
		Status: corev1.PodStatus{
			ResourceClaimStatuses: []corev1.PodResourceClaimStatus{
				{Name: "unrelated", ResourceClaimName: ptr.To("unrelated-claim")},
				{Name: "shared", ResourceClaimName: ptr.To("shared-claim")},
			},
		},
	}
	builder := NewSimulationWorkloadBuilder(newResourceClaimTemplateLister(t, claimTemplate, networkTemplate))

	workload, err := builder.ForPods([]*corev1.Pod{pod})
	require.NoError(t, err)
	require.Len(t, workload.Pods, 1)
	require.Len(t, workload.Claims, 2)
	materializedPod := workload.Pods[0]
	claim := workload.Claims[0]
	networkClaim := workload.Claims[1]

	assert.NotSame(t, pod, materializedPod)
	assert.Equal(t, pod.Spec.ResourceClaims, materializedPod.Spec.ResourceClaims)
	require.Len(t, materializedPod.Status.ResourceClaimStatuses, 4)
	assert.Equal(t, pod.Status.ResourceClaimStatuses, materializedPod.Status.ResourceClaimStatuses[:2])
	assert.Equal(t, claim.Name, ptr.Deref(materializedPod.Status.ResourceClaimStatuses[2].ResourceClaimName, ""))
	assert.Equal(t, networkClaim.Name, ptr.Deref(materializedPod.Status.ResourceClaimStatuses[3].ResourceClaimName, ""))
	assert.Equal(t, "network", networkClaim.Annotations[resourcev1.PodResourceClaimAnnotation])
	assert.LessOrEqual(t, len(claim.Name), maxSimulationResourceClaimNameLength)
	assert.Empty(t, validation.IsDNS1123Subdomain(claim.Name))
	assert.Regexp(t, `-[0-9a-f]{16}$`, claim.Name)
	assert.Equal(t, types.UID(claim.Namespace+"/"+claim.Name), claim.UID)
	assert.Equal(t, "original", claim.Labels["template-label"])
	assert.Equal(t, "original", claim.Annotations["template-annotation"])
	assert.Equal(t, "gpu", claim.Annotations[resourcev1.PodResourceClaimAnnotation])
	assert.Equal(t, claimTemplate.Spec.Spec, claim.Spec)
	require.Len(t, claim.OwnerReferences, 1)
	assert.Equal(t, metav1.OwnerReference{
		APIVersion: "v1",
		Kind:       "Pod",
		Name:       pod.Name,
		UID:        pod.UID,
		Controller: ptr.To(true),
	}, claim.OwnerReferences[0])

	repeated, err := builder.ForPods(workload.Pods)
	require.NoError(t, err)
	assert.Equal(t, workload, repeated)

	assert.Len(t, pod.Status.ResourceClaimStatuses, 2, "source Pod was mutated")
	assert.NotContains(t, claimTemplate.Spec.Annotations, resourcev1.PodResourceClaimAnnotation, "cached template was mutated")
	workload.Claims[0].Labels["template-label"] = "changed"
	workload.Claims[0].Annotations["template-annotation"] = "changed"
	workload.Claims[0].Spec.Devices.Requests[0].Name = "changed"
	assert.Equal(t, "original", claimTemplate.Spec.Labels["template-label"])
	assert.Equal(t, "original", claimTemplate.Spec.Annotations["template-annotation"])
	assert.Equal(t, "device", claimTemplate.Spec.Spec.Devices.Requests[0].Name)
}

func TestSimulationWorkloadBuilderForPodsReturnsMaterializationErrors(t *testing.T) {
	claimTemplate := &resourcev1.ResourceClaimTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-template", Namespace: "test-ns"},
	}
	validPod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "test-ns", UID: types.UID("pod-uid")},
			Spec: corev1.PodSpec{
				ResourceClaims: []corev1.PodResourceClaim{
					{Name: "gpu", ResourceClaimTemplateName: ptr.To(claimTemplate.Name)},
				},
			},
		}
	}

	tests := []struct {
		name    string
		builder *SimulationWorkloadBuilder
		pod     *corev1.Pod
		wantErr string
	}{
		{
			name:    "empty logical name",
			builder: NewSimulationWorkloadBuilder(newResourceClaimTemplateLister(t, claimTemplate)),
			pod: func() *corev1.Pod {
				pod := validPod()
				pod.Spec.ResourceClaims[0].Name = ""
				return pod
			}(),
			wantErr: "empty logical name",
		},
		{
			name:    "missing template",
			builder: NewSimulationWorkloadBuilder(newResourceClaimTemplateLister(t)),
			pod:     validPod(),
			wantErr: "could not get ResourceClaimTemplate test-ns/gpu-template",
		},
		{
			name:    "lister not configured",
			builder: NewSimulationWorkloadBuilder(nil),
			pod:     validPod(),
			wantErr: "no ResourceClaimTemplate lister is configured",
		},
		{
			name:    "empty template name",
			builder: NewSimulationWorkloadBuilder(newResourceClaimTemplateLister(t, claimTemplate)),
			pod: func() *corev1.Pod {
				pod := validPod()
				pod.Spec.ResourceClaims[0].ResourceClaimTemplateName = ptr.To("")
				return pod
			}(),
			wantErr: "empty resourceClaimTemplateName",
		},
		{
			name:    "empty direct claim name",
			builder: NewSimulationWorkloadBuilder(nil),
			pod: func() *corev1.Pod {
				pod := validPod()
				pod.Spec.ResourceClaims[0].ResourceClaimTemplateName = nil
				pod.Spec.ResourceClaims[0].ResourceClaimName = ptr.To("")
				return pod
			}(),
			wantErr: "empty resourceClaimName",
		},
		{
			name:    "duplicate logical name",
			builder: NewSimulationWorkloadBuilder(newResourceClaimTemplateLister(t, claimTemplate)),
			pod: func() *corev1.Pod {
				pod := validPod()
				pod.Spec.ResourceClaims = append(pod.Spec.ResourceClaims, pod.Spec.ResourceClaims[0])
				return pod
			}(),
			wantErr: "duplicate logical resource claim",
		},
		{
			name:    "no claim source",
			builder: NewSimulationWorkloadBuilder(nil),
			pod: func() *corev1.Pod {
				pod := validPod()
				pod.Spec.ResourceClaims[0].ResourceClaimTemplateName = nil
				return pod
			}(),
			wantErr: "has no resource claim source",
		},
		{
			name:    "both claim sources",
			builder: NewSimulationWorkloadBuilder(newResourceClaimTemplateLister(t, claimTemplate)),
			pod: func() *corev1.Pod {
				pod := validPod()
				pod.Spec.ResourceClaims[0].ResourceClaimName = ptr.To("direct-claim")
				return pod
			}(),
			wantErr: "sets both resourceClaimName and resourceClaimTemplateName",
		},
		{
			name:    "missing pod identity",
			builder: NewSimulationWorkloadBuilder(newResourceClaimTemplateLister(t, claimTemplate)),
			pod: func() *corev1.Pod {
				pod := validPod()
				pod.UID = ""
				return pod
			}(),
			wantErr: "must have namespace, name, and UID",
		},
		{
			name:    "conflicting existing status",
			builder: NewSimulationWorkloadBuilder(newResourceClaimTemplateLister(t, claimTemplate)),
			pod: func() *corev1.Pod {
				pod := validPod()
				pod.Status.ResourceClaimStatuses = []corev1.PodResourceClaimStatus{
					{Name: "gpu", ResourceClaimName: ptr.To("different-claim")},
				}
				return pod
			}(),
			wantErr: "conflicting status mapping",
		},
		{
			name:    "duplicate existing status",
			builder: NewSimulationWorkloadBuilder(newResourceClaimTemplateLister(t, claimTemplate)),
			pod: func() *corev1.Pod {
				pod := validPod()
				claimName := simulationResourceClaimName(pod, "gpu")
				pod.Status.ResourceClaimStatuses = []corev1.PodResourceClaimStatus{
					{Name: "gpu", ResourceClaimName: ptr.To(claimName)},
					{Name: "gpu", ResourceClaimName: ptr.To(claimName)},
				}
				return pod
			}(),
			wantErr: "conflicting status mapping",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := test.builder.ForPods([]*corev1.Pod{test.pod})
			require.Error(t, err)
			assert.Contains(t, err.Error(), test.wantErr)
		})
	}
}

func TestSimulationWorkloadBuilderForPodsPassesDirectClaimsThroughWithoutTemplateLister(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "test-ns", UID: types.UID("pod-uid")},
		Spec: corev1.PodSpec{
			ResourceClaims: []corev1.PodResourceClaim{
				{Name: "shared", ResourceClaimName: ptr.To("shared-claim")},
			},
		},
	}

	workload, err := NewSimulationWorkloadBuilder(nil).ForPods([]*corev1.Pod{pod})

	require.NoError(t, err)
	assert.Empty(t, workload.Claims)
	require.Len(t, workload.Pods, 1)
	assert.Equal(t, pod.Spec.ResourceClaims, workload.Pods[0].Spec.ResourceClaims)
	assert.Empty(t, workload.Pods[0].Status.ResourceClaimStatuses)
}

func TestSimulationWorkloadBuilderForPodsRejectsClaimNameCollision(t *testing.T) {
	claimTemplate := &resourcev1.ResourceClaimTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-template", Namespace: "test-ns"},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "test-ns", UID: types.UID("pod-uid")},
		Spec: corev1.PodSpec{
			ResourceClaims: []corev1.PodResourceClaim{
				{Name: "gpu", ResourceClaimTemplateName: ptr.To(claimTemplate.Name)},
			},
		},
	}
	builder := NewSimulationWorkloadBuilder(newResourceClaimTemplateLister(t, claimTemplate))

	_, err := builder.ForPods([]*corev1.Pod{pod, pod.DeepCopy()})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "generates duplicate ResourceClaim")
}

func TestSimulationResourceClaimNameTruncatesBothNameParts(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      strings.Repeat("a", 50),
			Namespace: "test-ns",
			UID:       types.UID("pod-uid"),
		},
	}

	name := simulationResourceClaimName(pod, strings.Repeat("b", 20))
	prefix := name[:len(name)-simulationResourceClaimHashLength-1]

	assert.LessOrEqual(t, len(name), maxSimulationResourceClaimNameLength)
	assert.Empty(t, validation.IsDNS1123Subdomain(name))
	assert.Contains(t, prefix, "-b", "truncation dropped the logical claim name")
}

func newResourceClaimTemplateLister(t *testing.T, templates ...*resourcev1.ResourceClaimTemplate) resourcelisters.ResourceClaimTemplateLister {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	for _, template := range templates {
		require.NoError(t, indexer.Add(template))
	}
	return resourcelisters.NewResourceClaimTemplateLister(indexer)
}

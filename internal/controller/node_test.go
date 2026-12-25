package controller

import (
	"context"
	"testing"

	finv1 "github.com/cybozu-go/fin/api/v1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func Test_lookupNode(t *testing.T) {
	tests := []struct {
		name       string
		nodeName   string
		wantUID    types.UID
		wantExists bool
	}{
		{name: "the node exists", nodeName: node0Name, wantUID: node0UID, wantExists: true},
		{name: "the node does not exist", nodeName: "no-such-node"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := testScheme(t)
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(
				&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node0Name, UID: node0UID}},
			).Build()

			uid, exists, err := lookupNode(context.Background(), c, tt.nodeName)
			require.NoError(t, err)
			require.Equal(t, tt.wantExists, exists)
			require.Equal(t, tt.wantUID, uid)
		})
	}
}

func Test_lookupNodeConfirmingAbsence(t *testing.T) {
	node0 := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node0Name, UID: node0UID}}

	tests := []struct {
		name       string
		inAPI      bool
		wantUID    types.UID
		wantExists bool
	}{
		{
			name:       "a node the cache has not caught up with",
			inAPI:      true,
			wantUID:    node0UID,
			wantExists: true,
		},
		{name: "a node that is gone"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := testScheme(t)
			cache := fake.NewClientBuilder().WithScheme(s).Build()
			apiBuilder := fake.NewClientBuilder().WithScheme(s)
			if tt.inAPI {
				apiBuilder = apiBuilder.WithObjects(node0)
			}

			uid, exists, err := lookupNodeConfirmingAbsence(context.Background(),
				cache, apiBuilder.Build(), node0Name)
			require.NoError(t, err)
			require.Equal(t, tt.wantExists, exists)
			require.Equal(t, tt.wantUID, uid)
		})
	}
}

func Test_nodeHoldsBackupData(t *testing.T) {
	tests := []struct {
		name    string
		nodeUID types.UID
		want    bool
	}{
		{
			name: "a FinBackup whose node has not been recorded yet",
			want: true,
		},
		{
			name:    "a FinBackup recorded against the node that is there now",
			nodeUID: node0UID,
			want:    true,
		},
		{
			name:    "a FinBackup recorded against a node recreated under the same name",
			nodeUID: "uid-old",
			want:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backup := &finv1.FinBackup{
				Spec:   finv1.FinBackupSpec{Node: node0Name},
				Status: finv1.FinBackupStatus{NodeUID: tt.nodeUID},
			}
			require.Equal(t, tt.want, nodeHoldsBackupData(backup, node0UID))
		})
	}
}

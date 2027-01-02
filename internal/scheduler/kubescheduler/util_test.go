/*
Copyright 2026 The Kubeflow Authors.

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

package kubescheduler

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
)

func TestGetPodGroupName(t *testing.T) {
	t.Run("short name keeps suffix", func(t *testing.T) {
		app := &v1beta2.SparkApplication{ObjectMeta: metav1.ObjectMeta{Name: "my-spark-app"}}
		assert.Equal(t, "my-spark-app-pg", getPodGroupName(app))
	})

	t.Run("exactly 60 chars keeps suffix", func(t *testing.T) {
		name := strings.Repeat("a", 60)
		app := &v1beta2.SparkApplication{ObjectMeta: metav1.ObjectMeta{Name: name}}
		assert.Equal(t, name+"-pg", getPodGroupName(app))
	})

	t.Run("61 to 63 char names stay valid DNS-1035 labels", func(t *testing.T) {
		for _, n := range []int{61, 62, 63} {
			app := &v1beta2.SparkApplication{ObjectMeta: metav1.ObjectMeta{Name: strings.Repeat("a", n)}}
			got := getPodGroupName(app)
			assert.LessOrEqual(t, len(got), validation.DNS1035LabelMaxLength, "name length %d produced %q (%d chars)", n, got, len(got))
			assert.Empty(t, validation.IsDNS1035Label(got), "name length %d produced invalid label %q", n, got)
		}
	})

	t.Run("long names with same prefix stay distinct", func(t *testing.T) {
		a := &v1beta2.SparkApplication{ObjectMeta: metav1.ObjectMeta{Name: strings.Repeat("a", 62) + "1"}}
		b := &v1beta2.SparkApplication{ObjectMeta: metav1.ObjectMeta{Name: strings.Repeat("a", 62) + "2"}}
		assert.NotEqual(t, getPodGroupName(a), getPodGroupName(b))
	})
}

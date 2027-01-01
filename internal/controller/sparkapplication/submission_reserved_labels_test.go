package sparkapplication

import (
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
)

// TestDriverConfOptionReservedLabelsWin pins the FQ95-SO-2 fix: a tenant
// must not be able to override the operator reserved driver labels
// (app-name, launched-by-spark-operator, mutated-by-spark-operator,
// submission-id, spark-role) by setting them on the SparkApplication or
// in the driver spec, because SparkConf applies later entries over
// earlier ones.
func TestDriverConfOptionReservedLabelsWin(t *testing.T) {
	app := &v1beta2.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{
			Name: "real-app",
			Labels: map[string]string{
				common.LabelSparkAppName:            "spoofed-app",
				common.LabelLaunchedBySparkOperator: "false",
				common.LabelMutatedBySparkOperator:  "false",
				common.LabelSubmissionID:            "spoofed-submission",
				common.LabelSparkRole:               "executor",
				"team":                              "spark",
			},
		},
		Status: v1beta2.SparkApplicationStatus{SubmissionID: "real-submission"},
		Spec: v1beta2.SparkApplicationSpec{
			SparkVersion: "3.5.0",
			Driver: v1beta2.DriverSpec{
				SparkPodSpec: v1beta2.SparkPodSpec{
					Labels: map[string]string{
						common.LabelSparkAppName:            "spoofed-app-2",
						common.LabelLaunchedBySparkOperator: "false",
					},
				},
			},
			Executor: v1beta2.ExecutorSpec{
				SparkPodSpec: v1beta2.SparkPodSpec{
					Labels: map[string]string{
						common.LabelSubmissionID: "spoofed-executor-submission",
						"team":                   "spark-executor",
					},
				},
			},
		},
	}

	args, err := driverConfOption(app)
	if err != nil {
		t.Fatalf("driverConfOption returned error: %v", err)
	}
	joined := strings.Join(args, "\n")

	for _, spoofed := range []string{"spoofed-app", "spoofed-app-2", "spoofed-submission"} {
		if strings.Contains(joined, spoofed) {
			t.Errorf("tenant-supplied reserved label value %q reached the argument list:\n%s", spoofed, joined)
		}
	}
	if strings.Contains(joined, common.LabelLaunchedBySparkOperator+"=false") {
		t.Errorf("tenant launched-by=false reached the argument list:\n%s", joined)
	}

	count := func(key string) int {
		n := 0
		for _, a := range args {
			if strings.Contains(a, "label."+key+"=") {
				n++
			}
		}
		return n
	}
	for key, want := range map[string]string{
		common.LabelSparkAppName:            "real-app",
		common.LabelLaunchedBySparkOperator: "true",
		common.LabelSubmissionID:            "real-submission",
	} {
		if got := count(key); got != 1 {
			t.Errorf("reserved label %s appears %d times, want exactly 1", key, got)
		}
		if !strings.Contains(joined, "label."+key+"="+want) {
			t.Errorf("operator value for %s (%s) missing from argument list:\n%s", key, want, joined)
		}
	}
	if !strings.Contains(joined, "label.team=spark") {
		t.Errorf("ordinary tenant label team=spark must still propagate:\n%s", joined)
	}

	// Executor options carry the same reserved labels and get the same filter.
	eargs, err := executorConfOption(app)
	if err != nil {
		t.Fatalf("executorConfOption returned error: %v", err)
	}
	ejoined := strings.Join(eargs, "\n")
	if strings.Contains(ejoined, "spoofed-app") || strings.Contains(ejoined, common.LabelLaunchedBySparkOperator+"=false") {
		t.Errorf("tenant-supplied reserved label reached the executor argument list:\n%s", ejoined)
	}
	// The executor spec carries its own tenant submission ID: it must be
	// filtered out of the executor-specific label loop, leaving exactly
	// one submission ID in the arguments — the operator's own value.
	if strings.Contains(ejoined, "spoofed-executor-submission") {
		t.Errorf("tenant-supplied executor submission ID reached the executor argument list:\n%s", ejoined)
	}
	ecount := 0
	for _, a := range eargs {
		if strings.Contains(a, "label."+common.LabelSubmissionID+"=") {
			ecount++
		}
	}
	if ecount != 1 {
		t.Errorf("executor submission ID appears %d times, want exactly 1:\n%s", ecount, ejoined)
	}
	if !strings.Contains(ejoined, "label."+common.LabelSubmissionID+"=real-submission") {
		t.Errorf("operator submission ID (real-submission) missing from executor argument list:\n%s", ejoined)
	}
	if !strings.Contains(ejoined, "label.team=spark-executor") {
		t.Errorf("ordinary executor label team=spark-executor must still propagate:\n%s", ejoined)
	}
}

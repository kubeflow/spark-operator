/*
Copyright The Kubeflow Authors.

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

package resourceusage

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/kubeflow/spark-operator/v2/api/v1beta2"
	"github.com/kubeflow/spark-operator/v2/pkg/common"
)

// bytesPerMiB is the divisor used to floor byte values to whole MiB, matching
// Spark's bytesConf(ByteUnit.MiB) reads of these settings.
const bytesPerMiB = int64(1) << 20

// addMiB sums two non-negative MiB values, saturating instead of wrapping.
// Overflow is unreachable because byteStringAsBytes rejects values above
// math.MaxInt64 bytes and every operand here is such a value floored to MiB;
// the guard keeps that invariant explicit.
func addMiB(a, b int64) int64 {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

// effectiveMemoryConfig holds the resolved memory configuration for a single
// pod (driver or executor) in whole MiB, matching Spark, which reads each
// memory setting as MiB (floored) and then sums the components.
type effectiveMemoryConfig struct {
	// heapMiB is the effective spark.driver.memory / spark.executor.memory in MiB.
	heapMiB int64
	// overheadMiB is the explicit memoryOverhead in MiB when overheadExplicit
	// is true, otherwise max(heapMiB*factor, minOverheadMiB) already in MiB.
	overheadMiB int64
	// overheadExplicit is true when overhead came from an explicit field or
	// sparkConf key rather than from the factor calculation.
	overheadExplicit bool
	// minOverheadMiB is the effective spark.{driver,executor}.minMemoryOverhead
	// (Spark 4+, SPARK-47208) in MiB; it only applies when overhead is implicit.
	minOverheadMiB int64
}

// totalMiB returns the pod's heap plus overhead in whole MiB.
func (e *effectiveMemoryConfig) totalMiB() int64 {
	return addMiB(e.heapMiB, e.overheadMiB)
}

// effectiveDriverConfig returns the resolved driver memory configuration.
// See effectivePodConfig for the precedence rules.
func effectiveDriverConfig(app *v1beta2.SparkApplication) (*effectiveMemoryConfig, error) {
	return effectivePodConfig(
		app,
		app.Spec.Driver.Memory,
		app.Spec.Driver.MemoryOverhead,
		common.SparkDriverMemory,
		common.SparkDriverMemoryOverhead,
		common.SparkDriverMemoryOverheadFactor,
		common.SparkDriverMinMemoryOverhead,
	)
}

// effectiveExecutorConfig returns the resolved executor memory configuration.
// See effectivePodConfig for the precedence rules.
func effectiveExecutorConfig(app *v1beta2.SparkApplication) (*effectiveMemoryConfig, error) {
	return effectivePodConfig(
		app,
		app.Spec.Executor.Memory,
		app.Spec.Executor.MemoryOverhead,
		common.SparkExecutorMemory,
		common.SparkExecutorMemoryOverhead,
		common.SparkExecutorMemoryOverheadFactor,
		common.SparkExecutorMinMemoryOverhead,
	)
}

// effectivePodConfig resolves the memory configuration for one pod role and is
// the authoritative description of the precedence rules.
//
// The rules mirror the option order in submission.go buildSparkSubmitArgs:
// memoryOverheadFactorOption(10) → sparkConfOption(12) → driverConfOption(15)
// → executorConfOption(19). Spark processes --conf flags in order and the last
// occurrence wins, so a CRD structured field overrides the sparkConf key for
// the same setting.
//
// Heap (spark.driver.memory / spark.executor.memory): CRD structured field,
// then the sparkConf key, then common.DefaultMemoryBytes (1 GiB, Spark's own
// default).
//
// Overhead (spark.driver.memoryOverhead / spark.executor.memoryOverhead): CRD
// structured field, then the sparkConf key. An explicit value is floored to
// whole MiB and used as-is; the factor and the minimum overhead do not apply.
// Without an explicit value the overhead is
// max(int64(heapMiB * factor), minOverheadMiB), where Go's float-to-int
// conversion truncates like Scala's toInt.
//
// minMemoryOverhead (spark.driver.minMemoryOverhead /
// spark.executor.minMemoryOverhead, Spark 4+, SPARK-47208): sparkConf value,
// defaulting to common.MinMemoryOverhead (384 MiB, Spark's own default). The
// minimum only applies when the overhead is not explicit. Spark versions before
// 4 ignore these keys, so honoring them over-reserves there.
//
// Overhead factor: sparkConf per-role key (spark.{driver,executor}.
// memoryOverheadFactor, Spark 3.3+), then sparkConf
// spark.kubernetes.memoryOverheadFactor, then spec.memoryOverheadFactor, then
// the language default (0.1 for JVM apps, 0.4 otherwise).
func effectivePodConfig(
	app *v1beta2.SparkApplication,
	crdMemory *string,
	crdOverhead *string,
	heapKey string,
	overheadKey string,
	perRoleFactorKey string,
	minOverheadKey string,
) (*effectiveMemoryConfig, error) {
	cfg := &effectiveMemoryConfig{}

	heapBytes, found, err := lookupMemoryBytes(crdMemory, app.Spec.SparkConf, heapKey, DefaultUnitMiB)
	if err != nil {
		return nil, err
	}
	if found {
		cfg.heapMiB = heapBytes / bytesPerMiB
	} else {
		cfg.heapMiB = common.DefaultMemoryBytes / bytesPerMiB
	}

	minBytes, found, err := lookupMemoryBytes(nil, app.Spec.SparkConf, minOverheadKey, DefaultUnitMiB)
	if err != nil {
		return nil, err
	}
	if found {
		cfg.minOverheadMiB = minBytes / bytesPerMiB
	} else {
		cfg.minOverheadMiB = common.MinMemoryOverhead / bytesPerMiB
	}

	overheadBytes, found, err := lookupMemoryBytes(crdOverhead, app.Spec.SparkConf, overheadKey, DefaultUnitMiB)
	if err != nil {
		return nil, err
	}
	if found {
		cfg.overheadMiB = overheadBytes / bytesPerMiB
		cfg.overheadExplicit = true
		return cfg, nil
	}

	factor, err := effectiveOverheadFactor(app, perRoleFactorKey)
	if err != nil {
		return nil, err
	}
	cfg.overheadMiB = int64(float64(cfg.heapMiB) * factor)
	if cfg.overheadMiB < cfg.minOverheadMiB {
		cfg.overheadMiB = cfg.minOverheadMiB
	}
	return cfg, nil
}

// lookupMemoryBytes resolves a memory setting to bytes, preferring the CRD
// structured field over the sparkConf key (see effectivePodConfig). unit is the
// unit Spark assumes for a bare number. found is false when neither source
// carries a non-empty value, so the caller can apply its default.
func lookupMemoryBytes(crd *string, conf map[string]string, key string, unit DefaultUnit) (bytes int64, found bool, err error) {
	var raw string
	switch {
	case crd != nil:
		// Pointer presence means the user set the field; treat empty as a parse error
		// (consistent with how driverConfOption / executorConfOption emits the value).
		raw = *crd
	case conf[key] != "":
		raw = conf[key]
	default:
		return 0, false, nil
	}
	b, err := byteStringAsBytes(raw, unit)
	if err != nil {
		return 0, false, fmt.Errorf("failed to parse %s=%q: %w", key, raw, err)
	}
	return b, true, nil
}

// effectiveOverheadFactor returns the memory overhead factor to use; see
// effectivePodConfig for the precedence rules. The factor must be a finite
// non-negative number; NaN, Inf and negative values return an error.
func effectiveOverheadFactor(app *v1beta2.SparkApplication, perRoleFactorKey string) (float64, error) {
	// 1. Per-role sparkConf key (highest priority, empty = absent).
	if raw := app.Spec.SparkConf[perRoleFactorKey]; strings.TrimSpace(raw) != "" {
		return parseOverheadFactor(raw, perRoleFactorKey)
	}
	// 2. Cluster-wide sparkConf key (empty = absent).
	if raw := app.Spec.SparkConf[common.SparkKubernetesMemoryOverheadFactor]; strings.TrimSpace(raw) != "" {
		return parseOverheadFactor(raw, common.SparkKubernetesMemoryOverheadFactor)
	}
	// 3. CRD structured field: when the pointer is set it is always parsed, even if
	// blank. A blank value is a parse error, not a silent fallthrough to the default
	// (consistent with how memoryOverheadFactorOption emits the value unchanged).
	if app.Spec.MemoryOverheadFactor != nil {
		return parseOverheadFactor(*app.Spec.MemoryOverheadFactor, "spec.memoryOverheadFactor")
	}
	// 4. Language defaults.
	if isJVMApp(app.Spec.Type) {
		return common.DefaultJVMMemoryOverheadFactor, nil
	}
	return common.DefaultNonJVMMemoryOverheadFactor, nil
}

// parseOverheadFactor parses and validates one candidate overhead factor value.
func parseOverheadFactor(raw, name string) (float64, error) {
	f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil {
		return 0, fmt.Errorf("failed to parse %s=%q: %w", name, raw, err)
	}
	if err := validateFactor(f, name); err != nil {
		return 0, err
	}
	return f, nil
}

// validateFactor rejects NaN, Inf, negative, and unreasonably large overhead
// factors. A factor above 1000 would make int64(heapMiB * factor) overflow
// int64 for any non-trivial heap, so we reject it with a clear error.
func validateFactor(f float64, key string) error {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return fmt.Errorf("memory overhead factor %s=%v must be a finite number", key, f)
	}
	if f < 0 {
		return fmt.Errorf("memory overhead factor %s=%v must be non-negative", key, f)
	}
	if f > 1000 {
		return fmt.Errorf("memory overhead factor %s=%v must be <= 1000", key, f)
	}
	return nil
}

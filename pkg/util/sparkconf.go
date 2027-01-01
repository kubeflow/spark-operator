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

package util

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/kubeflow/spark-operator/v2/pkg/common"
)

var shellVariableReference = regexp.MustCompile(`^\$(\{[A-Za-z_][A-Za-z0-9_]*\}|[A-Za-z_][A-Za-z0-9_]*)$`)

// ValidateS3ACredentialReferences rejects shell variable references that would reach Hadoop as literal credentials.
// allowPrefixedHadoopKeys matches whether the caller accepts spark.hadoop. prefixes in hadoopConf.
func ValidateS3ACredentialReferences(sparkConf, hadoopConf map[string]string, allowPrefixedHadoopKeys bool) error {
	for _, conf := range []struct {
		name          string
		values        map[string]string
		requirePrefix bool
		allowPrefix   bool
	}{
		{name: "sparkConf", values: sparkConf, requirePrefix: true, allowPrefix: true},
		{name: "hadoopConf", values: hadoopConf, allowPrefix: allowPrefixedHadoopKeys},
	} {
		var firstInvalid string
		for key, value := range conf.values {
			hadoopKey, prefixed := strings.CutPrefix(key, common.SparkHadoopPropertiesPrefix)
			if conf.requirePrefix && !prefixed {
				continue
			}
			if !conf.allowPrefix {
				hadoopKey = key
			}
			if isS3ACredentialKey(hadoopKey) && shellVariableReference.MatchString(strings.TrimSpace(value)) {
				if firstInvalid == "" || key < firstInvalid {
					firstInvalid = key
				}
			}
		}
		if firstInvalid != "" {
			return fmt.Errorf(
				"%s key %q uses shell variable syntax; use a Hadoop environment reference (${env.VAR}) or an S3A credentials provider",
				conf.name,
				firstInvalid,
			)
		}
	}
	return nil
}

func isS3ACredentialKey(key string) bool {
	for _, suffix := range []string{"access.key", "secret.key", "session.token"} {
		if key == "fs.s3a."+suffix {
			return true
		}
		if bucketKey, ok := strings.CutPrefix(key, "fs.s3a.bucket."); ok {
			if bucket, ok := strings.CutSuffix(bucketKey, "."+suffix); ok && bucket != "" {
				return true
			}
		}
	}
	return false
}

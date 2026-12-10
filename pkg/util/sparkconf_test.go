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
	"strings"
	"testing"
)

func TestValidateS3ACredentialReferences(t *testing.T) {
	for _, tt := range []struct {
		name                string
		conf                string
		key                 string
		value               string
		allowPrefixedHadoop bool
		rejected            bool
	}{
		{name: "SparkConf access key", conf: "sparkConf", key: "spark.hadoop.fs.s3a.access.key", value: "$ACCESS_KEY", rejected: true},
		{name: "HadoopConf bucket with dots", conf: "hadoopConf", key: "fs.s3a.bucket.data.lake.secret.key", value: "${DUMMY_SECRET}", rejected: true},
		{name: "HadoopConf bucket access key", conf: "hadoopConf", key: "fs.s3a.bucket.example.access.key", value: "$ACCESS_KEY", rejected: true},
		{name: "HadoopConf empty bucket name", conf: "hadoopConf", key: "fs.s3a.bucket..secret.key", value: "$DUMMY_SECRET"},
		{
			name: "Prefixed SparkConnect HadoopConf key", conf: "hadoopConf",
			key: "spark.hadoop.fs.s3a.session.token", value: "$TEMP_TOKEN", allowPrefixedHadoop: true, rejected: true,
		},
		{
			name: "SparkApplication already adds a prefix", conf: "hadoopConf",
			key: "spark.hadoop.fs.s3a.session.token", value: "$TEMP_TOKEN",
		},
		{name: "Block scalar", conf: "hadoopConf", key: "fs.s3a.secret.key", value: "$DUMMY_SECRET\n", rejected: true},
		{name: "Native Hadoop substitution", conf: "hadoopConf", key: "fs.s3a.secret.key", value: "${env.DUMMY_SECRET}"},
		{name: "Kubernetes substitution", conf: "hadoopConf", key: "fs.s3a.secret.key", value: "$(DUMMY_SECRET)"},
		{name: "Literal value containing dollar", conf: "hadoopConf", key: "fs.s3a.secret.key", value: "dummy$value"},
		{name: "Unrelated configuration", conf: "sparkConf", key: "spark.example.property", value: "${DUMMY_SECRET}"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var sparkConf, hadoopConf map[string]string
			if tt.conf == "sparkConf" {
				sparkConf = map[string]string{tt.key: tt.value}
			} else {
				hadoopConf = map[string]string{tt.key: tt.value}
			}
			err := ValidateS3ACredentialReferences(sparkConf, hadoopConf, tt.allowPrefixedHadoop)
			if !tt.rejected {
				if err != nil {
					t.Fatalf("unexpected validation error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.conf) || !strings.Contains(err.Error(), tt.key) {
				t.Fatalf("expected an error identifying %s key %q, got %v", tt.conf, tt.key, err)
			}
			if strings.Contains(err.Error(), strings.TrimSpace(tt.value)) {
				t.Fatalf("error contains the credential value: %v", err)
			}
		})
	}
}

// Copyright The Kubeflow Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package util

import (
	"testing"
)

func TestParseSparkBoolean(t *testing.T) {
	tests := []struct {
		input   string
		want    bool
		wantErr bool
	}{
		{input: "true", want: true},
		{input: "TRUE", want: true},
		{input: "False", want: false},
		{input: " false ", want: false},
		{input: " True\n", want: true},
		{input: "", wantErr: true},
		{input: "yes", wantErr: true},
		{input: "1", wantErr: true},
		{input: "t", wantErr: true},
	}

	for _, tc := range tests {
		got, err := ParseSparkBoolean(tc.input)
		if tc.wantErr {
			if err == nil {
				t.Errorf("ParseSparkBoolean(%q) = %v, nil; want error", tc.input, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("ParseSparkBoolean(%q) returned unexpected error: %v", tc.input, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseSparkBoolean(%q) = %v; want %v", tc.input, got, tc.want)
		}
	}
}

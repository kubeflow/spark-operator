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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("byteStringAsBytes", func() {
	DescribeTable("should parse the byte string",
		func(input string, defaultUnit DefaultUnit, expected int64) {
			actual, err := byteStringAsBytes(input, defaultUnit)
			Expect(err).NotTo(HaveOccurred())
			Expect(actual).To(Equal(expected))
		},
		// Suffixed inputs: the suffix wins regardless of defaultUnit.
		Entry("1k", "1k", DefaultUnitMiB, int64(1024)),
		Entry("1m", "1m", DefaultUnitMiB, int64(1024*1024)),
		Entry("1g", "1g", DefaultUnitMiB, int64(1024*1024*1024)),
		Entry("1t", "1t", DefaultUnitMiB, int64(1024)*1024*1024*1024),
		Entry("1p", "1p", DefaultUnitMiB, int64(1024)*1024*1024*1024*1024),
		// Two-letter suffixes.
		Entry("1kb", "1kb", DefaultUnitMiB, int64(1024)),
		Entry("1mb", "1mb", DefaultUnitMiB, int64(1024*1024)),
		Entry("1gb", "1gb", DefaultUnitMiB, int64(1024*1024*1024)),
		Entry("1tb", "1tb", DefaultUnitMiB, int64(1024)*1024*1024*1024),
		Entry("1pb", "1pb", DefaultUnitMiB, int64(1024)*1024*1024*1024*1024),
		// Uppercase suffixes are normalised before matching.
		Entry("1G", "1G", DefaultUnitMiB, int64(1024*1024*1024)),
		Entry("1GB", "1GB", DefaultUnitMiB, int64(1024*1024*1024)),
		Entry("1M", "1M", DefaultUnitMiB, int64(1024*1024)),
		// Bare numbers mean MiB for memory confs like spark.driver.memory.
		Entry("bare number means MiB", "1024", DefaultUnitMiB, int64(1024*1024*1024)),
		Entry("bare smaller number means MiB", "512", DefaultUnitMiB, int64(512*1024*1024)),
		// Bare numbers mean bytes for spark.memory.offHeap.size.
		Entry("bare number means bytes", "1024", DefaultUnitBytes, int64(1024)),
		Entry("bare smaller number means bytes", "512", DefaultUnitBytes, int64(512)),
		Entry("suffix wins over the default unit", "1m", DefaultUnitBytes, int64(1024*1024)),
		// Surrounding whitespace is ignored, as in Spark's conf parsing.
		Entry("spaces around a suffixed value", " 512m ", DefaultUnitMiB, int64(512*1024*1024)),
		Entry("tab and newline around a suffixed value", "\t2g\n", DefaultUnitMiB, int64(2)*1024*1024*1024),
		Entry("spaces around a bare MiB number", " 1024 ", DefaultUnitMiB, int64(1024*1024*1024)),
	)

	DescribeTable("should reject the invalid byte string",
		func(input string) {
			_, err := byteStringAsBytes(input, DefaultUnitMiB)
			Expect(err).To(HaveOccurred())
		},
		Entry("decimal number", "0.064"),
		Entry("decimal number with suffix", "0.064m"),
		Entry("unknown suffix", "500ub"),
		Entry("trailing text with suffix", "This breaks 600b"),
		Entry("trailing text without suffix", "This breaks 600"),
		Entry("leading text", "600gb This breaks"),
		Entry("embedded text", "This 123mb breaks"),
		Entry("empty string", ""),
		Entry("blank string", "  "),
		Entry("space between number and suffix", "1 g"),
	)

	It("should reject a suffix value that overflows int64", func() {
		_, err := byteStringAsBytes("99999999pb", DefaultUnitMiB)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("overflow"))
	})

	It("should accept the largest p-suffixed value that fits int64", func() {
		// MaxInt64/2^50 = 8191.
		result, err := byteStringAsBytes("8191p", DefaultUnitMiB)
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(int64(8191) * (1 << 50)))
	})

	It("should reject the first p-suffixed value that overflows int64", func() {
		_, err := byteStringAsBytes("8192p", DefaultUnitMiB)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("overflow"))
	})

	It("should accept the largest bare MiB number that fits int64", func() {
		// MaxInt64/(1<<20) = 8796093022207.
		result, err := byteStringAsBytes("8796093022207", DefaultUnitMiB)
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(int64(8796093022207) * (1 << 20)))
	})

	It("should reject the first bare MiB number that overflows int64", func() {
		_, err := byteStringAsBytes("8796093022208", DefaultUnitMiB)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("overflow"))
	})

	It("should accept a bare MaxInt64 number of bytes", func() {
		result, err := byteStringAsBytes("9223372036854775807", DefaultUnitBytes)
		Expect(err).NotTo(HaveOccurred())
		Expect(result).To(Equal(int64(9223372036854775807)))
	})
})

/*
 * This file is part of the KubeVirt project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * Copyright The KubeVirt Authors.
 */

package dra

import (
	"encoding/json"
	"os"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	resourcev1 "k8s.io/api/resource/v1"

	"kubevirt.io/kubevirt/pkg/dra/metadata"
)

var _ = Describe("DRA device metadata files", func() {
	const (
		pciAddress = "0000:03:00.0"
		// validEntry is a supported metadata object, written after a bad one.
		validEntry = `{"apiVersion":"metadata.resource.k8s.io/v1alpha1","kind":"DeviceMetadata","requests":[{"name":"gpu"}]}`
	)

	var basePath string

	BeforeEach(func() {
		basePath = GinkgoT().TempDir()
	})

	pciMetadata := func(requestName string) *metadata.DeviceMetadata {
		return &metadata.DeviceMetadata{
			APIVersion: metadata.APIVersionV1Alpha1,
			Kind:       "DeviceMetadata",
			Requests: []metadata.DeviceMetadataRequest{{
				Name: requestName,
				Devices: []metadata.Device{{
					Attributes: map[resourcev1.QualifiedName]resourcev1.DeviceAttribute{
						metadata.PCIBusIDAttribute: {StringValue: new(pciAddress)},
					},
				}},
			}},
		}
	}

	toJSON := func(md *metadata.DeviceMetadata) string {
		data, err := json.Marshal(md)
		Expect(err).ToNot(HaveOccurred())
		return string(data)
	}

	// writeMetadataFile writes the objects, one per line, as the metadata file
	// of driverName in dir.
	writeMetadataFile := func(dir, driverName string, objects ...string) {
		Expect(os.MkdirAll(dir, 0o755)).To(Succeed())
		var content []byte
		for _, obj := range objects {
			content = append(content, []byte(obj+"\n")...)
		}
		Expect(os.WriteFile(filepath.Join(dir, driverName+metadataFileSuffix), content, 0o600)).To(Succeed())
	}

	claimDir := func(claimName, requestName string) string {
		return filepath.Join(basePath, resourceClaimsSubdir, claimName, requestName)
	}

	It("reads a ResourceClaim's file from resourceclaims/<claim>/<request>", func() {
		md := pciMetadata("gpu")
		writeMetadataFile(claimDir("claim", "gpu"), "gpu.example.com", toJSON(md))

		read, err := readResourceClaimMetadata(basePath, "claim", "gpu")
		Expect(err).ToNot(HaveOccurred())
		Expect(read.Requests).To(Equal(md.Requests))
	})

	It("reads a template claim's file from resourceclaimtemplates/<pod claim>/<request>", func() {
		md := pciMetadata("gpu")
		md.PodClaimName = new("claim-ref")
		dir := filepath.Join(basePath, resourceClaimTemplatesSubdir, "claim-ref", "gpu")
		writeMetadataFile(dir, "gpu.example.com", toJSON(md))

		read, err := readResourceClaimTemplateMetadata(basePath, "claim-ref", "gpu")
		Expect(err).ToNot(HaveOccurred())
		Expect(read.Requests).To(Equal(md.Requests))
	})

	It("returns an error when the request has no metadata file", func() {
		_, err := readResourceClaimMetadata(basePath, "missing", "gpu")
		Expect(err).To(MatchError(ContainSubstring("failed to read metadata")))
	})

	It("rejects a request with metadata files from more than one driver", func() {
		writeMetadataFile(claimDir("claim", "gpu"), "gpu-a.example.com", toJSON(pciMetadata("gpu")))
		writeMetadataFile(claimDir("claim", "gpu"), "gpu-b.example.com", toJSON(pciMetadata("gpu")))

		_, err := readResourceClaimMetadata(basePath, "claim", "gpu")
		Expect(err).To(MatchError(ContainSubstring("only supports exactly one driver per request")))
	})

	It("skips unknown apiVersions and decodes the supported one", func() {
		md := pciMetadata("gpu")
		newer := `{"apiVersion":"metadata.resource.k8s.io/v2beta1","kind":"DeviceMetadata","newField":"ignored"}`
		writeMetadataFile(claimDir("claim", "gpu"), "gpu.example.com", newer, toJSON(md))

		read, err := readResourceClaimMetadata(basePath, "claim", "gpu")
		Expect(err).ToNot(HaveOccurred())
		Expect(read.Requests).To(Equal(md.Requests))
	})

	DescribeTable("rejects a metadata stream",
		func(expectedError string, objects []string) {
			writeMetadataFile(claimDir("claim", "gpu"), "gpu.example.com", objects...)

			_, err := readResourceClaimMetadata(basePath, "claim", "gpu")
			Expect(err).To(MatchError(ContainSubstring(expectedError)))
		},
		Entry("with only unsupported versions",
			"no compatible metadata version found in stream (unknown versions: metadata.resource.k8s.io/v99)",
			[]string{`{"apiVersion":"metadata.resource.k8s.io/v99","kind":"DeviceMetadata"}`},
		),
		Entry("that is empty", "no metadata objects", nil),
		Entry("whose apiVersion cannot be read, before a valid entry",
			"decode metadata object",
			[]string{`"not-an-object"`, validEntry},
		),
		Entry("whose supported entry does not decode, before a valid entry",
			"decode "+metadata.APIVersionV1Alpha1,
			[]string{
				`{"apiVersion":"metadata.resource.k8s.io/v1alpha1","kind":"DeviceMetadata","requests":"not-an-array"}`,
				validEntry,
			},
		),
	)
})

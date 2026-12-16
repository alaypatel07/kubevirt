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
 *
 */

package dra

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	resourcev1 "k8s.io/api/resource/v1"

	v1 "kubevirt.io/api/core/v1"
	"kubevirt.io/client-go/log"

	// TODO: Replace with k8s.io types when KEP-5304 is implemented in kubernetes
	"kubevirt.io/kubevirt/pkg/dra/metadata"
)

// IsGPUDRA returns true if the GPU is a DRA GPU
func IsGPUDRA(gpu v1.GPU) bool {
	return gpu.DeviceName == "" && gpu.ClaimRequest != nil
}

// IsHostDeviceDRA returns true if the HostDevice is a DRA HostDevice
func IsHostDeviceDRA(hd v1.HostDevice) bool {
	return hd.DeviceName == "" && hd.ClaimRequest != nil
}

// Well-known attribute keys for device identification
const (
	// pciBusIDAttribute is the standard attribute for PCI device address (passthrough GPUs)
	pciBusIDAttribute = resourcev1.QualifiedName("resource.kubernetes.io/pciBusID")
	// mdevUUIDAttribute is the attribute for mediated device UUID (vGPUs)
	// Note: This is not yet standardized under resource.kubernetes.io
	mdevUUIDAttribute = resourcev1.QualifiedName("mdevUUID")
)

// KEP-5304 defines the in-container directory layout for DRA device metadata files.
// See: kubernetes/enhancements#5304, k8s.io/dynamic-resource-allocation/api/metadata
const (
	metadataBasePath             = "/var/run/kubernetes.io/dra-device-attributes"
	resourceClaimsSubdir         = "resourceclaims"
	resourceClaimTemplatesSubdir = "resourceclaimtemplates"
	metadataFileSuffix           = "-metadata.json"
)

// MetadataReader reads the KEP-5304 device metadata of one request of a
// ResourceClaim.
type MetadataReader interface {
	// ResourceClaimMetadata returns the metadata of a directly referenced
	// ResourceClaim, by its name.
	ResourceClaimMetadata(claimName, requestName string) (*metadata.DeviceMetadata, error)
	// ResourceClaimTemplateMetadata returns the metadata of a claim created
	// from a ResourceClaimTemplate, by its pod-local claim name.
	ResourceClaimTemplateMetadata(podClaimName, requestName string) (*metadata.DeviceMetadata, error)
}

// ContainerMetadataReader reads the metadata files that the kubelet mounts
// into the container under /var/run/kubernetes.io/dra-device-attributes.
type ContainerMetadataReader struct {
	// root is prepended to the container path. It is empty except in tests,
	// which point it at a temporary directory.
	root string
}

// ResourceClaimMetadata reads
// resourceclaims/{claimName}/{requestName}/{driverName}-metadata.json.
func (r ContainerMetadataReader) ResourceClaimMetadata(claimName, requestName string) (*metadata.DeviceMetadata, error) {
	return readMetadataFromDir(filepath.Join(r.root, metadataBasePath, resourceClaimsSubdir), claimName, requestName)
}

// ResourceClaimTemplateMetadata reads
// resourceclaimtemplates/{podClaimName}/{requestName}/{driverName}-metadata.json.
func (r ContainerMetadataReader) ResourceClaimTemplateMetadata(podClaimName, requestName string) (*metadata.DeviceMetadata, error) {
	return readMetadataFromDir(filepath.Join(r.root, metadataBasePath, resourceClaimTemplatesSubdir), podClaimName, requestName)
}

// GetPCIAddressForClaim returns the PCI address for a device in the given claim and request.
// It reads the KEP-5304 metadata through reader at lookup time.
func GetPCIAddressForClaim(
	reader MetadataReader,
	resourceClaims []v1.VirtualMachineInstanceResourceClaim,
	claimRefName,
	requestName string,
) (string, error) {
	device, err := resolveDevice(reader, resourceClaims, claimRefName, requestName)
	if err != nil {
		return "", err
	}

	if attr, ok := device.Attributes[pciBusIDAttribute]; ok {
		if attr.StringValue != nil && *attr.StringValue != "" {
			return *attr.StringValue, nil
		}
	}
	return "", fmt.Errorf("pciBusID not found for claim %q request %q", claimRefName, requestName)
}

// GetMDevUUIDForClaim returns the mdev UUID for a device in the given claim and request.
// It reads the KEP-5304 metadata through reader at lookup time.
func GetMDevUUIDForClaim(
	reader MetadataReader,
	resourceClaims []v1.VirtualMachineInstanceResourceClaim,
	claimRefName,
	requestName string,
) (string, error) {
	device, err := resolveDevice(reader, resourceClaims, claimRefName, requestName)
	if err != nil {
		return "", err
	}

	if attr, ok := device.Attributes[mdevUUIDAttribute]; ok {
		if attr.StringValue != nil && *attr.StringValue != "" {
			return *attr.StringValue, nil
		}
	}
	return "", fmt.Errorf("mdevUUID not found for claim %q request %q", claimRefName, requestName)
}

// resolveDevice reads the metadata for a claim ref and request and returns the
// single device of that request.
func resolveDevice(
	reader MetadataReader,
	resourceClaims []v1.VirtualMachineInstanceResourceClaim,
	claimRefName,
	requestName string,
) (*metadata.Device, error) {
	md, err := resolveClaimMetadata(reader, resourceClaims, claimRefName, requestName)
	if err != nil {
		return nil, err
	}

	for _, req := range md.Requests {
		if req.Name == requestName {
			if len(req.Devices) == 0 {
				return nil, fmt.Errorf("request %q has no devices", requestName)
			}
			if len(req.Devices) > 1 {
				return nil, fmt.Errorf(
					"request %q has %d devices but KubeVirt only supports exactly one device per request (count > 1 is not supported)",
					requestName,
					len(req.Devices),
				)
			}
			return &req.Devices[0], nil
		}
	}
	return nil, fmt.Errorf(
		"request %q not found in metadata for claim %q (available requests: %v)",
		requestName,
		md.Name,
		metadataRequestNames(md),
	)
}

// resolveClaimMetadata reads the metadata for a claim ref + request pair.
// Direct claims are read by their ResourceClaim name, template claims by their
// pod-local claim name.
func resolveClaimMetadata(
	reader MetadataReader,
	resourceClaims []v1.VirtualMachineInstanceResourceClaim,
	claimRefName,
	requestName string,
) (*metadata.DeviceMetadata, error) {
	for _, rc := range resourceClaims {
		if rc.Name != claimRefName {
			continue
		}
		if rc.ResourceClaimName != nil && *rc.ResourceClaimName != "" {
			return reader.ResourceClaimMetadata(*rc.ResourceClaimName, requestName)
		}
		return reader.ResourceClaimTemplateMetadata(rc.Name, requestName)
	}
	return nil, fmt.Errorf("metadata not found for claim %q", claimRefName)
}

// readMetadataFromDir reads the single metadata file matching
// {basePath}/{claimName}/{requestName}/*-metadata.json.
// KubeVirt expects exactly one driver per request; multiple files indicate
// a count > 1 allocation across drivers which is not supported.
func readMetadataFromDir(basePath, claimName, requestName string) (*metadata.DeviceMetadata, error) {
	pattern := filepath.Join(basePath, claimName, requestName, "*"+metadataFileSuffix)
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return nil, fmt.Errorf("failed to glob metadata for claim %q request %q: %w", claimName, requestName, err)
	}
	if len(matches) == 0 {
		return nil, fmt.Errorf("failed to read metadata for claim %q request %q: no files matching %s", claimName, requestName, pattern)
	}
	if len(matches) > 1 {
		return nil, fmt.Errorf(
			"found %d metadata files for claim %q request %q but KubeVirt only supports exactly one driver per request",
			len(matches),
			claimName,
			requestName,
		)
	}
	log.Log.Infof("Reading DRA device metadata file %s", matches[0])
	return readMetadataFile(matches[0])
}

func metadataRequestNames(md *metadata.DeviceMetadata) []string {
	names := make([]string, 0, len(md.Requests))
	for _, req := range md.Requests {
		names = append(names, req.Name)
	}
	return names
}

// readMetadataFile reads a KEP-5304 metadata file. The file is a JSON stream
// containing the same data encoded once per API version (newest first).
// We iterate through the stream and decode the first object whose apiVersion
// we understand, skipping unknown versions so that a driver upgrade does not
// break older consumers.
func readMetadataFile(path string) (*metadata.DeviceMetadata, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("opening metadata file %q: %w", path, err)
	}
	defer f.Close()

	md, err := decodeMetadataFromStream(json.NewDecoder(f))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return md, nil
}

// decodeMetadataFromStream is a lightweight equivalent of
// devicemetadata.DecodeMetadataFromStream that iterates a JSON stream and
// returns the first object whose apiVersion is supported. Entries whose
// apiVersion is not supported by KubeVirt (e.g. a newer version written by an
// upgraded driver) are skipped silently. Any other failure is fatal.
func decodeMetadataFromStream(dec *json.Decoder) (*metadata.DeviceMetadata, error) {
	var unknownVersions []string
	for dec.More() {
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, fmt.Errorf("read object from metadata stream: %w", err)
		}

		var peek struct {
			APIVersion string `json:"apiVersion"`
		}
		if err := json.Unmarshal(raw, &peek); err != nil {
			return nil, fmt.Errorf("decode metadata object: %w", err)
		}
		if peek.APIVersion == "" {
			return nil, fmt.Errorf("decode metadata object: missing apiVersion")
		}

		if !metadata.IsSupportedAPIVersion(peek.APIVersion) {
			unknownVersions = append(unknownVersions, peek.APIVersion)
			continue
		}

		var md metadata.DeviceMetadata
		if err := json.Unmarshal(raw, &md); err != nil {
			return nil, fmt.Errorf("decode %s: %w", peek.APIVersion, err)
		}
		return &md, nil
	}
	if len(unknownVersions) == 0 {
		return nil, fmt.Errorf("no metadata objects found in stream")
	}
	return nil, fmt.Errorf("no compatible metadata version found in stream (unknown versions: %s)", strings.Join(unknownVersions, ", "))
}

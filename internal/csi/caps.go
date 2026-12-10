package csi

import (
	"fmt"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A volume holder admits a single node at a time.
var volumeAccessModes = map[csi.VolumeCapability_AccessMode_Mode]bool{
	csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER:       true,
	csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER: true,
}

// volumeFsType is the filesystem mounted on the block device.
const volumeFsType = "ext4"

// capabilityProblem checks mount access, the ext4 file system and access mode.
func capabilityProblem(c *csi.VolumeCapability) string {
	if c == nil {
		return "a volume capability is empty"
	}
	switch at := c.GetAccessType().(type) {
	case *csi.VolumeCapability_Mount:
		fs := at.Mount.GetFsType()
		if fs != "" && fs != volumeFsType {
			return fmt.Sprintf("fsType %q is not supported: volumes use %s", fs, volumeFsType)
		}
	case *csi.VolumeCapability_Block:
		return "block access is not supported: only mount access is"
	default:
		return "a volume capability must have an access type (mount)"
	}
	mode := c.GetAccessMode().GetMode()
	if !volumeAccessModes[mode] {
		if c.GetAccessMode() == nil {
			return "a volume capability must have an access mode"
		}
		return fmt.Sprintf("access mode %s is not supported", mode)
	}
	return ""
}

// checkCapabilities returns InvalidArgument naming the first capability that
// a volume of the kind does not have.
func checkCapabilities(caps []*csi.VolumeCapability) error {
	if len(caps) == 0 {
		return status.Error(codes.InvalidArgument, "volume capabilities are required")
	}
	for _, c := range caps {
		if p := capabilityProblem(c); p != "" {
			return status.Error(codes.InvalidArgument, p)
		}
	}
	return nil
}

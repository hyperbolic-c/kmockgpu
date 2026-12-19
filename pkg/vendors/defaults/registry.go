package defaults

import (
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/ascend"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/kunlun"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/metax"
	"github.com/hyperbolic-c/kmockgpu/pkg/vendors/nvidia"
)

// NewDefaultRegistry returns a Registry pre-populated with all four Phase 1A L1-A vendor plugins.
func NewDefaultRegistry() *vendors.Registry {
	reg := vendors.NewRegistry()
	reg.Register(nvidia.New())
	reg.Register(ascend.New())
	reg.Register(metax.New())
	reg.Register(kunlun.New())
	return reg
}

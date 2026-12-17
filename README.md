# kmockgpu

Unified multi-vendor GPU/NPU contract simulation framework for Kubernetes testing on CPU-only nodes.

Supports **NVIDIA GPU**, **Huawei Ascend NPU**, **MetaX GPU**, and **KunlunXin XPU** (with an extensible adapter architecture for additional accelerators), covering:

- Kubernetes scheduling & slicing (native Device Plugin, DRA, HAMi/vGPU, Volcano)
- Observability & topology discovery (DCGM, npu-exporter, metax-exporter, xpu-exporter, NFD/GFD)
- Unified fault injection & self-healing verification (`/dev/kmsg`, management libraries, device health)
- Native vendor plugins, operators, and `*-smi` CLI tooling

## Documentation

- [Architecture Design & Vendor Contract Matrix](docs/architecture.md)

# Domestic Accelerator Evidence Acquisition Checklist (Phase 0 -> Phase 2 L2 Gate)

Per `docs/architecture.md` §3.1 & §7, domestic accelerator **L1** development proceeds independently on Grade `B` Kubernetes/HAMi protocol evidence, while **L2** Thin C ABI Shims (`libdcmi.so`, `libmxsml.so`, `libxpuml.so`) and native component compatibility claims are **strictly gated** by obtaining the verified assets below.

## 1. Huawei Ascend NPU (Priority 1 for Phase 2 L2)

- [ ] **SDK Headers**: Exact `dcmi_interface_api.h` for target CANN / HDK version (e.g., CANN 8.5.0 / 9.1.0, HDK 25.5.0+).
- [ ] **Symbol & ABI Dump**: `nm -D --defined-only libdcmi.so`, `readelf -d libdcmi.so` (SONAME + NEEDED), struct `sizeof`/`offsetof` verification program output.
- [ ] **Hardware Surface Capture** (scrubbed):
  - `lspci -vvnn -d 19e5:`
  - `ls -la /dev/davinci* /dev/devmm_svm /dev/hisi_hdc` (exact major:minor numbers)
  - `lsmod | grep -E 'davinci|devmng|pcie|hisi'`
  - `/usr/local/Ascend/driver/version.info`
- [ ] **Native Consumer Images & Golden Outputs**:
  - Target `ascend-device-plugin` image tag & startup flags
  - Target `npu-exporter` image tag & `/metrics` Golden scrape
  - `npu-smi info` / `npu-smi info -t board -i 0` Golden output
- [ ] **Fault Code Verification**: Confirm exact applicability of `0x80E01801` and verify or replace `[D]`-grade `0x80C98008` against official CANN fault manual.

## 2. MetaX GPU (Priority 2 for Phase 2 L2)

- [ ] **SDK Headers**: Official `mxsml.h` (and any dependent enum/struct headers) for target MXDriver/MACA release.
- [ ] **Symbol & ABI Dump**: `nm -D --defined-only libmxsml.so`, `readelf -d libmxsml.so`, `sizeof`/`offsetof` dump.
- [ ] **Hardware Surface Capture** (scrubbed):
  - `lspci -vvnn -d 9999:`
  - `ls -la /dev/mxcd /dev/mxnd /dev/dri/`
  - `lsmod | grep -iE 'metax|mx|drm'`
- [ ] **Native Consumer Images & Golden Outputs**:
  - Target MetaX device-plugin (whole-card `gpu` + `sgpu`) image tags
  - Target `metax-exporter` / `mx-exporter` image tag & `/metrics` Golden scrape
  - `mx-smi` Golden output + HAMi `metax-tech.com/node-gpu-devices` annotation sample

## 3. KunlunXin XPU (Priority 3 for Phase 2 L2)

- [ ] **SDK Headers**: Official `xpuml.h` for target XRE/driver version.
- [ ] **Symbol & ABI Dump**: `nm -D --defined-only libxpuml.so`, `readelf -d libxpuml.so`, `sizeof`/`offsetof` dump.
- [ ] **Hardware Surface Capture** (scrubbed):
  - `lspci -vvnn -d 1d22:` (per exact SKU: K200 / R200 / R300 / P800)
  - `ls -la /dev/xpu* /sys/class/xpu/`
  - `lsmod | grep -i xpu`
- [ ] **Native Consumer Images & Golden Outputs**:
  - Target KunlunXin device-plugin (whole-card `xpu` + `vxpu`) image tags
  - Target `xpu-exporter` image tag & `/metrics` Golden scrape
  - `xpu-smi` Golden output + vXPU partition creation/release lifecycle confirmation

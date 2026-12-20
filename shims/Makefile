CC ?= cc
AR ?= ar
CFLAGS ?= -O2 -Wall -Wextra -Werror -fPIC -std=c11 -pthread
UNAME_S := $(shell uname -s)

BUILD_DIR ?= build

ifeq ($(UNAME_S),Linux)
  SHLIB_EXT := so
  SONAME_DCMI := -Wl,-soname,libdcmi.so
  SONAME_MOCKFS := -Wl,-soname,libmockfs.so
  SONAME_MXSML := -Wl,-soname,libmxsml.so
  SONAME_XPUML := -Wl,-soname,libxpuml.so
  DL_LIB := -ldl
else
  SHLIB_EXT := dylib
  SONAME_DCMI :=
  SONAME_MOCKFS :=
  SONAME_MXSML :=
  SONAME_XPUML :=
  DL_LIB :=
endif

.PHONY: all prod test-libs clean

# Production libraries compile WITHOUT KMOCK_ALLOW_ENV_OVERRIDE (P0-08 unforgeable path binding).
prod: $(BUILD_DIR)/libkmock_client.a \
      $(BUILD_DIR)/libdcmi.$(SHLIB_EXT) \
      $(BUILD_DIR)/libmockfs.$(SHLIB_EXT) \
      $(BUILD_DIR)/libmxsml.$(SHLIB_EXT) \
      $(BUILD_DIR)/libxpuml.$(SHLIB_EXT)

# Test-only libraries allow KMOCKGPU_STATE_SOCK/SNAPSHOT_PATH overrides for out-of-container harnesses.
test-libs: $(BUILD_DIR)/libkmock_client_test.a \
           $(BUILD_DIR)/libdcmi_test.$(SHLIB_EXT) \
           $(BUILD_DIR)/dcmi_abi_test

all: prod test-libs

$(BUILD_DIR):
	mkdir -p $(BUILD_DIR)

$(BUILD_DIR)/kmock_client.o: common/kmock_client.c common/kmock_client.h | $(BUILD_DIR)
	$(CC) $(CFLAGS) -c common/kmock_client.c -o $@

$(BUILD_DIR)/libkmock_client.a: $(BUILD_DIR)/kmock_client.o
	$(AR) rcs $@ $<

$(BUILD_DIR)/kmock_client_test.o: common/kmock_client.c common/kmock_client.h | $(BUILD_DIR)
	$(CC) $(CFLAGS) -DKMOCK_ALLOW_ENV_OVERRIDE=1 -c common/kmock_client.c -o $@

$(BUILD_DIR)/libkmock_client_test.a: $(BUILD_DIR)/kmock_client_test.o
	$(AR) rcs $@ $<

$(BUILD_DIR)/libdcmi.$(SHLIB_EXT): ascend/dcmi_shim.c ascend/dcmi_shim.h $(BUILD_DIR)/libkmock_client.a | $(BUILD_DIR)
	$(CC) $(CFLAGS) -shared $(SONAME_DCMI) ascend/dcmi_shim.c $(BUILD_DIR)/libkmock_client.a -o $@

$(BUILD_DIR)/libdcmi_test.$(SHLIB_EXT): ascend/dcmi_shim.c ascend/dcmi_shim.h $(BUILD_DIR)/libkmock_client_test.a | $(BUILD_DIR)
	$(CC) $(CFLAGS) -shared $(SONAME_DCMI) ascend/dcmi_shim.c $(BUILD_DIR)/libkmock_client_test.a -o $@

$(BUILD_DIR)/libmockfs.$(SHLIB_EXT): libmockfs/mockfs.c | $(BUILD_DIR)
	$(CC) $(CFLAGS) -shared $(SONAME_MOCKFS) libmockfs/mockfs.c $(DL_LIB) -o $@

$(BUILD_DIR)/libmxsml.$(SHLIB_EXT): metax/mxsml_shim.c $(BUILD_DIR)/libkmock_client.a | $(BUILD_DIR)
	$(CC) $(CFLAGS) -shared $(SONAME_MXSML) metax/mxsml_shim.c $(BUILD_DIR)/libkmock_client.a -o $@

$(BUILD_DIR)/libxpuml.$(SHLIB_EXT): kunlun/xpuml_shim.c $(BUILD_DIR)/libkmock_client.a | $(BUILD_DIR)
	$(CC) $(CFLAGS) -shared $(SONAME_XPUML) kunlun/xpuml_shim.c $(BUILD_DIR)/libkmock_client.a -o $@

$(BUILD_DIR)/dcmi_abi_test: ascend/abi_test.c ascend/dcmi_shim.h | $(BUILD_DIR)
	$(CC) $(CFLAGS) ascend/abi_test.c $(DL_LIB) -o $@

clean:
	rm -rf $(BUILD_DIR)

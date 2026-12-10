PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Configuration of extension
EXT_NAME=onelake
EXT_CONFIG=${PROJ_DIR}extension_config.cmake

# Default to the repo-local vcpkg toolchain so manifest dependencies resolve.
export VCPKG_TOOLCHAIN_PATH ?= ${PROJ_DIR}vcpkg/scripts/buildsystems/vcpkg.cmake

# Include the Makefile from extension-ci-tools
include extension-ci-tools/makefiles/duckdb_extension.Makefile

ifeq ($(ONELAKE_RUN_NATIVE_TESTS),1)
ONELAKE_TEST_PYTHON ?= python3
ifeq ($(OS),Windows_NT)
ONELAKE_TEST_PYTHON = python
endif

.PHONY: onelake_native_release onelake_native_debug onelake_native_reldebug
test_release_internal: onelake_native_release
test_debug_internal: onelake_native_debug
test_reldebug_internal: onelake_native_reldebug

onelake_native_release onelake_native_debug onelake_native_reldebug:
	$(ONELAKE_TEST_PYTHON) test/run_native_checks.py --build-dir build/$(patsubst onelake_native_%,%,$@)
endif
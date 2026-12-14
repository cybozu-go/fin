include versions.mk

# Image URL to use all building/pushing image targets
IMG ?= controller
TAG ?= latest

# Get the currently used golang install path (in GOPATH/bin, unless GOBIN is set)
ifeq (,$(shell go env GOBIN))
GOBIN=$(shell go env GOPATH)/bin
else
GOBIN=$(shell go env GOBIN)
endif

# CONTAINER_TOOL defines the container tool to be used for building images.
# Be aware that the target commands are only tested with Docker which is
# scaffolded by default. However, you might want to replace it to use other
# tools. (i.e. podman)
CONTAINER_TOOL ?= docker
GOPROXY ?= $(shell go env GOPROXY)
CONTAINER_BUILD_ARGS := --build-arg 'GOPROXY=$(GOPROXY)'
CONTAINER_BUILD_ARGS += --build-arg 'EXPORT_DIFF_VERSION=$(EXPORT_DIFF_VERSION)'
ifneq ($(wildcard $(HOME)/.netrc),)
CONTAINER_BUILD_ARGS += --secret 'id=netrc,src=$(HOME)/.netrc'
endif

# Setting SHELL to bash allows bash commands to be executed by recipes.
# Options are set to exit when a recipe line exits non-zero or a piped command fails.
SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

##@ General

# The help target prints out all targets with their descriptions organized
# beneath their categories. The categories are represented by '##@' and the
# target descriptions by '##'. The awk command is responsible for reading the
# entire set of makefiles included in this invocation, looking for lines of the
# file as xyz: ## something, and then pretty-format the target and help. Then,
# if there's a line with ##@ something, that gets pretty-printed as a category.
# More info on the usage of ANSI control characters for terminal formatting:
# https://en.wikipedia.org/wiki/ANSI_escape_code#SGR_parameters
# More info on the awk command:
# http://linuxcommand.org/lc3_adv_awk.php

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

.PHONY: manifests
manifests: controller-gen ## Generate WebhookConfiguration, ClusterRole and CustomResourceDefinition objects.
	$(CONTROLLER_GEN) rbac:roleName=manager-role crd webhook paths="./..." output:crd:artifacts:config=config/crd/bases

.PHONY: generate
generate: controller-gen ## Generate code containing DeepCopy, DeepCopyInto, and DeepCopyObject method implementations.
	$(CONTROLLER_GEN) object:headerFile="hack/boilerplate.go.txt" paths="./..."

.PHONY: fmt
fmt: ## Run go fmt against code.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

TEST_RAW_IMG=_test/test-raw.img
TEST_BLOCK_DEV=$$(losetup -j $(TEST_RAW_IMG) | cut -d: -f1)
TEST_XFS_IMG=_test/test-xfs.img
TEST_XFS_MOUNT=_test/test-xfs-mnt
.PHONY: prepare-test
prepare-test: 
	mkdir -p _test && \
	if [ "$(TEST_BLOCK_DEV)" = "" ]; then \
		fallocate -l 100M $(TEST_RAW_IMG) && \
		sudo losetup -f $(TEST_RAW_IMG) && \
		sudo chmod 666 $$(losetup -j $(TEST_RAW_IMG) | cut -d: -f1); \
	fi

    ## xfsprogs-5.19+: no XFS filesystem smaller than 300MB.
	if [ ! -f "$(TEST_XFS_IMG)" ]; then \
		fallocate -l 300M $(TEST_XFS_IMG) && \
		mkfs.xfs $(TEST_XFS_IMG) && \
		mkdir -p $(TEST_XFS_MOUNT) && \
		sudo mount $(TEST_XFS_IMG) $(TEST_XFS_MOUNT) && \
		sudo chmod 777 $(TEST_XFS_MOUNT); \
	fi

.PHONY: clean-test
clean-test:
	if [ "$(TEST_BLOCK_DEV)" != "" ]; then \
		sudo chmod 660 $(TEST_BLOCK_DEV) && \
		sudo losetup -d $(TEST_BLOCK_DEV) && \
		rm -f $(TEST_RAW_IMG); \
	fi
	if [ -f "$(TEST_XFS_IMG)" ]; then \
		sudo umount $(TEST_XFS_MOUNT) || true; \
		rm -f $(TEST_XFS_IMG); \
	fi

.PHONY: mock
mock: mockgen
	$(MOCKGEN) -source=internal/infrastructure/ceph/command.go -destination=internal/infrastructure/ceph/command_mock.go -package=ceph

.PHONY: test
test: manifests generate fmt vet mock ## Run tests.
	$(MAKE) prepare-test

# Avoid 'go: no such tool "covdata"' error on CI.
# cf. https://github.com/golang/go/issues/75031#issuecomment-3195256688
	go env -w GOTOOLCHAIN=go1.26.0+auto

	ENVTEST_KUBERNETES_VERSION=$(ENVTEST_KUBERNETES_VERSION) ENVTEST_BIN_DIR=$(LOCALBIN) \
	 	TEST_BLOCK_DEV=$(TEST_BLOCK_DEV) \
		FIN_RAW_IMG_EXPANSION_UNIT_SIZE=4096 \
		go test $$(go list ./... | grep -v /e2e) -coverprofile cover.out
	$(MAKE) clean-test

# Utilize Kind or modify the e2e tests to load the image locally, enabling compatibility with other vendors.
.PHONY: test-e2e  # Run the e2e tests against a Kind k8s instance that is spun up.
test-e2e:
	go test ./test/e2e/ -v -ginkgo.v

.PHONY: lint
lint: golangci-lint ## Run golangci-lint linter & yamllint
	$(GOLANGCI_LINT) run --timeout 3m

.PHONY: lint-fix
lint-fix: golangci-lint ## Run golangci-lint linter and perform fixes
	$(GOLANGCI_LINT) run --fix

.PHONY: run-actionlint
run-actionlint: actionlint ## Run actionlint.
	$(ACTIONLINT)

.PHONY: run-ghalint
run-ghalint: ghalint ## Run ghalint.
	$(GHALINT) run && $(GHALINT) run-action

.PHONY: run-zizmor
run-zizmor: zizmor ## Run zizmor.
	$(ZIZMOR) .

.PHONY: check-uncommitted
check-uncommitted: ## Check if latest generated artifacts are committed.
	git diff --exit-code --name-only

# update-cksumvfs downloads SQLite sources from sqlite.org and updates the
# C files in internal/cksumvfs/. The SQLite version and release year are read
# from sqlite3-binding.h/c bundled in the go-sqlite3 module.
#
# Two zips are downloaded:
#   - sqlite-amalgamation-XXXXXXX.zip: contains sqlite3.h
#   - sqlite-src-XXXXXXX.zip:          contains ext/misc/cksumvfs.c
#
# sqlite.org download URLs embed a compact version number derived as:
#   X.Y.Z -> X*1000000 + Y*10000 + Z*100  (e.g. 3.53.0 -> 3530000)
# See https://sqlite.org/download.html for the format.
#
# The release year is taken from SQLITE_SOURCE_ID in sqlite3-binding.c
# (e.g. "2026-04-09 ..."), which matches the year directory in the URL.
# The temp directory is cleaned up automatically via trap on EXIT.
.PHONY: update-cksumvfs
update-cksumvfs: ## Update internal/cksumvfs/sqlite3.h and cksumvfs.c to match the SQLite version bundled in go-sqlite3.
	SQLITE_VERSION=$$(sed -n 's/^#define SQLITE_VERSION *"\([^"]*\)".*/\1/p' \
	  "$$(go env GOMODCACHE)/$$(go list -m -f '{{.Path}}@{{.Version}}' github.com/mattn/go-sqlite3)/sqlite3-binding.h"); \
	IFS='.' read -r MAJOR MINOR PATCH <<< "$$SQLITE_VERSION"; \
	FILE_NUMBER=$$(( MAJOR * 1000000 + MINOR * 10000 + PATCH * 100 )); \
	YEAR=$$(sed -n 's/^#define SQLITE_SOURCE_ID *"\([0-9]\{4\}\).*/\1/p' \
	  "$$(go env GOMODCACHE)/$$(go list -m -f '{{.Path}}@{{.Version}}' github.com/mattn/go-sqlite3)/sqlite3-binding.c"); \
	TMPDIR=$$(mktemp -d); \
	trap "rm -rf $$TMPDIR" EXIT; \
	if curl -fsSL "https://sqlite.org/$$YEAR/sqlite-amalgamation-$$FILE_NUMBER.zip" \
	       -o "$$TMPDIR/amalgamation.zip" 2>/dev/null && \
	   curl -fsSL "https://sqlite.org/$$YEAR/sqlite-src-$$FILE_NUMBER.zip" \
	       -o "$$TMPDIR/src.zip" 2>/dev/null; then :; else \
	  echo "Failed to download SQLite $$SQLITE_VERSION (year=$$YEAR) from sqlite.org" >&2; exit 1; \
	fi; \
	unzip -q "$$TMPDIR/amalgamation.zip" "*/sqlite3.h" -d "$$TMPDIR"; \
	unzip -q "$$TMPDIR/src.zip" "*/ext/misc/cksumvfs.c" -d "$$TMPDIR"; \
	cp "$$TMPDIR/sqlite-amalgamation-$$FILE_NUMBER/sqlite3.h" internal/cksumvfs/sqlite3.h; \
	cp "$$TMPDIR/sqlite-src-$$FILE_NUMBER/ext/misc/cksumvfs.c" internal/cksumvfs/cksumvfs.c; \
	echo "Updated internal/cksumvfs/sqlite3.h and cksumvfs.c to SQLite $$SQLITE_VERSION"

##@ Build

.PHONY: build
build: manifests generate fmt vet ## Build manager binary.
	go build -o bin/manager main.go

.PHONY: run
run: manifests generate fmt vet ## Run a controller from your host.
	go run ./main.go

# If you wish to build the manager image targeting other platforms you can use the --platform flag.
# (i.e. docker build --platform linux/arm64). However, you must enable docker buildKit for it.
# More info: https://docs.docker.com/develop/develop-images/build_enhancements/
.PHONY: docker-build
docker-build: ## Build docker image with the manager.
	$(CONTAINER_TOOL) build $(CONTAINER_BUILD_ARGS) -t ${IMG}:${TAG} .

.PHONY: docker-push
docker-push: ## Push docker image with the manager.
	$(CONTAINER_TOOL) push ${IMG}:${TAG}

.PHONY: docker-save
docker-save:
	$(CONTAINER_TOOL) save -o ${IMG}.tar ${IMG}:${TAG}

# PLATFORMS defines the target platforms for the manager image be built to provide support to multiple
# architectures. (i.e. make docker-buildx IMG=myregistry/mypoperator:0.0.1). To use this option you need to:
# - be able to use docker buildx. More info: https://docs.docker.com/build/buildx/
# - have enabled BuildKit. More info: https://docs.docker.com/develop/develop-images/build_enhancements/
# - be able to push the image to your registry (i.e. if you do not set a valid value via IMG=<myregistry/image:<tag>> then the export will fail)
# To adequately provide solutions that are compatible with multiple platforms, you should consider using this option.
PLATFORMS ?= linux/arm64,linux/amd64,linux/s390x,linux/ppc64le
.PHONY: docker-buildx
docker-buildx: ## Build and push docker image for the manager for cross-platform support
	# copy existing Dockerfile and insert --platform=${BUILDPLATFORM} into Dockerfile.cross, and preserve the original Dockerfile
	sed -e '1 s/\(^FROM\)/FROM --platform=\$$\{BUILDPLATFORM\}/; t' -e ' 1,// s//FROM --platform=\$$\{BUILDPLATFORM\}/' Dockerfile > Dockerfile.cross
	- $(CONTAINER_TOOL) buildx create --name project-v3-builder
	$(CONTAINER_TOOL) buildx use project-v3-builder
	- $(CONTAINER_TOOL) buildx build $(CONTAINER_BUILD_ARGS) --push --platform=$(PLATFORMS) --tag ${IMG}:${TAG} -f Dockerfile.cross .
	- $(CONTAINER_TOOL) buildx rm project-v3-builder
	rm Dockerfile.cross

.PHONY: build-installer
build-installer: manifests generate kustomize ## Generate a consolidated YAML with CRDs and deployment.
	mkdir -p dist
	cd config/manager && $(KUSTOMIZE) edit set image controller=${IMG}:${TAG}
	$(KUSTOMIZE) build config/default > dist/install.yaml

##@ Deployment

ifndef ignore-not-found
  ignore-not-found = false
endif

.PHONY: install
install: manifests kustomize ## Install CRDs into the K8s cluster specified in ~/.kube/config.
	$(KUSTOMIZE) build config/crd | $(KUBECTL) apply -f -

.PHONY: uninstall
uninstall: manifests kustomize ## Uninstall CRDs from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	$(KUSTOMIZE) build config/crd | $(KUBECTL) delete --ignore-not-found=$(ignore-not-found) -f -

.PHONY: deploy
deploy: manifests kustomize ## Deploy controller to the K8s cluster specified in ~/.kube/config.
	cd config/manager && $(KUSTOMIZE) edit set image controller=${IMG}:${TAG}
	$(KUSTOMIZE) build config/default | $(KUBECTL) apply -f -

.PHONY: undeploy
undeploy: kustomize ## Undeploy controller from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	$(KUSTOMIZE) build config/default | $(KUBECTL) delete --ignore-not-found=$(ignore-not-found) -f -

##@ Dependencies

## Location to install dependencies to
LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p $(LOCALBIN)

## Tool Binaries
KUBECTL ?= kubectl
KUSTOMIZE ?= $(LOCALBIN)/kustomize-$(KUSTOMIZE_VERSION)
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen-$(CONTROLLER_TOOLS_VERSION)
GOLANGCI_LINT ?= $(LOCALBIN)/golangci-lint-$(GOLANGCI_LINT_VERSION)
MOCKGEN ?= $(LOCALBIN)/mockgen-$(MOCKGEN_VERSION)
ACTIONLINT ?= $(LOCALBIN)/actionlint-$(ACTIONLINT_VERSION)
GHALINT ?= $(LOCALBIN)/ghalint-$(GHALINT_VERSION)
ZIZMOR ?= $(LOCALBIN)/zizmor-$(ZIZMOR_VERSION)

.PHONY: kustomize
kustomize: $(KUSTOMIZE) ## Download kustomize locally if necessary.
$(KUSTOMIZE): $(LOCALBIN)
	$(call go-install-tool,$(KUSTOMIZE),sigs.k8s.io/kustomize/kustomize/v5,$(KUSTOMIZE_VERSION))

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN) ## Download controller-gen locally if necessary.
$(CONTROLLER_GEN): $(LOCALBIN)
	$(call go-install-tool,$(CONTROLLER_GEN),sigs.k8s.io/controller-tools/cmd/controller-gen,$(CONTROLLER_TOOLS_VERSION))

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Download golangci-lint locally if necessary.
$(GOLANGCI_LINT): $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))

.PHONY: mockgen
mockgen: $(MOCKGEN) ## Download mockgen locally if necessary.
$(MOCKGEN): $(LOCALBIN)
	$(call go-install-tool,$(MOCKGEN),go.uber.org/mock/mockgen,$(MOCKGEN_VERSION))

.PHONY: actionlint
actionlint: $(ACTIONLINT) ## Download actionlint locally if necessary.
$(ACTIONLINT): $(LOCALBIN)
	$(call go-install-tool,$(ACTIONLINT),github.com/rhysd/actionlint/cmd/actionlint,$(ACTIONLINT_VERSION))

.PHONY: ghalint
ghalint: $(GHALINT) ## Download ghalint locally if necessary.
$(GHALINT): $(LOCALBIN)
	$(call go-install-tool,$(GHALINT),github.com/suzuki-shunsuke/ghalint/cmd/ghalint,$(GHALINT_VERSION))

.PHONY: zizmor
zizmor: $(ZIZMOR) ## Download zizmor locally if necessary.
$(ZIZMOR): $(LOCALBIN)
	@[ -f $(ZIZMOR) ] || \
	{ tmp=$$(mktemp) && \
	  curl -sSLf https://github.com/zizmorcore/zizmor/releases/download/$(ZIZMOR_VERSION)/zizmor-x86_64-unknown-linux-gnu.tar.gz \
	    -o $$tmp && \
	  echo "$(ZIZMOR_SHA256)  $$tmp" | sha256sum -c - && \
	  tar xzf $$tmp -C $(LOCALBIN) && \
	  mv $(LOCALBIN)/zizmor $(ZIZMOR) && \
	  rm -f $$tmp; }

# go-install-tool will 'go install' any package with custom target and name of binary, if it doesn't exist
# $1 - target path with name of binary (ideally with version)
# $2 - package url which can be installed
# $3 - specific version of package
define go-install-tool
@[ -f $(1) ] || { \
set -e; \
package=$(2)@$(3) ;\
echo "Downloading $${package}" ;\
GOBIN=$(LOCALBIN) go install $${package} ;\
mv "$$(echo "$(1)" | sed "s/-$(3)$$//")" $(1) ;\
}
endef

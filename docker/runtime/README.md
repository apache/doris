<!-- 
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Building the Doris runtime images

The default base uses Ubuntu 26.04 LTS. A second build entry point uses Red Hat
Universal Base Image (UBI) 9 Minimal. Both bases contain the packages needed by
the FE, BE and MS entry points, one maintained JDK, and rebuilt `doris-debug` / `dorisctl` binaries.
Development packages, kernel headers, Python 2 and general profiling tools are
not included. The `all-in-one/` and `doris-compose/` build paths use the same package-update
policy with their own runtime tools.

## Build from a release archive

Run from any directory in the checkout:

```bash
# Ubuntu 26.04
bash docker/runtime/docker-build.sh -v 4.1.5
# UBI 9
bash docker/runtime/docker-build-ubi9.sh -v 4.1.5
```

The script downloads the archive and its SHA512 checksum over HTTPS, verifies
the archive before extracting it, builds the base, and passes that same base
image to each component build. A checksum failure stops the build. A download
that stays below 1 KiB/s for 60 seconds is retried and continues the partial
`.part` file, also in a later run. The host
needs Docker with BuildKit, Bash, curl, tar, unzip, and either sha512sum or shasum.
For 3.x and later packages, the FE entry-point class determines whether the
builder selects the JDK 17 or JDK 21 base.

The default working directories are `output/runtime-images/ubuntu26.04/` and
`output/runtime-images/ubi9/`. Extracted build
contexts are temporary and are removed on exit; source resource directories
are not modified. The downloaded archive and component image inspection JSON
are retained there; each inspection record is named after its image, for
example `doris.be-4.1.5-arm64.image.json`. Output tags remain `doris.fe:<version>`,
`doris.be:<version>` and `doris.ms:<version>`. Releases without MS build only
FE and BE. UBI tags append `-ubi9`, for example `doris.be:4.1.5-ubi9`, so
building both distributions does not overwrite either image family.

| Environment variable | Purpose |
| --- | --- |
| `DORIS_ARCH` | Target `amd64` or `arm64`; defaults to the host architecture. Foreign architectures require Docker emulation. |
| `DORIS_NO_AVX2=1` | Select the x64-noavx2 release archive. A native Linux x86_64 host without AVX2 selects it automatically. |
| `DORIS_BASE_IMAGE` | Tag for the newly built base and the base consumed by all component builds. |
| `DORIS_IMAGE_PREFIX` | Component tag prefix; defaults to `doris`. |
| `DORIS_IMAGE_TAG_SUFFIX` | Override the component tag suffix (Ubuntu: empty; UBI: `-ubi9`). |
| `DORIS_IMAGE_WORK_DIR` | Download, staging and image metadata directory. |
| `DORIS_ARCHIVE` | Existing local release archive. It is still verified before extraction. |
| `DORIS_ARCHIVE_SHA512` | Expected 128-character digest from a trusted release checksum. When omitted, download the release checksum document. |
| `DORIS_DOWNLOAD_BASE_URL` | HTTPS release mirror; defaults to the Apache Doris release mirror. |
| `UBUNTU_IMAGE`, `JDK21_IMAGE`, `JDK17_IMAGE`, `JDK8_IMAGE`, `GO_IMAGE` | Ubuntu and shared build input overrides, for example an approved mirror with the same digest. |
| `UBI9_IMAGE`, `JDK21_UBI9_IMAGE`, `JDK17_UBI9_IMAGE`, `JDK8_UBI9_IMAGE` | UBI Minimal and Temurin UBI 9 input overrides. |

For an existing archive, obtain its expected digest from the trusted release
metadata, independently of the local file:

```bash
DORIS_ARCHIVE=/path/to/apache-doris-4.1.5-bin-arm64.tar.gz \
DORIS_ARCHIVE_SHA512=<expected-release-sha512> \
DORIS_ARCH=arm64 \
bash docker/runtime/docker-build.sh -v 4.1.5
```

## Base images and Java compatibility

The release builder selects the JDK from the package: Doris 2.x and older use
Java 8, while Doris 3.x and newer select Java 17 or Java 21 from the FE
entry-point class. Published 3.x and 4.x packages select Java 17; packages
whose FE is compiled for Java 21 select Java 21. The base tags are
`apache/doris:base-8.0-ubuntu26.04-jdk21`,
`apache/doris:base-8.0-ubuntu26.04-jdk17` and
`apache/doris:base-8.0-ubuntu26.04-jdk8`; the UBI equivalents replace
`ubuntu26.04` with `ubi9`. Each image
contains only the selected JDK, at `/usr/lib/jvm/java`, with a compatibility
link at `/usr/lib/jvm/jdk-21`, `/usr/lib/jvm/jdk-17` or `/usr/lib/jvm/jdk-8`.

Build a base independently:

```bash
docker build --pull --no-cache \
    --build-arg JAVA_VERSION=21 \
    -f docker/runtime/base-image/Dockerfile_base \
    -t apache/doris:base-8.0-ubuntu26.04-jdk21 docker/runtime/base-image
```

The same Dockerfile shares the JDK selection and operator-tool build between
both distributions. To build a UBI base independently:

```bash
docker build --pull --no-cache \
    --build-arg RUNTIME_DISTRO=ubi9 --build-arg JAVA_VERSION=21 \
    -f docker/runtime/base-image/Dockerfile_base \
    -t apache/doris:base-8.0-ubi9-jdk21 docker/runtime/base-image
```

Pass that UBI base through `BASE_IMAGE` for manual component builds.

The default base is already minimal. `Dockerfile_base_slim` is a compatibility
alias of that base, rather than a separate package list:

```bash
docker build --build-arg BASE_IMAGE=apache/doris:base-8.0-ubuntu26.04-jdk21 \
    -f docker/runtime/base-image/Dockerfile_base_slim \
    -t apache/doris:base-8.0-ubuntu26.04-jdk21-slim docker/runtime/base-image
```

For manual component builds, extract the release under
`<role>/resource/<arch>/apache-doris-<version>-bin-<release-arch>/<role>`.
For example, a released 4.1.5 package requires JDK 17:

```bash
docker build --build-arg DORIS_VERSION=4.1.5 \
    --build-arg BASE_IMAGE=apache/doris:base-8.0-ubuntu26.04-jdk17 \
    -f docker/runtime/fe/Dockerfile -t doris.fe:4.1.5 docker/runtime/fe
```

Manual builds default to Java 21, which is the base for packages whose FE is
compiled for Java 21 (the current master branch). Published 3.x and 4.x
releases (for example 3.1.4, 4.0.8, 4.1.5 and 4.2.0) start FE only on JDK 17;
build the Java 17 base and pass `JAVA_VERSION=17` or its explicit `BASE_IMAGE`.
Releases before 3.x require Java 8; pass `JAVA_VERSION=8` or the Java 8
`BASE_IMAGE`. `build-runtime.sh` makes the same choice from the FE entry-point
class.
Do not use `--pull` on a component build that consumes a locally built base.

## Credentials for standalone FE and BE registration

When starting a fresh cluster with secure initialization, set
`initial_root_password` in the leader's `fe.conf` to the MySQL native password hash
of the provisioned root password. Mount a read-only MySQL option file into the
standalone FE and BE containers and set `DORIS_MYSQL_DEFAULTS_FILE` to its path
inside each container. The runtime user must be able to read the file.

```ini
[client]
user=root
password=<provisioned password>
```

The standalone entry points use this file for SQL readiness checks, follower
and BE registration, and BE initialization SQL. Leave the option unset to
retain passwordless root for clusters that already permit it.

## Credentials for Kubernetes node registration

For a new cluster, supply the same management login to the Operator and to
all FE and BE Pods. For example, set `spec.authSecret` to the name of a
Kubernetes basic-auth Secret with `username` set to `root` and a nonempty
`password`. The entrypoints read the files in `/etc/basic_auth` before
starting. These files take precedence over `USER` and `PASSWD`.

When FE-0 starts without metadata and finds no existing cluster, it uses
that root password to prepare the MySQL native hash in its private copy of
`fe.conf`. An explicit `initial_root_password` takes precedence. Supply the
matching login password in the Secret. Joining and restarting FEs leave
stored passwords unchanged. Updating the Secret alone does not rotate them.

Without a root password, a new FE still restricts empty-password root to
local initialization. Connect over MySQL TCP to `127.0.0.1` inside FE-0,
set a nonempty root password and update the management login before retrying
registration. To use a dedicated account, create it and grant `NODE_PRIV`
before switching credentials. Its password never initializes root.

Pods can still join older clusters that permit passwordless root. A rejected
management login stops registration. The MySQL retry reads regular option
files and skips the implicit `.mylogin.cnf`. Keep required connection options
in `.my.cnf` or a system option file.

## Runtime changes

- The MySQL CLI comes from Ubuntu's `mysql-client-core` (MySQL 8.4) or
  UBI's `mysql` package (MySQL 8.0). Both retain the TLS options used by
  the entry points. UBI keeps `curl-minimal` to avoid conflicting with the
  preinstalled curl package.
- The full JDK retains tools such as `jcmd`. The vendor and patch update can
  change certificate trust and disabled algorithms; validate TLS, Kerberos and
  BE JNI integrations before rollout.
- The runtime does not contain gdb, perf, BCC, iperf3, patchelf, vim, development
  headers or Python 2. Use a separate diagnostic container when needed.
- FE images omit Arthas and its bundled dependencies.
- Both operator tools remain at `/opt/apache-doris/`. The runtime base builds
  them from the pinned doris-operator source. For `dorisctl preflight`, use the
  standalone CLI from the Operator release that matches the target CRDs and
  controller.

## Running FE and BE with docker run or docker compose

Without Kubernetes, the FE and BE images start through `init_fe.sh` and
`entry_point.sh`, which register the node from `FE_SERVERS`, `FE_ID` and
`BE_ADDR`. When these addresses are host names, such as compose service names,
the cluster runs in FQDN mode, and no container IP has to be pinned.
`FE_CONFIG_EXTRA`, `BE_CONFIG_EXTRA` and `FE_HEAP` set configuration from the
environment. For a three-FE, three-BE compose file and its details, see
[docker-compose-demo/build-cluster](docker-compose-demo/build-cluster/README.md).

## Running FE, BE and Meta Service without root

The standalone FE, BE and MS images run as `doris` (`10001:10001`) by default.
The MS image also runs Recycler under this identity. Build arguments
`DORIS_UID` and `DORIS_GID` accept unused decimal IDs in the base image
from 1 through 4294967294. The build scripts validate them before downloading
the archive. An omitted argument uses 10001. Image-owned configuration,
logs, metadata and storage directories are writable by this user. The SQL
administrator account is independent of the operating-system user. The image
provides `/etc/krb5.conf` as a link into the writable Doris configuration
directory, so Operator-mounted Kerberos configuration does not require writes
to `/etc` at startup.

Both `docker-build.sh` and `docker-build-ubi9.sh` forward `DORIS_UID` and `DORIS_GID` environment
variables to all three image builds. Use the same IDs in the image and the
Kubernetes configuration, and keep them stable across releases.

For Kubernetes, configure each component's Pod security context, for example:

```yaml
runAsNonRoot: true
runAsUser: 10001
runAsGroup: 10001
fsGroup: 10001
seccompProfile:
  type: RuntimeDefault
```

Use the container security context to set `privileged: false`,
`allowPrivilegeEscalation: false` and drop all capabilities. With Doris Operator,
set BE `enableWorkloadGroup`
to `false` and `skipDefaultSystemInit` to `true` to avoid privileged cgroup
setup and the default system init container. Check the generated Pod to
confirm these settings; custom init containers must also be omitted.

With Operator 26.0.1, these settings are available without changing the
Operator. For a `DorisCluster`, set `feSpec.securityContext` and
`beSpec.securityContext`, and the corresponding `containerSecurityContext`
fields. For a `DorisDisaggregatedCluster`, configure `metaService`, `feSpec`
and every `computeGroups` entry. Set `skipDefaultSystemInit: true` and
`enableWorkloadGroup: false` on each BE/compute group when using Operator
26.0.1. With an Operator release that supports `systemInitMode`, prepare
the nodes and choose `NodePrepared` to retain the BE startup checks. The
Workload Group switch controls OS-level CPU setup. Query admission and
memory controls remain available.

The disaggregated FE and BE entrypoints copy their projected primary
configuration before applying cloud settings. FE preserves an explicitly
configured FQDN mode and defaults to enabling it when the projected file
omits it. On restart, the entrypoints replace their cloud assignments in
the writable working copy.

For MS, `doris_cloud.conf` from a ConfigMap is copied into a writable file
before applying `FDB_ENDPOINT`. Without that environment variable, the
configured `fdb_cluster` is preserved. The same entrypoint supports the
packaged default (Meta Service and Recycler) or explicit `--meta-service`
and `--recycler` arguments. FoundationDB and object storage are external
dependencies with their own container-user and storage requirements.

New volumes still need to be writable: image ownership does not override a
mounted volume's permissions. Validate the actual StorageClass with a fresh
PVC. A successful deployment with local-path storage is not proof that every
CSI driver supports the same permissions. The non-root configuration can be
validated in a namespace enforcing the Kubernetes `restricted` Pod Security
Standard; a storage provisioner's infrastructure is managed separately.

Skipping system initialization does not tune the host. Doris recommends
`vm.max_map_count >= 2000000`, disabled swap and a sufficient file-descriptor
limit. A non-root image cannot change these host settings. Operator versions
that set `SKIP_CHECK_ULIMIT=true` bypass startup checks, but this does not
remove the underlying kernel limits or their effects under load. Persistent
volumes must be writable by the configured UID/GID; `fsGroup` requires volume
driver support. Existing root-owned data needs its permissions prepared
separately. Custom log, cache, Kerberos and keytab paths must also be readable
or writable as required by Doris. A read-only container root filesystem is
not implied by running without root.

Without a writable, delegated CPU cgroup, Workload Group CPU weights and CPU
hard limits are unavailable. Leave `doris_cgroup_cpu_path` unset in this mode.
Other Workload Group controls, including query admission and memory limits,
remain available; Kubernetes container CPU limits continue to apply.

## MySQL TLS certificates

FE images no longer contain `fe/mysql_ssl_default_certificate/`. This removes
the shared example private keys before the final image layer is created.
MySQL SSL remains disabled by default.

Deployments enabling MySQL SSL must mount their own server keystore and CA
truststore and set these existing FE configuration properties:

```properties
mysql_ssl_default_server_certificate = /run/secrets/mysql-server.p12
mysql_ssl_default_ca_certificate = /run/secrets/mysql-ca.p12
mysql_ssl_default_server_certificate_password = <server-keystore-password>
mysql_ssl_default_ca_certificate_password = <truststore-password>
```

Set the passwords to match the mounted stores. The CA truststore only needs
the trusted certificates, not a CA private key. Do not use the removed example
certificates as production credentials.

## Updating and verifying dependencies

`base-image/Dockerfile_base` pins the Ubuntu, UBI 9, Temurin 21, Temurin 17, Temurin 8 and Go
multi-platform image digests, plus the doris-operator commit and source archive
SHA256. Update version and digest together, and update the source checksum
when changing the operator commit. Go's module checksum verification remains
enabled. The build keeps these inventories in each runtime image:

- `/usr/share/doris/runtime-packages.tsv`: installed OS package versions.
- `/usr/share/doris/debug-tools.buildinfo`: compiled Go versions and modules.

APT uses HTTPS and package signature verification. The base build upgrades APT
first, upgrades all retained packages, and checks the minimum APT and OpenSSL
patch versions for each supported Ubuntu release. The installer supports an
explicit Ubuntu 22.04/Jammy override as well as the 26.04 default. When using
Jammy, override the Ubuntu and JDK inputs together; for all-in-one or compose,
override its Temurin input. UBI uses a separate `microdnf` installer, updates
retained RPMs, and enables only the public UBI BaseOS and AppStream repositories.
The UBI installer restores the zoneinfo files removed from the minimal image,
which BE needs at startup. Its inventory records RPM epoch, version, release
and architecture. Cache
cleanup alone does not apply security patches.

Refresh the pinned inputs regularly and rebuild the base with
`--pull --no-cache`; then rebuild every component against it. Rebuilding a
component against an old base does not update the base's packages. Inspect and
scan each resulting image by its recorded digest.

Run the release verification tests without Docker or network:

```bash
python3 docker/runtime/tests/test_docker_build.py -v
```

Inspect every shipped layer of a built image for removed artifacts:

```bash
python3 docker/runtime/tests/check_image_layers.py doris.fe:4.1.5
```

Before release, build both supported architectures and Java variants, scan
the resulting images including Go binaries, and exercise FE/BE/MS startup,
Operator debug mode, compute-group discovery, TLS and BE JNI. Check final
image layers for the removed private keys. Findings in Doris application jars,
including shaded dependencies, require separate dependency updates; an OS or
JDK upgrade does not replace them.

## Host and binary compatibility

These are runtime images: the build scripts package existing Doris binaries
and do not change their compiler or glibc baseline. The host uses the image's
user-space libraries but supplies the kernel and CPU. A newer image can still
require newer kernel interfaces or container-runtime syscall policies.

UBI 9 on x86_64 requires **x86-64-v2**, including when selecting a Doris
`x64-noavx2` archive. A no-AVX2 archive does not remove the UBI requirement.
Ubuntu uses the ordinary `amd64` variant; this build does not opt into
`amd64v3` packages. UBI 9's glibc 2.34 can be older than the environment where
a custom Doris or JNI binary was built. Check all shipped native libraries,
including JNI and FoundationDB, against the selected runtime.

Before changing an existing deployment, validate its CPU features, kernel,
Docker/containerd/runc and seccomp versions, and cgroup configuration. The
Ubuntu 26.04 change in coreutils also requires exercising the shell entry
points. Retain the previous 22.04 images for deployments whose host baseline
has not been validated and for rollback. Do not repoint the old base-7.0 tags.

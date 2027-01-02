#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

####################################################################
# This script is used to build Doris used in Baidu

##############################################################
# the script generates src/be/src/common/version.h and
# fe/src/main/java/org/apache/doris/common/Version.java which
# contains the build version based on the git hash or svn revision.
##############################################################

set -eo pipefail

build_version_prefix="${DORIS_BUILD_VERSION_PREFIX-doris}"
build_version_major="${DORIS_BUILD_VERSION_MAJOR-0}"
build_version_minor="${DORIS_BUILD_VERSION_MINOR-0}"
build_version_patch="${DORIS_BUILD_VERSION_PATCH-0}"
build_version_hotfix="${DORIS_BUILD_VERSION_HOTFIX-0}"
build_version_rc_version="${DORIS_BUILD_VERSION_RC_VERSION-""}"

validate_build_version_component() {
    local component_name="$1"
    local component_value="$2"

    # Version metrics encode each component as one base-100 digit. Reject values such as 100
    # instead of silently carrying them into the adjacent component and creating collisions.
    if [[ ! "${component_value}" =~ ^(0|[1-9][0-9]?)$ ]]; then
        echo "${component_name} must be a decimal integer between 0 and 99, got: ${component_value}" >&2
        exit 1
    fi
}

validate_build_version_component "DORIS_BUILD_VERSION_MAJOR" "${build_version_major}"
validate_build_version_component "DORIS_BUILD_VERSION_MINOR" "${build_version_minor}"
validate_build_version_component "DORIS_BUILD_VERSION_PATCH" "${build_version_patch}"
validate_build_version_component "DORIS_BUILD_VERSION_HOTFIX" "${build_version_hotfix}"

build_version="${build_version_prefix}-${build_version_major}.${build_version_minor}.${build_version_patch}"
if [[ ${build_version_hotfix} -gt 0 ]]; then
    build_version+=".${build_version_hotfix}"
fi
if [[ -n "${build_version_rc_version}" ]]; then
    build_version+="-${build_version_rc_version}"
fi

doris_feature_list="${DORIS_FEATURE_LIST-""}"
# This version is used to check FeMetaVersion is not changed during release
build_fe_meta_version=0
unset LANG
unset LC_CTYPE

cwd="$(pwd)"

if [[ -z "${DORIS_HOME}" ]]; then
    ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" &>/dev/null && pwd)"
    DORIS_HOME="${ROOT}/../.."
    echo "DORIS_HOME: ${DORIS_HOME}"
fi

format_epoch_utc() {
    local epoch="$1"
    local fmt="$2"
    if TZ=UTC date -d "@${epoch}" +"${fmt}" 2>/dev/null; then
        return 0
    fi
    TZ=UTC date -r "${epoch}" +"${fmt}"
}

reproducible_build=0
if [[ -n "${SOURCE_DATE_EPOCH:-}" ]] || [[ "${DORIS_REPRODUCIBLE_BUILD:-}" =~ ^(1|ON|TRUE|on|true)$ ]]; then
    reproducible_build=1
fi

if [[ "${reproducible_build}" -eq 1 ]]; then
    effective_epoch="${SOURCE_DATE_EPOCH:-}"
    if [[ -z "${effective_epoch}" ]]; then
        if git -C "${DORIS_HOME}" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
            effective_epoch="$(git -C "${DORIS_HOME}" log -1 --pretty=format:%ct)"
        else
            effective_epoch=0
        fi
    fi
    date="$(format_epoch_utc "${effective_epoch}" "%a, %d %b %Y %H:%M:%S %Z")"
    cloud_build_time="$(format_epoch_utc "${effective_epoch}" "%Y-%m-%d %H:%M:%S %z")"
    hostname="reproducible"
    initiator_user="reproducible"
else
    date="$(date +"%a, %d %b %Y %H:%M:%S %Z")"
    cloud_build_time="$(date +"%Y-%m-%d %H:%M:%S %z")"
    hostname="$(hostname)"
    initiator_user="$(whoami)"
fi

GEN_CPP_DIR="${DORIS_GEN_CPP_DIR:-${DORIS_HOME}/gensrc/build/gen_cpp}"
GEN_CPP_ONLY="${DORIS_GEN_CPP_ONLY:-0}"
GEN_JAVA_ONLY="${DORIS_GEN_JAVA_ONLY:-0}"

if [[ -z "${DORIS_TEST_BINARY_DIR}" && "${DORIS_FORCE_GEN_VERSION:-0}" != "1" ]]; then
    if [[ "${GEN_CPP_ONLY}" == "1" ]]; then
        if [[ -e "${GEN_CPP_DIR}/version.h" && -e "${GEN_CPP_DIR}/cloud_version.h" ]]; then
            exit
        fi
    elif [[ "${GEN_JAVA_ONLY}" == "1" ]]; then
        if [[ -e "${DORIS_HOME}/fe/fe-common/target/generated-sources/build/org/apache/doris/common/Version.java" ]]; then
            exit
        fi
    elif [[ -e "${DORIS_HOME}/fe/fe-common/target/generated-sources/build/org/apache/doris/common/Version.java" && -e "${GEN_CPP_DIR}/version.h" && -e "${GEN_CPP_DIR}/cloud_version.h" ]]; then
        exit
    fi
fi

cd "${DORIS_HOME}"

if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    revision="$(git log -1 --pretty=format:"%H")"
    short_revision="$(git log -1 --pretty=format:"%h")"
    url="git://${hostname}"
else
    revision="Unknown"
    short_revision="${revision}"
    url="file://${hostname}"
fi

cd "${cwd}"

build_hash="${url}@${revision}"
build_short_hash="${short_revision}"
build_time="${date}"
build_info="${hostname}"

if [[ "${GEN_CPP_ONLY}" != "1" ]]; then
if [[ -z "${JAVA_HOME}" ]]; then
    java_cmd="$(command -v java)"
else
    java_cmd="${JAVA_HOME}/bin/java"
fi

if [[ ! -x "${java_cmd}" ]]; then
    echo "The JAVA_HOME environment variable is not defined correctly"
    echo "This environment variable is needed to run this program"
    echo "NB: JAVA_HOME should point to a JDK not a JRE"
    exit 1
fi
java_version_str="$("${java_cmd}" -fullversion 2>&1 | sed -e 's/"/\\"/g')"

echo "get java cmd: ${java_cmd}"
echo "get java version: ${java_version_str}"

VERSION_PACKAGE="${DORIS_HOME}/fe/fe-common/target/generated-sources/build/org/apache/doris/common"
mkdir -p "${VERSION_PACKAGE}"
cat >"${VERSION_PACKAGE}/Version.java" <<EOF
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.common;

// This is a generated file, DO NOT EDIT IT.
// To change this file, see gensrc/script/gen_build_version.sh
// the file should be placed in src/java/org/apache/doris/common/Version.java

public class Version {

  // Runtime initializers keep build metadata out of cached consumers' constant pools.
  // Refreshing Version.class during packaging must update both strings and version numbers.
  public static final String DORIS_BUILD_VERSION_PREFIX = String.valueOf("${build_version_prefix}");
  public static final int DORIS_BUILD_VERSION_MAJOR = Integer.parseInt("${build_version_major}");
  public static final int DORIS_BUILD_VERSION_MINOR = Integer.parseInt("${build_version_minor}");
  public static final int DORIS_BUILD_VERSION_PATCH = Integer.parseInt("${build_version_patch}");
  public static final int DORIS_BUILD_VERSION_HOTFIX = Integer.parseInt("${build_version_hotfix}");
  public static final String DORIS_BUILD_VERSION_RC_VERSION = String.valueOf("${build_version_rc_version}");
  public static final String DORIS_FEATURE_LIST = String.valueOf("${doris_feature_list}");

  public static final String DORIS_BUILD_VERSION = String.valueOf("${build_version}");
  public static final String DORIS_BUILD_HASH = String.valueOf("${build_hash}");
  public static final String DORIS_BUILD_SHORT_HASH = String.valueOf("${build_short_hash}");
  public static final String DORIS_BUILD_TIME = String.valueOf("${build_time}");
  public static final String DORIS_BUILD_INFO = String.valueOf("${build_info}");
  public static final String DORIS_JAVA_COMPILE_VERSION = String.valueOf("${java_version_str}");
  public static final int DORIS_FE_META_VERSION = ${build_fe_meta_version};

  public static void main(String[] args) {
    System.out.println("doris_build_version_prefix: " + DORIS_BUILD_VERSION_PREFIX);
    System.out.println("doris_build_version_major: " + DORIS_BUILD_VERSION_MAJOR);
    System.out.println("doris_build_version_minor: " + DORIS_BUILD_VERSION_MINOR);
    System.out.println("doris_build_version_patch: " + DORIS_BUILD_VERSION_PATCH);
    System.out.println("doris_build_version_rc_version: " + DORIS_BUILD_VERSION_RC_VERSION);
    System.out.println("doris_feature_list: " + DORIS_FEATURE_LIST);

    System.out.println("doris_build_version: " + DORIS_BUILD_VERSION);
    System.out.println("doris_build_hash: " + DORIS_BUILD_HASH);
    System.out.println("doris_build_short_hash: " + DORIS_BUILD_SHORT_HASH);
    System.out.println("doris_build_time: " + DORIS_BUILD_TIME);
    System.out.println("doris_build_info: " + DORIS_BUILD_INFO);
    System.out.println("doris_java_compile_version: " + DORIS_JAVA_COMPILE_VERSION);
  }

}
EOF
fi

if [[ "${GEN_JAVA_ONLY}" == "1" ]]; then
    exit 0
fi

mkdir -p "${GEN_CPP_DIR}"
cat >"${GEN_CPP_DIR}/version.h" <<EOF
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// This is a generated file, DO NOT EDIT IT.
// To change this file, see gensrc/script/gen_build_version.sh
// the file should be placed in gensrc/build/gen_cpp/version.h

#ifndef DORIS_GEN_CPP_VERSION_H
#define DORIS_GEN_CPP_VERSION_H

namespace doris {

#define DORIS_BUILD_VERSION_PREFIX      "${build_version_prefix}";
#define DORIS_BUILD_VERSION_MAJOR       ${build_version_major};
#define DORIS_BUILD_VERSION_MINOR       ${build_version_minor};
#define DORIS_BUILD_VERSION_PATCH       ${build_version_patch};
#define DORIS_BUILD_VERSION_HOTFIX      ${build_version_hotfix};
#define DORIS_BUILD_VERSION_RC_VERSION  "${build_version_rc_version}";

#define DORIS_BUILD_VERSION             "${build_version}"
#define DORIS_BUILD_HASH                "${build_hash}"
#define DORIS_BUILD_SHORT_HASH          "${build_short_hash}"
#define DORIS_BUILD_TIME                "${build_time}"
#define DORIS_BUILD_INFO                "${build_info}"
#define DORIS_FEATURE_LIST              "${doris_feature_list}"

} // namespace doris

#endif
EOF

################################################################################
#                      doris cloud version info
################################################################################

# build_version_prefix="doris_cloud"
# build_version_major=0
# build_version_minor=0
# build_version_patch=0
# build_version_hotfix=0
# build_version_rc_version=""

if [[ -f /etc/os-release ]]; then
    build_os_version=$(head -n2 </etc/os-release | tr '\n' ' ')
else
    build_os_version="unknown-os-version"
fi

build_version="${build_version_prefix}-${build_version_major}.${build_version_minor}.${build_version_patch}"

if [[ ${build_version_hotfix} -gt 0 ]]; then
    build_version+=".${build_version_hotfix}"
fi

if [[ "${build_version_rc_version}" != "" ]]; then
    build_version=${build_version}"-${build_version_rc_version}"
fi

build_hash=${revision}
build_short_hash=${short_revision}
build_time="${cloud_build_time}"
if git -C "${DORIS_HOME}" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    if [[ "${reproducible_build}" -eq 1 ]]; then
        build_revision_time="$(TZ=UTC git -C "${DORIS_HOME}" log -1 --date=iso-local --pretty=format:"%ad")"
    else
        build_revision_time="$(git -C "${DORIS_HOME}" log -1 --pretty=format:"%ad")"
    fi
else
    build_revision_time=${build_time}
fi

if [[ "${reproducible_build}" -eq 1 ]]; then
    build_os_version="reproducible"
fi
build_initiator="${initiator_user}@${hostname}"

mkdir -p "${GEN_CPP_DIR}"
cat >"${GEN_CPP_DIR}/cloud_version.h" <<EOF
// This is a generated file, DO NOT EDIT IT.
// To change this file, see gensrc/script/gen_build_version.sh
// the file should be placed in gensrc/build/gen_cpp/cloud_version.h

#pragma once

namespace doris::cloud {

#define DORIS_CLOUD_BUILD_VERSION_PREFIX      R"(${build_version_prefix})"
#define DORIS_CLOUD_BUILD_VERSION_MAJOR       ${build_version_major}
#define DORIS_CLOUD_BUILD_VERSION_MINOR       ${build_version_minor}
#define DORIS_CLOUD_BUILD_VERSION_PATCH       ${build_version_patch}
#define DORIS_CLOUD_BUILD_VERSION_HOTFIX      ${build_version_hotfix}
#define DORIS_CLOUD_BUILD_VERSION_RC_VERSION  R"(${build_version_rc_version})"
#define DORIS_CLOUD_FEATURE_LIST              R"(${doris_feature_list})"

#define DORIS_CLOUD_BUILD_VERSION             R"(${build_version})"
#define DORIS_CLOUD_BUILD_HASH                R"(${build_hash})"
#define DORIS_CLOUD_BUILD_SHORT_HASH          R"(${build_short_hash})"
#define DORIS_CLOUD_BUILD_TIME                R"(${build_time})"
#define DORIS_CLOUD_BUILD_VERSION_TIME        R"(${build_revision_time})"
#define DORIS_CLOUD_BUILD_INITIATOR           R"(${build_initiator})"
#define DORIS_CLOUD_BUILD_OS_VERSION          R"#(${build_os_version})#"

} // namespace doris::cloud
EOF

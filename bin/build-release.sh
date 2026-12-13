#!/usr/bin/env sh

set -eu

host_only=false
linux_only=false
flink_line=2.2
with_maxcompute=false
while [ "$#" -gt 0 ]; do
  case "$1" in
    --host-only) host_only=true; shift ;;
    --linux-only) linux_only=true; shift ;;
    --with-maxcompute) with_maxcompute=true; shift ;;
    --flink-line)
      if [ "$#" -lt 2 ]; then echo "--flink-line requires 2.2 or 1.18" >&2; exit 64; fi
      flink_line=$2; shift 2 ;;
    *) echo "usage: $0 [--host-only | --linux-only] [--flink-line 2.2|1.18] [--with-maxcompute]" >&2; exit 64 ;;
  esac
done
if [ "$host_only" = true ] && [ "$linux_only" = true ]; then
  echo "--host-only and --linux-only are mutually exclusive" >&2
  exit 64
fi
native_extensions="core fluss kafka json csv raw avro protobuf parquet orc paimon"
case "$flink_line" in
  2.2) maven_profiles=dist,universal,release,delta,paimon,iceberg,doris; native_extensions="$native_extensions iceberg" ;;
  1.18) maven_profiles=dist,universal,release,paimon,hudi,flink-1.18; native_extensions="$native_extensions hudi" ;;
  *) echo "unsupported Flink line: $flink_line" >&2; exit 64 ;;
esac
if [ "$with_maxcompute" = true ]; then
  if [ "$flink_line" != 1.18 ]; then
    echo "--with-maxcompute requires --flink-line 1.18" >&2
    exit 64
  fi
  maven_profiles="$maven_profiles,maxcompute"
fi

script_dir=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(cd "$script_dir/.." && pwd)
native_dir=$repo_root/native
stage_dir=$native_dir/target/universal

host_platform() {
  case "$(uname -s)" in
    Linux) printf '%s\n' linux ;;
    Darwin) printf '%s\n' darwin ;;
    *) echo "unsupported host operating system: $(uname -s)" >&2; exit 69 ;;
  esac
}

host_architecture() {
  case "$(uname -m)" in
    x86_64|amd64) printf '%s\n' x86_64 ;;
    arm64|aarch64) printf '%s\n' aarch64 ;;
    *) echo "unsupported host architecture: $(uname -m)" >&2; exit 69 ;;
  esac
}

native_package() {
  case "$1" in
    core) native_package_name=streamfusion; native_library=streamfusion ;;
    *) native_package_name=streamfusion-$1; native_library=streamfusion_$1 ;;
  esac
}

build_target_libraries() {
  if [ "$flink_line" = 1.18 ]; then
    (cd "$native_dir" && cargo build --locked --release --lib \
      --manifest-path hudi/Cargo.toml --target-dir "$native_dir/target/release-staging" "$@")
  fi
  for build_extension in $native_extensions; do
    [ "$build_extension" != hudi ] || continue
    native_package "$build_extension"
    set -- "$@" -p "$native_package_name"
  done
  (cd "$native_dir" && cargo build --release --lib --features mimalloc \
    --target-dir "$native_dir/target/release-staging" "$@")
}

stage_host_library() {
  extension=$1
  platform=$(host_platform)
  architecture=$(host_architecture)
  case "$platform" in
    linux) suffix=so ;;
    darwin) suffix=dylib ;;
  esac

  native_package "$extension"
  library=lib${native_library}.$suffix
  stage_native_library \
    "$extension" "$platform" "$architecture" \
    "$native_dir/target/release-staging/release/$library"
}

stage_darwin_library() {
  extension=$1
  target=$2
  architecture=$3
  native_package "$extension"
  library=lib${native_library}.dylib

  stage_native_library \
    "$extension" darwin "$architecture" \
    "$native_dir/target/release-staging/$target/release/$library"
}

stage_darwin_libraries() {
  [ "$(host_platform)" = darwin ] || {
    echo "A universal release must be assembled on macOS so both Darwin and Linux payloads are deterministic; use --linux-only for a Linux deployment build." >&2
    exit 69
  }
  command -v rustup >/dev/null 2>&1 || {
    echo "rustup is required to install the two macOS release targets." >&2
    exit 69
  }
  rustup target add aarch64-apple-darwin x86_64-apple-darwin
  for target_and_architecture in aarch64-apple-darwin:aarch64 x86_64-apple-darwin:x86_64; do
    target=${target_and_architecture%:*}
    architecture=${target_and_architecture#*:}
    build_target_libraries --target "$target"
    for extension in $native_extensions; do
      stage_darwin_library "$extension" "$target" "$architecture"
    done
  done
}

stage_linux_libraries() {
  platform=$1
  architecture=$2
  image=streamfusion-native-release-$architecture
  container=

  cleanup_container() {
    if [ -n "$container" ]; then
      docker rm --force "$container" >/dev/null 2>&1 || true
    fi
  }

  trap cleanup_container EXIT HUP INT TERM
  include_hudi=false
  [ "$flink_line" != 1.18 ] || include_hudi=true
  docker build --platform "$platform" --tag "$image" --build-arg "INCLUDE_HUDI=$include_hudi" \
    --file "$repo_root/docker/native-release.Dockerfile" "$native_dir"
  container=$(docker create --platform "$platform" "$image")
  for extension in $native_extensions; do
    case "$extension" in
      core)
        destination_directory=$stage_dir/linux/$architecture
        destination_library=libstreamfusion.so
        ;;
      *)
        destination_directory=$stage_dir/$extension/linux/$architecture
        destination_library=libstreamfusion_$extension.so
        ;;
    esac
    mkdir -p "$destination_directory"
    docker cp "$container:/workspace/out/$extension/$destination_library" \
      "$destination_directory/$destination_library"
  done
  cleanup_container
  container=
  trap - EXIT HUP INT TERM
}

stage_native_library() {
  extension=$1
  platform=$2
  architecture=$3
  source_library=$4
  case "$extension" in
    core)
      destination_directory=$stage_dir/$platform/$architecture
      destination_library=$(basename "$source_library")
      ;;
    *)
      destination_directory=$stage_dir/$extension/$platform/$architecture
      case "$platform" in
        linux) destination_library=libstreamfusion_$extension.so ;;
        darwin) destination_library=libstreamfusion_$extension.dylib ;;
      esac
      ;;
  esac
  mkdir -p "$destination_directory"
  cp "$source_library" "$destination_directory/$destination_library"
  if [ "$extension" != core ]; then
    assert_exports_only_its_own_entry_points "$destination_directory/$destination_library"
  fi
}

# The JVM binds a native method to whichever loaded library exports its symbol, so an extension
# library that also exported the core class's entry points could capture some of them and split the
# core's state between two libraries. Separate Cargo packages own these exports; check the
# linked artifacts as well as the compile-time dependency boundaries.
assert_exports_only_its_own_entry_points() {
  library=$1
  if nm -g "$library" 2>/dev/null | grep -q ' _\{0,1\}Java_tech_streamfusion_Native_'; then
    echo "$library exports core entry points; check its package dependencies" >&2
    exit 70
  fi
}

rm -rf "$stage_dir"
mkdir -p "$stage_dir"
if [ "$host_only" = true ]; then
  build_target_libraries
  for extension in $native_extensions; do
    stage_host_library "$extension"
  done
else
  command -v docker >/dev/null 2>&1 || {
    echo "Docker is required to build the Linux release libraries." >&2
    exit 69
  }
  stage_linux_libraries linux/amd64 x86_64
  stage_linux_libraries linux/arm64 aarch64
  if [ "$linux_only" = false ]; then
    stage_darwin_libraries
  fi
fi

# Resource copying is additive, so a non-clean package can retain a native library from an older
# platform build. A release always starts from empty Java output directories. The release profile
# builds the same source and javadoc attachments as the publish workflow, unsigned, so attachment
# failures surface here instead of on the release runner.
(cd "$repo_root" && mvn clean package "-P$maven_profiles" -Dgpg.skip=true -DskipTests)

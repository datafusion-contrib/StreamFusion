"""Prewarm checksum-pinned Maven Wrapper distributions from official release sources."""

import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import tempfile
import zipfile


def specification(command):
    wrapper = Path(command[0]).resolve()
    if wrapper.name != "mvnw" or os.environ.get("MVNW_REPOURL"):
        return None
    try:
        script = wrapper.read_text()
        properties = wrapper.parent / ".mvn/wrapper/maven-wrapper.properties"
        values = dict((key.strip(), value.strip()) for key, value in
                      (line.split("=", 1) for line in properties.read_text().splitlines()
                       if "=" in line and not line.lstrip().startswith("#")))
    except OSError:
        return None
    if "hash string like Java String::hashCode" not in script \
            or '${distributionUrlNameMain-}/$(hash_string "$distributionUrl")' not in script:
        return None
    url = values.get("distributionUrl", "").replace("\\:", ":")
    version = re.fullmatch(
        r"https://(?:repo\.maven\.apache\.org|repo1\.maven\.org)/maven2/"
        r"org/apache/maven/apache-maven/(\d+\.\d+\.\d+)/apache-maven-\1-bin\.zip", url)
    checksum = values.get("distributionSha256Sum", "")
    if not version or not re.fullmatch(r"[0-9a-fA-F]{64}", checksum):
        return None
    value = 0
    for char in url:
        value = (31 * value + ord(char)) % 4294967296
    distribution = "apache-maven-" + version.group(1)
    home = Path(os.environ.get("MAVEN_USER_HOME", Path.home() / ".m2"))
    cache = home / "wrapper/dists" / distribution / f"{value:x}"
    return url, version.group(1), checksum.lower(), distribution, cache


def prepare(command):
    info = specification(command)
    if info is None:
        return False
    url, version, checksum, distribution, cache = info
    executable = cache / "bin/mvn"
    if executable.is_file() and os.access(executable, os.X_OK):
        return True
    cache.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="maven-distribution-", dir=cache.parent) as directory:
        staged = Path(directory)
        archive = staged / "distribution.zip"
        other = url.replace("https://repo.maven.apache.org", "https://repo1.maven.org") \
            if url.startswith("https://repo.maven.apache.org/") \
            else url.replace("https://repo1.maven.org", "https://repo.maven.apache.org")
        archived = (f"https://archive.apache.org/dist/maven/maven-3/{version}/binaries/"
                    f"{distribution}-bin.zip")
        downloaded = False
        for source, timeout in ((url, 180), (other, 180), (archived, 900)):
            print(f"Preparing checksum-pinned Maven {version} from {source}", flush=True)
            try:
                result = subprocess.run(
                    ["curl", "--fail", "--location", "--silent", "--show-error",
                     "--connect-timeout", "10", "--max-time", str(timeout), "--retry", "1",
                     "--retry-max-time", str(timeout), "--output", str(archive), source],
                    capture_output=True, text=True, timeout=timeout + 20)
            except (OSError, subprocess.TimeoutExpired) as error:
                print(f"Maven distribution download failed: {error}", flush=True)
                continue
            if result.returncode:
                print(f"Maven distribution download failed (exit {result.returncode}): "
                      + result.stderr.strip(), flush=True)
                continue
            downloaded = True
            break
        if not downloaded:
            return False
        if hashlib.sha256(archive.read_bytes()).hexdigest() != checksum:
            raise ValueError("Apache Maven distribution does not match the wrapper's pinned SHA-256")
        with zipfile.ZipFile(archive) as package:
            for entry in package.infolist():
                path = PurePosixPath(entry.filename)
                if path.is_absolute() or ".." in path.parts or "\\" in entry.filename \
                        or not path.parts or path.parts[0] != distribution \
                        or stat.S_ISLNK(entry.external_attr >> 16):
                    raise ValueError("Unsafe Maven distribution archive member: " + entry.filename)
            package.extractall(staged)
            for entry in package.infolist():
                permissions = (entry.external_attr >> 16) & 0o777
                if permissions:
                    (staged / entry.filename).chmod(permissions)
        binary = staged / distribution / "bin/mvn"
        if not binary.is_file():
            raise ValueError("Maven distribution has no executable")
        binary.chmod(0o755)
        (staged / distribution / "mvnw.url").write_text(url + "\n")
        (staged / distribution).replace(cache)
    return True

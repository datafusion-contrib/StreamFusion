"""Standalone Maven fixtures retain managed versions and use isolated repositories."""

import copy
import os
from pathlib import Path
import xml.etree.ElementTree as ET


ROOT = Path(__file__).resolve().parents[3]
NS = {"m": "http://maven.apache.org/POM/4.0.0"}


def precompiled_profile():
    parent = ET.parse(ROOT / "pom.xml")
    profile = copy.deepcopy(next(p for p in parent.findall("m:profiles/m:profile", NS)
                                 if p.findtext("m:id", namespaces=NS) == "ci-precompiled-java"))
    managed = parent.findall("m:build/m:pluginManagement/m:plugins/m:plugin", NS)
    for plugin in profile.findall("m:build/m:plugins/m:plugin", NS):
        if plugin.find("m:version", NS) is None:
            match = next(p for p in managed
                         if all(p.findtext("m:" + field, namespaces=NS)
                                == plugin.findtext("m:" + field, namespaces=NS)
                                for field in ("groupId", "artifactId")))
            ET.SubElement(plugin, "version").text = match.findtext("m:version", namespaces=NS)
    for element in profile.iter():
        element.tag = element.tag.split("}")[-1]
    return profile


def settings(directory):
    seed = os.environ.get("SF_RUNTIME_TEST_MAVEN_SEED")
    if not seed:
        return ROOT / "dev/flink-suite/settings.xml"
    seed = Path(seed).resolve()
    if not seed.is_dir():
        raise ValueError(f"Missing shared Maven fixture cache: {seed}")
    document = ET.Element("settings")
    mirror = ET.SubElement(ET.SubElement(document, "mirrors"), "mirror")
    ET.SubElement(mirror, "id").text = "central"
    ET.SubElement(mirror, "mirrorOf").text = "*"
    ET.SubElement(mirror, "url").text = seed.as_uri()
    path = Path(directory) / "maven-fixture-settings.xml"
    ET.ElementTree(document).write(path, encoding="utf-8")
    return path


def arguments(directory):
    configuration = str(settings(directory))
    return ["-s", configuration, "-gs", configuration,
            "-Dmaven.repo.local=" + str(Path(directory) / "m2")]

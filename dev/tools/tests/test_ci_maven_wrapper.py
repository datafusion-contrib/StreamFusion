"""Pinned wrapper recovery retains the vendor checksum and original distribution cache."""

import hashlib
import io
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from dev.tools.ci import maven_wrapper


class MavenWrapperTest(unittest.TestCase):
    def fixture(self, root, member="apache-maven-3.8.6/bin/mvn"):
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as package:
            entry = zipfile.ZipInfo(member)
            entry.external_attr = 0o100755 << 16
            package.writestr(entry, "#!/bin/sh\nprintf 'Apache Maven 3.8.6\\n'\n")
        data = archive.getvalue()
        wrapper = root / "mvnw"
        wrapper.write_text('# hash string like Java String::hashCode\n'
                           '${distributionUrlNameMain-}/$(hash_string "$distributionUrl")\n')
        properties = root / ".mvn/wrapper/maven-wrapper.properties"
        properties.parent.mkdir(parents=True)
        url = ('https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.8.6/'
               'apache-maven-3.8.6-bin.zip')
        properties.write_text(f'distributionUrl={url}\n'
                              f'distributionSha256Sum={hashlib.sha256(data).hexdigest()}\n')
        return wrapper, properties, data

    def download(self, data):
        def run(command, **options):
            self.assertEqual('curl', command[0])
            self.assertIn(command[-1], (
                'https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.8.6/apache-maven-3.8.6-bin.zip',
                'https://repo1.maven.org/maven2/org/apache/maven/apache-maven/3.8.6/apache-maven-3.8.6-bin.zip',
                'https://archive.apache.org/dist/maven/maven-3/3.8.6/binaries/apache-maven-3.8.6-bin.zip'))
            self.assertNotIn('--insecure', command)
            Path(command[command.index('--output') + 1]).write_bytes(data)
            return subprocess.CompletedProcess(command, 0, '', '')
        return run

    def test_verified_distribution_prewarm_is_reused_without_changing_vendor_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            wrapper, properties, data = self.fixture(root)
            original = wrapper.read_bytes(), properties.read_bytes()
            with patch.dict(os.environ, {'MAVEN_USER_HOME': str(root / 'home')}, clear=True), \
                    patch.object(maven_wrapper.subprocess, 'run', side_effect=self.download(data)) as run:
                self.assertTrue(maven_wrapper.prepare([str(wrapper)]))
                _, _, _, _, cache = maven_wrapper.specification([str(wrapper)])
                self.assertEqual(1, run.call_count)
                self.assertTrue(os.access(cache / 'bin/mvn', os.X_OK))
                self.assertEqual('https://repo.maven.apache.org/maven2/org/apache/maven/'
                                 'apache-maven/3.8.6/apache-maven-3.8.6-bin.zip',
                                 (cache / 'mvnw.url').read_text().strip())
                self.assertTrue(maven_wrapper.prepare([str(wrapper)]))
                self.assertEqual(1, run.call_count)
            self.assertEqual(original, (wrapper.read_bytes(), properties.read_bytes()))

    def test_bad_checksum_never_publishes_a_wrapper_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            wrapper, _, _ = self.fixture(root)
            with patch.dict(os.environ, {'MAVEN_USER_HOME': str(root / 'home')}, clear=True), \
                    patch.object(maven_wrapper.subprocess, 'run', side_effect=self.download(b'corrupt')):
                cache = maven_wrapper.specification([str(wrapper)])[-1]
                with self.assertRaisesRegex(ValueError, 'pinned SHA-256'):
                    maven_wrapper.prepare([str(wrapper)])
                self.assertFalse(cache.exists())

    def test_apache_archive_fallback_retains_the_original_pinned_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            wrapper, _, data = self.fixture(root)
            sources = []
            def download(command, **options):
                sources.append(command[-1])
                if len(sources) < 3:
                    return subprocess.CompletedProcess(command, 22, '', 'HTTP 429')
                return self.download(data)(command, **options)
            with patch.dict(os.environ, {'MAVEN_USER_HOME': str(root / 'home')}, clear=True), \
                    patch.object(maven_wrapper.subprocess, 'run', side_effect=download):
                self.assertTrue(maven_wrapper.prepare([str(wrapper)]))
                cache = maven_wrapper.specification([str(wrapper)])[-1]
                self.assertTrue((cache / 'bin/mvn').is_file())
            self.assertEqual(3, len(sources))
            self.assertTrue(sources[-1].startswith('https://archive.apache.org/'))

    def test_verified_archive_cannot_escape_its_distribution_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            wrapper, _, data = self.fixture(root, 'apache-maven-3.8.6/../../outside')
            with patch.dict(os.environ, {'MAVEN_USER_HOME': str(root / 'home')}, clear=True), \
                    patch.object(maven_wrapper.subprocess, 'run', side_effect=self.download(data)):
                with self.assertRaisesRegex(ValueError, 'Unsafe Maven distribution'):
                    maven_wrapper.prepare([str(wrapper)])
            self.assertFalse((root / 'outside').exists())

    def test_custom_wrapper_repository_is_not_replaced(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            wrapper, _, _ = self.fixture(root)
            with patch.dict(os.environ, {'MVNW_REPOURL': 'https://custom.example'}, clear=True), \
                    patch.object(maven_wrapper.subprocess, 'run') as run:
                self.assertFalse(maven_wrapper.prepare([str(wrapper)]))
                run.assert_not_called()


if __name__ == '__main__':
    unittest.main()

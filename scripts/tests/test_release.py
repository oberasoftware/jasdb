"""Local Git-only regression checks for Jenkins integration; no external credentials."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
import uuid
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('release', Path(__file__).parents[1] / 'ci/prepare_review.py')
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)


class ReleaseTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.before = Path.cwd()
        self.root = Path(self.temp.name)
        self.remote = self.root / 'remote.git'
        self.work = self.root / 'work'
        self.git('init', '--bare', str(self.remote), cwd=self.root)
        self.git('clone', str(self.remote), str(self.work), cwd=self.root)
        os.chdir(self.work)
        self.git('config', 'user.name', 'Fixture')
        self.git('config', 'user.email', 'fixture@example.test')
        self.git('checkout', '-b', 'master')
        self.commit('base.txt', 'base')
        self.git('push', 'origin', 'master')
        self.base = self.git('rev-parse', 'HEAD')
        self.branch = 'orchestrator/work-' + str(uuid.uuid4()) + '/' + str(uuid.uuid4())
        self.git('checkout', '-b', self.branch)
        self.commit('review.txt', 'reviewed')
        self.reviewed = self.git('rev-parse', 'HEAD')
        self.git('push', 'origin', self.branch)
        self.git('checkout', 'master')
        self.delivery = str(uuid.uuid4())

    def tearDown(self):
        os.chdir(self.before)
        self.temp.cleanup()

    def git(self, *args, cwd=None):
        return subprocess.check_output(['git', *args], cwd=cwd, text=True, stderr=subprocess.DEVNULL).strip()

    def commit(self, path, text):
        Path(path).write_text(text)
        self.git('add', path)
        self.git('commit', '-m', 'Fixture change')

    def test_exact_change_preserves_newer_target_and_retries_without_duplicate(self):
        self.commit('other.txt', 'newer work')
        self.git('push', 'origin', 'master')
        result = release.prepare(self.delivery, self.branch, self.reviewed)
        self.assertEqual('newer work', Path('other.txt').read_text())
        self.assertEqual('reviewed', Path('review.txt').read_text())
        release.integrate()
        self.assertEqual(result['commit'], self.git('ls-remote', 'origin', 'refs/heads/master').split()[0])
        again = release.prepare(self.delivery, self.branch, self.reviewed)
        self.assertEqual(result['commit'], again['commit'])

    def test_concurrent_target_change_is_not_overwritten(self):
        release.prepare(self.delivery, self.branch, self.reviewed)
        other = self.root / 'other'
        self.git('clone', str(self.remote), str(other))
        self.git('-C', str(other), 'config', 'user.name', 'Fixture')
        self.git('-C', str(other), 'config', 'user.email', 'fixture@example.test')
        (other / 'newer.txt').write_text('newer')
        self.git('-C', str(other), 'add', '.')
        self.git('-C', str(other), 'commit', '-m', 'Concurrent update')
        self.git('-C', str(other), 'push', 'origin', 'master')
        with self.assertRaises(ValueError):
            release.integrate()

    def test_verification_does_not_integrate_and_rejects_wrong_identity(self):
        with patch.dict(os.environ, {'REVIEW_COMMIT': self.base, 'DELIVERY_ID': self.delivery}):
            release.verify_only()
        self.assertEqual(self.base, self.git('ls-remote', 'origin', 'refs/heads/master').split()[0])
        self.assertEqual(self.base, json.loads(Path('.ci-review.json').read_text())['commit'])
        with self.assertRaises(ValueError):
            release.prepare(self.delivery, self.branch, self.base)
        with self.assertRaises(ValueError):
            release.prepare(self.delivery, 'master', self.reviewed)

    def test_build_without_parameters_verifies_current_master(self):
        self.commit('latest.txt', 'latest master')
        self.git('push', 'origin', 'master')
        latest = self.git('rev-parse', 'HEAD')
        with patch.dict(os.environ, {}, clear=True):
            release.main()
        receipt = json.loads(Path('.ci-review.json').read_text())
        self.assertEqual(latest, receipt['commit'])
        self.assertEqual('', receipt['delivery'])
        self.assertEqual(latest, self.git('ls-remote', 'origin', 'refs/heads/master').split()[0])

    def test_orchestrator_parameters_prepare_and_integrate_review(self):
        parameters = {'DELIVERY_ID': self.delivery, 'REVIEW_BRANCH': self.branch,
                      'REVIEW_COMMIT': self.reviewed, 'TARGET_BRANCH': 'master', 'VERIFY_ONLY': 'false'}
        with patch.dict(os.environ, parameters, clear=True):
            release.main()
        receipt = json.loads(Path('.ci-review.json').read_text())
        self.assertEqual(self.reviewed, receipt['reviewCommit'])
        self.assertEqual(self.base, self.git('ls-remote', 'origin', 'refs/heads/master').split()[0])
        with patch.dict(os.environ, {'INTEGRATE_REVIEW': 'true'}, clear=True):
            release.main()
        self.assertEqual(receipt['commit'], self.git('ls-remote', 'origin', 'refs/heads/master').split()[0])

    def test_incomplete_or_invalid_requests_do_not_modify_master(self):
        for parameters in ({'VERIFY_ONLY': 'false'}, {'VERIFY_ONLY': 'invalid'}, {'TARGET_BRANCH': 'other'}):
            with self.subTest(parameters=parameters), patch.dict(os.environ, parameters, clear=True):
                with self.assertRaises(ValueError):
                    release.main()
        self.assertEqual(self.base, self.git('ls-remote', 'origin', 'refs/heads/master').split()[0])


if __name__ == '__main__':
    unittest.main()

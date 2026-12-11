#!/usr/bin/env python3
"""Prepare one accepted snapshot on current master; never force-push or resolve conflicts."""
import json
import os
from pathlib import Path
import re
import subprocess
import uuid


def git(*args, check=True):
    return subprocess.run(['git', '-c', 'core.hooksPath=/dev/null', *args], check=check, text=True, capture_output=True)


def prepare(delivery, branch, commit):
    if str(uuid.UUID(delivery)) != delivery or not re.fullmatch(r'orchestrator/work-[a-f0-9-]{36}/[a-f0-9-]{36}', branch):
        raise ValueError('Invalid accepted change identity or branch')
    if not re.fullmatch(r'[a-f0-9]{40}', commit):
        raise ValueError('Invalid accepted commit')
    git('fetch', 'origin', 'refs/heads/master', 'refs/heads/' + branch)
    actual = git('ls-remote', '--exit-code', 'origin', 'refs/heads/' + branch).stdout.split()[0]
    if actual != commit:
        raise ValueError('The published branch no longer matches the accepted commit')
    parents = git('rev-list', '--parents', '-n', '1', commit).stdout.split()
    if len(parents) != 2:
        raise ValueError('An accepted snapshot must be one ordinary commit')
    base = parents[1]
    target = git('rev-parse', 'origin/master').stdout.strip()
    git('merge-base', '--is-ancestor', base, target)
    git('checkout', '--detach', target)
    # A previous build may have merged successfully before deployment failed.
    contained = git('merge-base', '--is-ancestor', commit, target, check=False).returncode == 0
    equivalent = git('cherry', target, commit, base).stdout.startswith('- ')
    if not contained and not equivalent:
        outcome = git('-c', 'user.name=Agent Orchestrator', '-c', 'user.email=orchestrator@localhost', 'cherry-pick', commit, check=False)
        if outcome.returncode:
            git('cherry-pick', '--abort', check=False)
            raise ValueError('The accepted changes conflict with current master. Ask the agent to update them and review again.')
    result = {'delivery': delivery, 'reviewBranch': branch, 'reviewCommit': commit, 'base': base,
              'targetBefore': target, 'commit': git('rev-parse', 'HEAD').stdout.strip()}
    Path('.ci-review.json').write_text(json.dumps(result, indent=2) + '\n')
    return result


def integrate():
    review = json.loads(Path('.ci-review.json').read_text())
    head = git('rev-parse', 'HEAD').stdout.strip()
    if head != review['commit']:
        raise ValueError('The tested source changed before integration')
    actual = git('ls-remote', '--exit-code', 'origin', 'refs/heads/master').stdout.split()[0]
    if actual == head:
        return
    if actual != review['targetBefore']:
        raise ValueError('Master changed while checks ran. Accept again to rebuild against current master.')
    # Ordinary fast-forward push: a concurrent master update is rejected by Git.
    git('push', 'origin', 'HEAD:refs/heads/master')


def verify_only():
    commit = os.environ.get('REVIEW_COMMIT') or git('rev-parse', 'origin/master').stdout.strip()
    delivery = os.environ.get('DELIVERY_ID', '')
    if delivery and str(uuid.UUID(delivery)) != delivery:
        raise ValueError('Invalid test request identity')
    if not re.fullmatch(r'[a-f0-9]{40}', commit):
        raise ValueError('Invalid test commit')
    git('merge-base', '--is-ancestor', commit, 'origin/master')
    git('checkout', '--detach', commit)
    Path('.ci-review.json').write_text(json.dumps({'delivery': delivery, 'reviewCommit': commit, 'commit': commit}))


def main():
    if os.environ.get('TARGET_BRANCH', 'master') != 'master':
        raise ValueError('This pipeline only integrates the master branch')
    if os.environ.get('INTEGRATE_REVIEW') == 'true':
        integrate()
    else:
        verify = os.environ.get('VERIFY_ONLY', 'true').lower()
        if verify not in ('true', 'false'):
            raise ValueError('VERIFY_ONLY must be true or false')
        if verify == 'true':
            verify_only()
        else:
            required = ('DELIVERY_ID', 'REVIEW_BRANCH', 'REVIEW_COMMIT')
            if any(not os.environ.get(name) for name in required):
                raise ValueError('Accepted builds require DELIVERY_ID, REVIEW_BRANCH and REVIEW_COMMIT')
            prepare(*(os.environ[name] for name in required))


if __name__ == '__main__':
    main()

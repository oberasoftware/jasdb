pipeline {
    agent none
    options {
        timestamps()
        disableConcurrentBuilds()
        skipDefaultCheckout(true)
        skipStagesAfterUnstable()
        timeout(time: 90, unit: 'MINUTES')
        buildDiscarder(logRotator(numToKeepStr: '15', artifactNumToKeepStr: '5'))
    }
    parameters {
        string(name: 'DELIVERY_ID', defaultValue: '', description: 'Orchestrator acceptance or connection-check ID.')
        string(name: 'REVIEW_COMMIT', defaultValue: '', description: 'Exact reviewed source; empty uses master for a manual test.')
        string(name: 'REVIEW_BRANCH', defaultValue: '', description: 'Immutable accepted Orchestrator branch.')
        string(name: 'TARGET_BRANCH', defaultValue: 'master', description: 'This pipeline supports master only.')
        booleanParam(name: 'FULL_STRESS', defaultValue: false, description: 'Run the original original large fixtures; normal CI uses 500 entities with all scenarios and assertions.')
        booleanParam(name: 'VERIFY_ONLY', defaultValue: true, description: 'Test and archive artifacts without merging changes or publishing externally.')
    }
    stages {
        stage('Prepare exact source') {
            agent { label 'built-in' }
            steps {
                deleteDir()
                checkout scm
                sh 'cp scripts/ci/prepare_review.py .ci-helper.py; python3 .ci-helper.py'
                stash name: 'jasdb-source', includes: '**/*', excludes: '**/target/**,.ci-home/**', useDefaultExcludes: false
            }
            post { always { deleteDir() } }
        }
        stage('Java 25 build and tests') {
            agent { label 'finance-build' }
            steps {
                deleteDir()
                unstash 'jasdb-source'
                sh '''#!/bin/bash
set -euo pipefail
image=maven:3.9.12-eclipse-temurin-25@sha256:4f82a03a7d6679281952d628131299b1be88d7030a49c6a2b7d2ba2642e44e3e
mkdir -p .ci-home
test_args=()
if [[ "${FULL_STRESS:-false}" != true ]]; then test_args=(-Djasdb.test.entities=500 -Djasdb.test.query.entities=500); fi
trap 'rm -rf .ci-home' EXIT
docker run --rm --user "$(id -u):$(id -g)" --cpus=2 --memory=4g --memory-swap=4g \
  --read-only --cap-drop=ALL --security-opt=no-new-privileges --pids-limit=1024 \
  --tmpfs /tmp:rw,nosuid,nodev,size=512m --mount "type=bind,src=$PWD,dst=/workspace" \
  --mount "type=bind,src=$PWD/.git,dst=/workspace/.git,readonly" \
  --mount "type=bind,src=$PWD/.ci-home,dst=/agent-home" \
  --env HOME=/agent-home --env 'MAVEN_CONFIG=/agent-home/.m2' \
  --env 'MAVEN_OPTS=-Xmx512m -Duser.home=/agent-home -XX:ActiveProcessorCount=2' \
  --workdir /workspace --entrypoint mvn "$image" -B -ntp -Dmaven.repo.local=/agent-home/.m2/repository "${test_args[@]}" clean verify
python3 - <<'PY'
import hashlib,json,os
from pathlib import Path
review=json.loads(Path('.ci-review.json').read_text())
artifacts=[]
for p in sorted(Path('.').glob('**/target/*')):
    if p.is_file() and p.suffix in ('.jar','.zip'):
        artifacts.append({'path':p.as_posix(),'sha256':hashlib.sha256(p.read_bytes()).hexdigest()})
if not artifacts:raise SystemExit('No release artifacts were produced')
review.update(repository='https://github.com/oberasoftware/jasdb',targetBranch='master',buildNumber=int(os.environ['BUILD_NUMBER']),
              verifyOnly=os.environ.get('VERIFY_ONLY','true')=='true',integrated=False,status='BUILT',artifacts=artifacts)
Path('target').mkdir(exist_ok=True)
Path('target/orchestrator-release.json').write_text(json.dumps(review,indent=2)+'\n')
PY
'''
                stash name: 'jasdb-receipt', includes: 'target/orchestrator-release.json'
                archiveArtifacts artifacts: '**/target/*.jar,**/target/*.zip', fingerprint: true
            }
            post {
                always { junit allowEmptyResults: false, testResults: '**/target/surefire-reports/*.xml' }
                cleanup { deleteDir() }
            }
        }
        stage('Integrate verified change') {
            agent { label 'built-in' }
            steps {
                deleteDir()
                unstash 'jasdb-source'
                unstash 'jasdb-receipt'
                script {
                    if (params.VERIFY_ONLY == false) {
                        withEnv(['INTEGRATE_REVIEW=true']) { sh 'python3 .ci-helper.py' }
                    }
                }
                sh '''python3 - <<'PY'
import json,os
from pathlib import Path
p=Path('target/orchestrator-release.json');r=json.loads(p.read_text())
r.update(status='VERIFIED',integrated=os.environ.get('VERIFY_ONLY','true')!='true')
p.write_text(json.dumps(r,indent=2)+'\n')
PY'''
                archiveArtifacts artifacts: 'target/orchestrator-release.json', fingerprint: true
            }
            post { always { deleteDir() } }
        }
    }
}

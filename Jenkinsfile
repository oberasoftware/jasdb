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
    triggers {
        pollSCM('H/15 * * * *')
        cron('@midnight')
    }
    environment {
        DELIVERY_ID = ''
        REVIEW_COMMIT = ''
        REVIEW_BRANCH = ''
        TARGET_BRANCH = 'master'
        VERIFY_ONLY = 'true'
    }
    stages {
        stage('Prepare exact source') {
            agent { label 'built-in' }
            steps {
                deleteDir()
                checkout scm
                stash name: 'ci-checks', includes: 'scripts/ci/check-build.sh,testing/jasdb-coverage/check.py'
                sh 'python3 -B -m unittest discover -s scripts/tests -v'
                sh 'cp scripts/ci/prepare_review.py .ci-helper.py; python3 .ci-helper.py'
                stash name: 'jasdb-source', includes: '**/*', excludes: '**/target/**,.ci-home/**', useDefaultExcludes: false
            }
            post { always { deleteDir() } }
        }
        stage('Java 25 build and tests') {
            agent { label 'finance-build' }
            steps {
                deleteDir()
                dir('ci-checks') { unstash 'ci-checks' }
                dir('source') {
                    unstash 'jasdb-source'
                    sh 'bash ../ci-checks/scripts/ci/check-build.sh'
                    sh '''python3 - <<'PY'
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
Path('target/orchestrator-release.json').write_text(json.dumps(review,indent=2)+chr(10))
PY
'''
                    stash name: 'jasdb-receipt', includes: 'target/orchestrator-release.json'
                    archiveArtifacts artifacts: '**/target/*.jar,**/target/*.zip', fingerprint: true
                }
            }
            post {
                always {
                    dir('source') {
                        archiveArtifacts artifacts: 'testing/jasdb-coverage/target/site/jacoco-aggregate/**,target/dependency-check-report.html', allowEmptyArchive: true
                        junit allowEmptyResults: false, testResults: '**/target/surefire-reports/*.xml'
                    }
                }
                cleanup { deleteDir() }
            }
        }
        stage('Publish verified build') {
            agent { label 'built-in' }
            steps {
                deleteDir()
                unstash 'jasdb-source'
                unstash 'jasdb-receipt'
                sh '''python3 - <<'PY'
import json,os
from pathlib import Path
p=Path('target/orchestrator-release.json');r=json.loads(p.read_text())
r.update(status='VERIFIED',integrated=os.environ.get('VERIFY_ONLY','true')!='true')
p.write_text(json.dumps(r,indent=2)+chr(10))
PY'''
                archiveArtifacts artifacts: 'target/orchestrator-release.json', fingerprint: true
            }
            post { always { deleteDir() } }
        }
    }
}

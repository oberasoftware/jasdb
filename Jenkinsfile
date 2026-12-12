pipeline {
    agent any

    tools {
        maven "MVN3"
    }

    stages {
        stage('Console tests') {
            steps {
                dir('jasdb_console') {
                    sh 'npm ci && npm test && npm audit'
                }
            }
        }
        stage('Test and package') {
            steps {
                sh 'mvn -B -ntp -Pcoverage clean install'
            }
            post {
                always {
                    junit '**/target/surefire-reports/TEST-*.xml'
                }
                success {
                    archiveArtifacts '**/target/*.jar, jasdb_assembly/target/*.zip, testing/jasdb-coverage/target/site/jacoco-aggregate/**'
                }
            }
        }
        stage('Coverage target') {
            steps {
                catchError(buildResult: 'FAILURE', stageResult: 'FAILURE') {
                    sh 'python3 testing/jasdb-coverage/check.py testing/jasdb-coverage/target/site/jacoco-aggregate/jacoco.xml'
                }
            }
        }
        stage('Dependency scan') {
            steps {
                catchError(buildResult: 'FAILURE', stageResult: 'FAILURE') {
                    sh 'mvn -B -ntp org.owasp:dependency-check-maven:13.0.0:aggregate -DfailBuildOnCVSS=7'
                }
            }
            post {
                always {
                    archiveArtifacts artifacts: 'target/dependency-check-report.html', allowEmptyArchive: true
                }
            }
        }
        stage('Docker smoke test') {
            steps {
                sh '''
                    set -eu
                    docker build --pull -t "jasdb:ci-$BUILD_NUMBER" .
                    container=$(docker run -d -p 127.0.0.1::7050 "jasdb:ci-$BUILD_NUMBER")
                    trap 'docker rm -fv "$container" >/dev/null' EXIT
                    address=$(docker port "$container" 7050/tcp)
                    curl --fail --silent --show-error --retry 30 --retry-connrefused --retry-delay 1 "http://$address/Instances" >/dev/null
                    docker exec "$container" sh -ec 'test "$(id -u)" = 10001 && test -w "$JASDB_HOME"'
                '''
            }
        }
    }
}

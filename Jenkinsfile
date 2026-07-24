pipeline {
    agent any

    environment {
        DEPLOY_DIR = '/opt/services/byz-events'
        BINARY_NAME = 'byz-events'
        SUPERVISOR_PROGRAM = 'byz-events'
    }

    stages {
        stage('Build') {
            steps {
                sh '''
                    set -e
                    go version
                    CGO_ENABLED=0 go build -o "${BINARY_NAME}" .
                    test -x "./${BINARY_NAME}"
                '''
            }
        }

        stage('Deploy') {
            steps {
                sh '''
                    set -e
                    sudo mkdir -p "${DEPLOY_DIR}"
                    # Stop first so cp can overwrite the running ELF (avoids ETXTBSY).
                    sudo supervisorctl stop "${SUPERVISOR_PROGRAM}" || true
                    # Also stop legacy Java process name if still present.
                    sudo supervisorctl stop events-service || true
                    sudo cp "./${BINARY_NAME}" "${DEPLOY_DIR}/${BINARY_NAME}"
                    sudo chmod 755 "${DEPLOY_DIR}/${BINARY_NAME}"
                    sudo chown root:root "${DEPLOY_DIR}/${BINARY_NAME}"
                    if [ -f ./start.sh ]; then
                        sudo cp ./start.sh "${DEPLOY_DIR}/start.sh"
                        sudo chmod 755 "${DEPLOY_DIR}/start.sh"
                        sudo chown root:root "${DEPLOY_DIR}/start.sh"
                    fi
                    sudo supervisorctl reread
                    sudo supervisorctl update "${SUPERVISOR_PROGRAM}" || true
                    sudo supervisorctl start "${SUPERVISOR_PROGRAM}" || sudo supervisorctl restart "${SUPERVISOR_PROGRAM}"
                    sleep 3
                    sudo supervisorctl status "${SUPERVISOR_PROGRAM}" || true
                    curl -sf "http://127.0.0.1:8088/actuator/health" || true
                '''
            }
        }
    }

    post {
        success {
            echo 'byz-events deployed (Go Kafka control plane)'
        }
        failure {
            echo 'Build or deploy failed. Ensure Go is on PATH and sudoers allow deploy.'
        }
    }
}

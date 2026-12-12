#!/bin/sh
set -eu

distribution=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
exec "${JAVA_HOME:?JAVA_HOME must be set}/bin/java" -cp "$distribution/configuration:$distribution/lib/*" \
    -Dcom.sun.management.jmxremote.host=127.0.0.1 -Djava.rmi.server.hostname=127.0.0.1 \
    -Dcom.sun.management.jmxremote.port=9999 -Dcom.sun.management.jmxremote.rmi.port=9999 \
    -Dcom.sun.management.jmxremote.ssl=false -Dcom.sun.management.jmxremote.authenticate=false \
    -Xmx1024m com.oberasoftware.jasdb.service.JasDBMain

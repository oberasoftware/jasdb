#!/bin/sh
set -eu

distribution=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
exec "${JAVA_HOME:?JAVA_HOME must be set}/bin/java" -cp "$distribution/configuration:$distribution/lib/*" com.oberasoftware.jasdb.service.JasDBMain --stop

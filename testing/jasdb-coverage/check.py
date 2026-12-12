"""Check the project-wide counters in a JaCoCo aggregate XML report."""

import sys
import xml.etree.ElementTree as ET

report = ET.parse(sys.argv[1]).getroot()
passed = True
for metric in ("LINE", "BRANCH"):
    counter = report.find(f"./counter[@type='{metric}']")
    if counter is None:
        sys.exit(f"Aggregate report has no {metric} counter")
    covered = int(counter.attrib["covered"])
    missed = int(counter.attrib["missed"])
    print(f"{metric}: {covered} covered, {missed} missed")
    if missed or not covered:
        passed = False

sys.exit(0 if passed else 1)


FNAME_SBOM="sbom.json"
FNAME_SCAN="result_vulnerability_scan.txt"

trivy fs --format cyclonedx --output $FNAME_SBOM .
trivy sbom $FNAME_SBOM > $FNAME_SCAN
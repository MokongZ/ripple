# Read the root project version without requiring Maven to run a packaged demo.
ripple_version=$(awk -F '[<>]' '/^    <version>/ { print $3; exit }' pom.xml)
: "${ripple_version:?Cannot read project version from pom.xml}"

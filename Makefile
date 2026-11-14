.PHONY: all
all: install test

TAG=$(shell ./mvnw help:evaluate -Dexpression=project.version -q -DforceStdout)
# Extra options for the forked test JVMs, e.g. TEST_JVM_ARGS=-Djdk.httpclient.HttpClient.log=frames,errors
TEST_JVM_ARGS ?=
# The JDK running the tests, from the Maven toolchains, e.g. TEST_JDK=17. Empty: the JDK running Maven.
TEST_JDK ?=

.PHONY: help
help:
	@echo "Tileverse - Available targets:"
	@echo ""
	@echo "Build targets:"
	@echo "  clean         - Clean all build artifacts"
	@echo "  compile       - Compile all modules"
	@echo "  package       - Build all modules and create JARs"
	@echo "  install       - Install to local repository"
	@echo ""
	@echo "Code quality targets:"
	@echo "  format        - Format code (Spotless + SortPOM)"
	@echo "  format-java   - Format Java code only (Spotless)"
	@echo "  format-pom    - Sort POM files only"
	@echo "  lint          - Check code formatting without applying changes"
	@echo "  lint-java     - Check Java formatting only"
	@echo "  lint-pom      - Check POM formatting only"
	@echo ""
	@echo "Testing targets:"
	@echo "  test          - Run all tests (unit + integration via verify)"
	@echo "  test-coverage - Run all tests with code coverage report"
	@echo "  test-unit     - Run unit tests only (surefire)"
	@echo "  test-it       - Run integration tests only (failsafe)"
	@echo "  perf-test     - Run performance tests"
	@echo ""
	@echo "Development targets:"
	@echo "  verify        - Run full verification (compile + test + format check)"
	@echo "  dev-setup     - Setup development environment"

.PHONY: clean
clean:
	./mvnw clean

.PHONY: compile
compile:
	./mvnw compile -ntp -T1C

.PHONY: package
package:
	./mvnw package -DskipTests -ntp -T1C

.PHONY: install
install:
	./mvnw install -DskipTests -ntp -T1C

.PHONY: format
format: format-pom format-java

.PHONY: format-pom
format-pom:
	./mvnw sortpom:sort -ntp -T1C

.PHONY: format-java
format-java:
	./mvnw spotless:apply -ntp -T1C

.PHONY: lint
lint: lint-pom lint-java

.PHONY: lint-pom
lint-pom:
	./mvnw sortpom:verify -ntp -T1C -Dcoverage

.PHONY: lint-java
lint-java:
	./mvnw -Pqa validate -Dsortpom.skip=true -ntp -T1C

.PHONY: test
test:
	./mvnw verify -ntp -T1C -Dfmt.skip -Dtest.jvm.args="$(TEST_JVM_ARGS)" -Dtest.jdk="$(TEST_JDK)"

.PHONY: test-coverage
test-coverage:
	./mvnw verify -Dcoverage -ntp -T1C -Dfmt.skip -Dtest.jvm.args="$(TEST_JVM_ARGS)" -Dtest.jdk="$(TEST_JDK)"

.PHONY: test-unit
test-unit:
	./mvnw test -ntp -T1C -Dfmt.skip -Dtest.jvm.args="$(TEST_JVM_ARGS)" -Dtest.jdk="$(TEST_JDK)"

.PHONY: test-it
test-it:
	./mvnw verify -Dsurefire.skip=true -ntp -T1C -Dfmt.skip -Dtest.jvm.args="$(TEST_JVM_ARGS)" -Dtest.jdk="$(TEST_JDK)"

.PHONY: verify
verify: lint test

.PHONY: dev-setup
dev-setup:
	@echo "Setting up development environment..."
	@echo "Checking Java version..."
	@java -version
	@echo "Checking Maven version..."
	@./mvnw --version
	@echo "Installing dependencies..."
	@$(MAKE) install
	@echo "Running initial format..."
	@$(MAKE) format
	@echo "Development environment setup complete!"

.PHONY: ci
ci: clean verify

# Performance testing targets
.PHONY: perf-test
perf-test:
	./mvnw verify -Dit.test="*PerformanceTest" -Dsurefire.skip=true -ntp

# Documentation targets
.PHONY: javadoc
javadoc:
	./mvnw javadoc:javadoc -ntp

.PHONY: site
site:
	./mvnw site -ntp

# Dependency analysis
.PHONY: deps
deps:
	./mvnw dependency:tree

.PHONY: deps-analyze
deps-analyze:
	./mvnw dependency:analyze

# Show project information
.PHONY: info
info:
	@echo "Project: Tileverse"
	@echo "Version: $(TAG)"
	@echo "Java version requirement: 17+"
	@echo "Maven version requirement: 4.0.0-rc-4+"
	@echo ""
	@echo "Module groups:"
	@echo "  - tileverse-storage: I/O abstraction (range reads over local, HTTP, S3, Azure, GCS)"
	@echo "  - tileverse-vectortiles: Mapbox Vector Tiles <-> JTS"
	@echo "  - tileverse-tilematrixset: OGC TileMatrixSet math"
	@echo "  - tileverse-pmtiles: PMTiles v3 reader"
	@echo "  - tileverse-cog: Cloud Optimized GeoTIFF reader"

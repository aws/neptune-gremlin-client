# AGENTS.md

Guidance for AI agents and developers working in this repository. This file is
the same on every release branch; avoid adding branch-specific details or
hardcoded versions to it. Versions live in the poms.

## Project overview

Neptune Gremlin Client is a Java Gremlin client for Amazon Neptune that lets you
change the endpoints used by the client while it is running. It includes an
endpoint refresh agent that retrieves cluster topology details and updates the
client periodically, support for custom endpoint selectors (filtering instances
by tag, instance type, instance ID, Availability Zone, etc.), and support for
connecting to Neptune through a proxy such as a network or application load
balancer.

The library is published as `software.amazon.neptune:gremlin-client`. The
`neptune-endpoints-info-lambda` module is published alongside it.

## Release branches

The repository has two long-lived release branches:

- **`main`**: the next **major** release line. Breaking changes land here,
  including the removal of APIs that the previous major line keeps as
  deprecated methods.
- **`4.x-dev`**: the **4.x** release line. Changes here must remain backward
  compatible: deprecate public API rather than removing it.

Each major line builds against a different Apache TinkerPop `gremlin-driver`
minor version, set by `gremlin.driver.version` in `gremlin-client/pom.xml`.
Check that property on each branch rather than assuming a version.

`4.x-dev` **merges up into `main`**. Develop fixes and features on `4.x-dev`,
keeping 4.x backward compatible, then merge `4.x-dev` into `main`, where
breaking follow-ups such as removing deprecated methods can be applied. Target
`4.x-dev` unless a change is inherently breaking, in which case target `main`
directly.

When merging up, expect conflicts in version properties such as
`gremlin.driver.version` and the project versions; keep `main`'s values for
those. Build and test `main` after every merge, because code written against
the 4.x TinkerPop driver may not compile against `main`'s.

## Module layout

This is a multi-module Maven project. The root `pom.xml` (packaging `pom`)
aggregates three modules:

- `gremlin-client`: the core client library (packaging `jar`). Contains the
  `GremlinClient` / `GremlinCluster` builders, endpoint selectors, and the
  `ClusterEndpointsRefreshAgent`. Sources live under
  `gremlin-client/src/main/java` in the `org.apache.tinkerpop.gremlin.driver`
  and `software.amazon.neptune` / `software.amazon.utils` packages. This is the
  only module that declares the Gremlin driver version.
- `gremlin-client-demo`: a runnable demo/CLI application. Built into an
  executable uber-jar with the maven-shade-plugin (main class
  `software.amazon.neptune.ApplicationRunner`).
- `neptune-endpoints-info-lambda`: an AWS Lambda function that retrieves
  details of Amazon Neptune endpoints; used by the refresh agent's Lambda proxy
  mode. Also packaged as a shaded jar. Its JSON output is read by
  `GetEndpointsFromLambdaProxy` in `gremlin-client`, and older deployed
  versions of the function may be paired with newer clients, so treat changes
  to `NeptuneClusterMetadata` / `NeptuneInstanceMetadata` JSON as a
  compatibility concern.

The root pom is only an aggregator. The modules do **not** declare it as a
`<parent>`, so nothing in the root pom is inherited. This is deliberate:
`gremlin-client` and `neptune-endpoints-info-lambda` are published to Maven
Central, and a parent would also have to be published with every release. Each
module pom repeats the project version.

## Prerequisites

- A JDK at or above the `maven.compiler.release` in the module poms. The
  build compiles for that release, so a newer JDK produces the same bytecode;
  raising `maven.compiler.release` drops support for users on the older Java.
  `JAVA_HOME` must point at the JDK: the build runs the maven-javadoc-plugin,
  which uses `JAVA_HOME` to locate `javadoc`.
- Maven 3.x.

## Build

From the repository root:

```bash
mvn clean install
```

This builds all three modules in dependency order and runs the unit tests. The
`release` Maven profile (in `gremlin-client` and
`neptune-endpoints-info-lambda`) additionally signs artifacts with GPG and
publishes to Maven Central; do not activate it for local builds.

GitHub Actions (`.github/workflows/build.yml`) runs `mvn clean install` on
every push and pull request, once per JDK in its matrix. Keep it passing on
both release branches.

## Test

Unit tests run automatically as part of the build. To run tests only:

```bash
mvn test
```

Tests use JUnit Jupiter and Mockito and live under each module's
`src/test/java`. Surefire loads Mockito as a Java agent (`argLine`), so keep
that setting in any module that adds Mockito tests.

The surefire configuration in `gremlin-client` removes AWS region, profile and
config settings from the test environment and disables the EC2 metadata
lookup, so tests behave the same locally as on a CI runner with no AWS
configuration. Don't write tests that depend on the developer's AWS setup.

Classes that create AWS clients (`GetEndpointsFromNeptuneManagementApi`,
`GetEndpointsFromLambdaProxy`, `NeptuneEndpointsInfoLambda`) have
package-private constructors that accept the client or refresh agent, so tests
can pass in mocks.

## Key dependencies

Version properties are defined in `gremlin-client/pom.xml`:

- `gremlin.driver.version`: Apache TinkerPop `gremlin-driver`.
- `aws.sdk.version`: AWS SDK for Java 2.x modules.
- `sigv4.version`: `com.amazonaws:amazon-neptune-sigv4-signer` (SigV4 signing
  for IAM auth).
- `jackson.databind.version`: Jackson.

## Conventions

- When bumping the Gremlin/TinkerPop driver, change only the
  `gremlin.driver.version` property in `gremlin-client/pom.xml`; the
  `gremlin-driver` dependency references it via `${gremlin.driver.version}`, and
  no other module hardcodes a driver version.
- Each module pom pins the version of every Maven plugin it uses directly in
  `<plugins>`, including version-only entries for plugins Maven binds by
  default (clean, resources, compiler, surefire, jar, install, deploy, site).
  Don't use `<pluginManagement>`. Keep plugin versions the same across modules;
  when bumping one, change it in every module pom that uses it.
- `.gitignore` excludes `target/` and the shade plugin's generated
  `dependency-reduced-pom.xml` files.
- Release notes are written in GitHub releases; don't add a CHANGELOG file.
  Document breaking changes for a new major version in the README's
  "Migrating to version N" section on `main`.

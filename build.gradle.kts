plugins {
    id("application")
    alias(libs.plugins.kotlinJvm)
}

group = "dev.przbetkier"
version = "1.0"

repositories {
    mavenCentral()
}

// Integration tests run the real exporter against real Neo4j containers (requires Docker)
val integrationTest: SourceSet by sourceSets.creating {
    compileClasspath += sourceSets.main.get().output
    runtimeClasspath += sourceSets.main.get().output
}

configurations[integrationTest.implementationConfigurationName].extendsFrom(configurations.implementation.get())
configurations[integrationTest.runtimeOnlyConfigurationName].extendsFrom(configurations.runtimeOnly.get())

dependencies {
    implementation(libs.neo4j.driver)
    implementation(libs.bundles.jackson)
    implementation(libs.bundles.ktor)
    implementation(libs.snakeyaml)
    implementation(libs.slf4j.simple)

    testImplementation(kotlin("test"))

    "integrationTestImplementation"(platform(libs.junit.bom))
    "integrationTestImplementation"(kotlin("test-junit5"))
    "integrationTestImplementation"(libs.junit.jupiter.api)
    "integrationTestImplementation"(libs.testcontainers.neo4j)
    "integrationTestImplementation"(libs.testcontainers.junit.jupiter)
    "integrationTestRuntimeOnly"(libs.junit.jupiter.engine)
    "integrationTestRuntimeOnly"(libs.junit.platform.launcher)
}

application {
    mainClass = "dev.przbetkier.Neo4jPulseRunner"
}

tasks.test {
    useJUnitPlatform()
}

kotlin {
    jvmToolchain(23)
    // Gives integration tests access to `internal` declarations, like the regular test source set
    target.compilations.getByName("integrationTest").associateWith(target.compilations.getByName("main"))
}

// One task per supported Neo4j version, e.g. integrationTestNeo4j5_26
// apoc.monitor.* is part of the regular APOC plugin in 4.4, but moved to APOC Extended in 5.x
val neo4jIntegrationTests = mapOf(
    "4.4" to listOf("apoc"),
    "5.26" to listOf("apoc", "apoc-extended")
).map { (neo4jVersion, neo4jPlugins) ->
    tasks.register<Test>("integrationTestNeo4j${neo4jVersion.replace('.', '_')}") {
        group = "verification"
        description = "Runs integration tests against Neo4j $neo4jVersion Community (requires Docker)."
        testClassesDirs = integrationTest.output.classesDirs
        classpath = integrationTest.runtimeClasspath
        useJUnitPlatform()
        systemProperty("neo4j.image", "neo4j:$neo4jVersion-community")
        systemProperty("neo4j.plugins", neo4jPlugins.joinToString(","))
        testLogging {
            events("passed", "failed", "skipped")
            exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
        }
    }
}

tasks.check {
    dependsOn(tasks.named(integrationTest.classesTaskName))
}

tasks.register("integrationTest") {
    group = "verification"
    description = "Runs integration tests against all supported Neo4j versions (requires Docker)."
    dependsOn(neo4jIntegrationTests)
}

tasks.withType<Jar> {
    manifest {
        attributes["Main-Class"] = "dev.przbetkier.Neo4jPulseRunner"
    }
}
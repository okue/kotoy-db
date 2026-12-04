plugins {
    kotlin("jvm")
    `java-library`
}

dependencies {
    api(project(":storage-api"))
    testImplementation(project(":storage"))
    api("org.apache.calcite:calcite-core:1.40.0")
}

dependencies { testImplementation("junit:junit:4.13.2") }

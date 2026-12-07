plugins {
    kotlin("jvm")
    `java-library`
}

dependencies {
    api(project(":storage-api"))
    implementation("com.fasterxml.jackson.core:jackson-databind:2.15.4")
    testImplementation(project(":storage"))
    api("org.apache.calcite:calcite-core:1.40.0")
}

dependencies { testImplementation("junit:junit:4.13.2") }

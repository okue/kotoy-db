plugins {
    kotlin("jvm")
    `java-library`
}

dependencies {
    api("com.fasterxml.jackson.core:jackson-databind:2.15.4")
    testImplementation("junit:junit:4.13.2")
}

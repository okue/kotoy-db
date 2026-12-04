plugins {
    kotlin("jvm")
    `java-library`
}

dependencies {
    api(project(":storage-api"))
    implementation("org.rocksdb:rocksdbjni:9.10.0")
    testImplementation("junit:junit:4.13.2")
}

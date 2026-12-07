plugins {
    kotlin("jvm")
    `java-library`
}

dependencies {
    implementation("org.rocksdb:rocksdbjni:9.10.0")
    testImplementation("junit:junit:4.13.2")
}

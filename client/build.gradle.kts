plugins { kotlin("jvm") }

dependencies {
    implementation("com.fasterxml.jackson.core:jackson-databind:2.15.4")
    testImplementation("junit:junit:4.13.2")
}

tasks.test {
    dependsOn(":cli:installDist")
    systemProperty("kotoy.bin", rootProject.file("cli/build/install/kotoy/bin/kotoy").absolutePath)
}

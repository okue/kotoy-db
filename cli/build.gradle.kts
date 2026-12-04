plugins {
    kotlin("jvm")
    application
}
dependencies {
    implementation(project(":storage"))
    implementation(project(":sql"))
    implementation("com.fasterxml.jackson.core:jackson-databind:2.15.4")
}
application {
    mainClass.set("kotoy.cli.MainKt")
    applicationName = "kotoy"
}

val pythonInterop by tasks.registering(Exec::class) {
    dependsOn(tasks.installDist)
    workingDir(rootProject.file("python"))
    environment("KOTOY_BIN", layout.buildDirectory.file("install/kotoy/bin/kotoy").get().asFile)
    environment("PYTHONDONTWRITEBYTECODE", "1")
    commandLine("python3", "-m", "unittest", "test_client")
}
tasks.check { dependsOn(pythonInterop) }

plugins {
    kotlin("jvm")
    application
}

dependencies {
    implementation(project(":storage"))
    implementation(project(":sql"))
    implementation("com.fasterxml.jackson.core:jackson-databind:2.15.4")
    implementation("org.apache.ratis:ratis-server:3.3.1")
    implementation("org.apache.ratis:ratis-grpc:3.3.1")
    runtimeOnly("org.apache.ratis:ratis-metrics-default:3.3.1")
    runtimeOnly("org.slf4j:slf4j-nop:2.0.18")
    testImplementation("junit:junit:4.13.2")
}

application {
    mainClass.set("kotoy.cli.MainKt")
    applicationName = "kotoy"
    // RocksDB loads its native library, and Ratis' bundled Netty allocates through sun.misc.Unsafe:
    // allow both up front instead of printing a warning in every process.
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED", "--sun-misc-unsafe-memory-access=allow")
}

/** Python integration tests: processes per region and member, the console, and the Jepsen-style checker. */
val pythonTests by tasks.registering(Exec::class) {
    dependsOn(tasks.installDist)
    workingDir(rootProject.file("python"))
    environment("KOTOY_BIN", layout.buildDirectory.file("install/kotoy/bin/kotoy").get().asFile)
    environment("PYTHONDONTWRITEBYTECODE", "1")
    commandLine("python3", "-m", "unittest", "test_client", "test_operations", "test_control", "test_partition", "test_jepsen")
}
tasks.check { dependsOn(pythonTests) }

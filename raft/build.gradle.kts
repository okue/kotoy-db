plugins {
    kotlin("jvm")
    application
}
application {
    mainClass.set("kotoy.raft.RaftNodeKt")
    applicationName = "kotoy-raft"
}
dependencies {
    implementation(project(":storage"))
    implementation(project(":sql"))
    implementation("com.fasterxml.jackson.core:jackson-databind:2.15.4")
    implementation("org.apache.ratis:ratis-server:3.3.1")
    implementation("org.apache.ratis:ratis-grpc:3.3.1")
    runtimeOnly("org.apache.ratis:ratis-metrics-default:3.3.1")
    testImplementation("junit:junit:4.13.2")
}

val pythonCluster by tasks.registering(Exec::class) {
    dependsOn(tasks.installDist)
    workingDir(rootProject.file("python"))
    environment("KOTOY_RAFT_BIN", layout.buildDirectory.file("install/kotoy-raft/bin/kotoy-raft").get().asFile)
    environment("PYTHONDONTWRITEBYTECODE", "1")
    commandLine("python3", "-m", "unittest", "test_cluster", "test_ranges")
}
tasks.check { dependsOn(pythonCluster) }

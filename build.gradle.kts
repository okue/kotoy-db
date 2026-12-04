plugins {
    base
    kotlin("jvm") version "2.3.20" apply false
}

tasks.check { dependsOn(":sql:test", ":storage:test", ":cli:check", ":raft:check", ":client:check") }

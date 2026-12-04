dependencyResolutionManagement {
    repositories { mavenCentral() }
}

rootProject.name = "kotoy-db"
include("storage-api", "storage", "sql", "cli", "raft", "client")

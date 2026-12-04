dependencyResolutionManagement {
    repositories { mavenCentral() }
}

rootProject.name = "kotoy-db"
include("storage", "sql", "cli", "raft")

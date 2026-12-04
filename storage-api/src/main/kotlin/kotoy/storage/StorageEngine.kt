package kotoy.storage

import java.nio.file.Path

/** Opens one database. With creation disabled, a missing database must fail without creating files. */
fun interface StorageEngine {
    fun open(directory: Path, createIfMissing: Boolean): DatabaseStore
}

interface DatabaseStore : KeyValueStore, AutoCloseable {
    fun checkpoint(destination: Path)
}

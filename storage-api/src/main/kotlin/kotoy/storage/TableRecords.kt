package kotoy.storage

/** Opaque SQL catalog and row records, isolated from the public key space. */
interface TableRecords {
    fun tableRecord(key: String): String?
    fun tableRecords(prefix: String): Map<String, String>
}

interface WritableTableRecords : TableRecords {
    fun insertTableRecord(record: Mutation)
}

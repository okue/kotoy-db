package kotoy.topology

/**
 * Items are stored under `container \u0000 partition key \u0000 id`, so a logical partition and a
 * container are both key prefixes.
 */

/** Container, partition key and item ID must not contain the separators of the stored key. */
internal fun checkName(value: String, what: String) {
    require(value.isNotEmpty()) { "The $what must not be empty" }
    require('\u0000' !in value && '￿' !in value) { "The $what contains a reserved character" }
}

internal fun itemKey(container: String, partitionKey: String, id: String): String {
    checkName(partitionKey, "partition key")
    checkName(id, "item id")
    return "$container\u0000$partitionKey\u0000$id"
}

/** Every item of a container, across logical partitions. */
internal fun containerPrefix(container: String): String = "$container\u0000"

internal fun partitionPrefix(container: String, partitionKey: String): String {
    checkName(partitionKey, "partition key")
    return "$container\u0000$partitionKey\u0000"
}

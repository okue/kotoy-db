package kotoy.topology

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper

internal val json = ObjectMapper()

internal fun JsonNode.string(field: String): String {
    require(path(field).isTextual) { "Expected string field $field" }
    return get(field).textValue()
}

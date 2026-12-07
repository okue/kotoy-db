package kotoy.sql

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test

class QueryTest {
    private val json = ObjectMapper()
    private val orders = listOf(
        """{"id":"o1","customerId":"c1","total":30,"tags":["gift"],"address":{"city":"Tokyo"}}""",
        """{"id":"o2","customerId":"c1","total":12.5,"status":null}""",
        """{"id":"o3","customerId":"c2","total":45,"tags":["gift","rush"],"address":{"city":"Osaka"}}""",
        """{"id":"o4","customerId":"c3","total":"unknown"}""",
    ).map(json::readTree)

    /** Runs a query the way a gateway does: WHERE per item, then the rest over the union. */
    private fun run(text: String, vararg parameters: Pair<String, Any?>): List<String> {
        val params = parameters.associate { (name, value) -> name to json.valueToTree<JsonNode>(value) }
        val query = Query.parse(text)
        return query.finish(orders.filter { query.matches(it, params) }, params).map(json::writeValueAsString)
    }

    @Test
    fun whereFiltersWithCosmosSemanticsForMissingPropertiesAndMixedTypes() {
        assertEquals(listOf("o1", "o2"), run("SELECT VALUE c.id FROM c WHERE c.customerId = 'c1'").map { json.readValue(it, String::class.java) })
        // o4's total is a string: comparing it with a number is undefined, so the item is left out either way.
        assertEquals(listOf("\"o1\"", "\"o3\""), run("SELECT VALUE c.id FROM c WHERE c.total > 20"))
        assertEquals(listOf("\"o2\""), run("SELECT VALUE c.id FROM c WHERE NOT (c.total > 20)"))
        // status is null only in o2; elsewhere it is undefined, which IS_NULL treats as false.
        assertEquals(listOf("\"o2\""), run("SELECT VALUE c.id FROM c WHERE IS_NULL(c.status)"))
        assertEquals(listOf("\"o1\"", "\"o3\""), run("SELECT VALUE c.id FROM c WHERE IS_DEFINED(c.address)"))
        assertEquals(listOf("\"o3\""), run("SELECT VALUE c.id FROM c WHERE c.address.city = @city", "@city" to "Osaka"))
        assertEquals(listOf("\"o3\""), run("SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.tags, 'rush')"))
        assertEquals(listOf("\"o1\"", "\"o4\""), run("SELECT VALUE c.id FROM c WHERE c.customerId IN ('c1', 'c3') AND c.id != 'o2'"))
        assertEquals(listOf("\"o2\"", "\"o1\""), run("SELECT VALUE c.id FROM c WHERE c.total BETWEEN 10 AND 30 ORDER BY c.total"))
        assertEquals(listOf("\"o3\""), run("SELECT VALUE c.id FROM c WHERE c.address.city LIKE 'O%a'"))
        assertEquals(listOf("\"o1\""), run("SELECT VALUE c.id FROM c WHERE STARTSWITH(c.address.city, 'tok', true)"))
        // An unknown parameter is undefined rather than an error.
        assertEquals(emptyList<String>(), run("SELECT * FROM c WHERE c.id = @missing"))
    }

    @Test
    fun projectionOrderingAndPaging() {
        assertEquals(listOf("""{"id":"o3","city":"Osaka"}""", """{"id":"o1","city":"Tokyo"}"""),
            run("SELECT c.id, c.address.city FROM c WHERE IS_DEFINED(c.address) ORDER BY c.address.city"))
        assertEquals(listOf("""{"id":"o1","doubled":60,"$1":"C1"}"""),
            run("SELECT c.id, c.total * 2 AS doubled, UPPER(c.customerId) FROM c WHERE c.id = 'o1'"))
        // Mixed types sort by type first: numbers before strings.
        assertEquals(listOf("\"o4\"", "\"o3\"", "\"o1\"", "\"o2\""), run("SELECT VALUE c.id FROM c ORDER BY c.total DESC"))
        assertEquals(listOf("\"o1\"", "\"o3\""), run("SELECT VALUE c.id FROM c ORDER BY c.total OFFSET 1 LIMIT 2"))
        assertEquals(listOf("\"o1\"", "\"o2\""), run("SELECT TOP 2 VALUE c.id FROM c"))
        assertEquals(listOf("\"c1\"", "\"c2\"", "\"c3\""), run("SELECT DISTINCT VALUE c.customerId FROM c"))
        assertEquals(listOf("""{"o":{"id":"o2"}}"""), run("SELECT {\"id\": o.id} AS o FROM orders o WHERE o.id = \"o2\""))
    }

    @Test
    fun aggregatesAndGroups() {
        assertEquals(listOf("4"), run("SELECT VALUE COUNT(1) FROM c"))
        assertEquals(listOf("0"), run("SELECT VALUE COUNT(1) FROM c WHERE c.customerId = 'nobody'"))
        assertEquals(listOf("""{"n":2,"sum":87.5}"""), run("SELECT COUNT(c.total) - 1 AS n, SUM(c.total) AS sum FROM c WHERE IS_NUMBER(c.total)"))
        // SUM over a string is undefined, so the property disappears.
        assertEquals(listOf("{}"), run("SELECT SUM(c.total) AS sum FROM c"))
        assertEquals(listOf("""{"customerId":"c1","orders":2,"top":30}""", """{"customerId":"c2","orders":1,"top":45}"""),
            run("SELECT c.customerId, COUNT(1) AS orders, MAX(c.total) AS top FROM c WHERE IS_NUMBER(c.total) GROUP BY c.customerId"))
        assertEquals(listOf("21.25"), run("SELECT VALUE AVG(c.total) FROM c WHERE c.customerId = 'c1'"))
    }

    @Test
    fun routingFindsAPartitionKeyEqualityInATopLevelAnd() {
        val query = Query.parse("SELECT * FROM c WHERE c.total > 1 AND (c.customerId = @pk AND c.id = 'x')")
        assertEquals("c9", query.equality(listOf("customerId"), mapOf("@pk" to json.valueToTree("c9")))?.textValue())
        assertNull(Query.parse("SELECT * FROM c WHERE c.customerId = 'a' OR c.customerId = 'b'").equality(listOf("customerId"), emptyMap()))
        assertEquals(setOf("@pk"), query.parameterNames)
        assertEquals(5, Query.parse("SELECT * FROM c OFFSET 2 LIMIT 3").partitionLimit)
        assertNull(Query.parse("SELECT * FROM c ORDER BY c.id OFFSET 2 LIMIT 3").partitionLimit)
    }

    @Test
    fun mistakesAreReportedWithAPosition() {
        fun message(text: String) = assertThrows(QueryException::class.java) { Query.parse(text) }.message!!
        assertTrue(message("SELECT * FROM c WHERE x.id = 1"), message("SELECT * FROM c WHERE x.id = 1").contains("alias 'c'"))
        assertTrue(message("SELECT * FROM c WHERE").contains("position"))
        assertTrue(message("SELECT * FROM c WHERE COUNT(1) > 1").contains("Aggregates"))
        assertTrue(message("SELECT NOPE(c.id) FROM c").contains("Unknown function"))
        assertTrue(message("SELECT * FROM c WHERE c.id = 'open").contains("Unterminated"))
        assertTrue(message("SELECT * FROM c WHERE " + "(".repeat(100) + "1" + ")".repeat(100)).contains("nests too deeply"))
        assertTrue(message("SELECT * FROM c JOIN t IN c.tags").contains("JOIN"))
    }
}

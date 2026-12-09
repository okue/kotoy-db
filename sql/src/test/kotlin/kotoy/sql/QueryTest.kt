package kotoy.sql

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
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

    /**
     * Partitions in memory, scanned as a member scans: in key order, from `after`, at most [chunk] items per
     * request. It keeps every reply, to check what crossed the wire.
     */
    private inner class Partitions(val query: Query, val parameters: Map<String, JsonNode>,
                                   val items: List<List<Pair<String, JsonNode>>>, val chunk: Int) : PartitionReader {
        val replies = ArrayList<Pair<Int, JsonNode>>()

        override fun read(partition: Int, request: ObjectNode): JsonNode {
            val scan = query.scanSpec(parameters, request).begin()
            val after = request.path("after").path("key").textValue()
            var visited = 0
            var next: String? = null
            for ((key, doc) in items[partition]) {
                if (after != null && key <= after) continue
                visited++
                if (!scan.offer(key, doc) || visited >= chunk) { next = key; break }
            }
            val reply = json.createObjectNode().set<ObjectNode>("result", scan.result())
            next?.let { reply.putObject("next").put("key", it) }
            replies += partition to reply
            return reply
        }

        override fun <T> all(tasks: List<() -> T>): List<T> = tasks.map { it() }
    }

    /** Every page of [text] over [docs] split into [partitions] in key order, with the replies it took. */
    private fun pages(docs: List<JsonNode>, text: String, params: Map<String, JsonNode>, partitions: Int, chunk: Int,
                      pageSize: Int?): Pair<List<List<String>>, Partitions> {
        val query = Query.parse(text)
        val keyed = docs.mapIndexed { i, doc -> "k%03d".format(i) to doc }
        val reader = Partitions(query, params, List(partitions) { p -> keyed.filterIndexed { i, _ -> i * partitions / keyed.size == p } }, chunk)
        val pages = ArrayList<List<String>>()
        var continuation: String? = null
        do {
            val page = QueryPager(query, params, pageSize, continuation, "orders").page((0 until partitions).toList(), reader)
            pages += page.rows.map(json::writeValueAsString)
            continuation = page.continuation
            check(pages.size < 1000) { "No end of pages" }
        } while (continuation != null)
        return pages to reader
    }

    /**
     * Runs a query as the driver and the members do, over 1 to 3 partitions, scanning 1, 2 or 100 items per
     * request, in one page or pages of 1 to 3 rows, and checks that every way gives the same rows.
     */
    private fun run(text: String, vararg parameters: Pair<String, Any?>, docs: List<JsonNode> = orders): List<String> {
        val params = parameters.associate { (name, value) -> name to json.valueToTree<JsonNode>(value) }
        val expected = pages(docs, text, params, 1, 100, null).first.single()
        for (partitions in 1..3) for (chunk in listOf(1, 2, 100)) for (pageSize in listOf(null, 1, 2, 3)) {
            val (pages, _) = pages(docs, text, params, partitions, chunk, pageSize)
            val way = "$text over $partitions partitions, $chunk per request, pages of $pageSize"
            assertEquals(way, expected, pages.flatten())
            if (pageSize != null) assertTrue(way, pages.all { it.size <= pageSize })
            // Only an unsorted query can find out at the next page that nothing more matches.
            if (Query.parse(text).shape != QueryShape.STREAM) assertTrue(way, pages.size == 1 || pages.none { it.isEmpty() })
        }
        return expected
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
    }

    @Test
    fun partitionsSendOnlyWhatTheResultNeeds() {
        fun replies(text: String) = pages(orders, text, emptyMap(), 2, 100, null).second.replies
        // ORDER BY with TOP: each partition sends its first match only.
        val top = replies("SELECT TOP 1 VALUE c.id FROM c WHERE IS_NUMBER(c.total) ORDER BY c.total DESC")
        assertEquals(2, top.size)
        assertTrue(top.all { (_, reply) -> reply.path("result").path("items").size() == 1 })
        // Aggregates: one partial group per partition, no items.
        val count = replies("SELECT VALUE COUNT(1) FROM c")
        assertTrue(count.all { (_, reply) -> reply.path("result").path("groups").size() == 1 && !reply.path("result").has("items") })
        // An unsorted TOP reads the partitions in turn and stops once it has enough.
        assertEquals(listOf(0), replies("SELECT TOP 2 * FROM c").map { it.first })
        // DISTINCT: one match per row and partition.
        assertEquals(listOf(1, 2), replies("SELECT DISTINCT VALUE c.customerId FROM c").map { it.second.path("result").path("items").size() })
    }

    @Test
    fun largeResultsPageTheSameAsOneAnswer() {
        val docs = (0 until 60).map { i -> json.readTree("""{"id":"n$i","g":${i % 7},"v":${(i * 37) % 50}}""") }
        fun values(rows: List<String>) = rows.map { json.readTree(it) }
        val byValue = docs.sortedWith(compareByDescending<JsonNode> { it["v"].intValue() }.thenBy { docs.indexOf(it) }).map { it["id"].textValue() }
        assertEquals(byValue, values(run("SELECT VALUE c.id FROM c ORDER BY c.v DESC", docs = docs)).map { it.textValue() })
        assertEquals(byValue.drop(5).take(20), values(run("SELECT VALUE c.id FROM c ORDER BY c.v DESC OFFSET 5 LIMIT 20", docs = docs)).map { it.textValue() })
        assertEquals(docs.take(13).map { it["id"].textValue() }, values(run("SELECT TOP 13 VALUE c.id FROM c", docs = docs)).map { it.textValue() })
        assertEquals((0 until 7).toList(), values(run("SELECT DISTINCT VALUE c.g FROM c", docs = docs)).map { it.intValue() })
        assertEquals((6 downTo 0).toList(), values(run("SELECT DISTINCT VALUE c.g FROM c ORDER BY c.g DESC", docs = docs)).map { it.intValue() })
        val groups = values(run("SELECT c.g, COUNT(1) AS n, SUM(c.v) AS total, MIN(c.v) AS low FROM c GROUP BY c.g", docs = docs))
        assertEquals((0 until 7).toList(), groups.map { it["g"].intValue() })
        for (group in groups) {
            val members = docs.filter { it["g"] == group["g"] }
            assertEquals(members.size, group["n"].intValue())
            assertEquals(members.sumOf { it["v"].intValue() }, group["total"].intValue())
            assertEquals(members.minOf { it["v"].intValue() }, group["low"].intValue())
        }
        // Groups 0 to 3 hold 9 items each (g = i % 7 for i below 60).
        assertEquals(listOf("9"), run("SELECT VALUE COUNT(1) FROM c GROUP BY c.g OFFSET 3 LIMIT 1", docs = docs))
    }

    @Test
    fun aContinuationResumesOnlyItsOwnQuery() {
        val first = pages(orders, "SELECT * FROM c", emptyMap(), 2, 100, 1).first
        assertEquals(4, first.flatten().size)
        val query = Query.parse("SELECT * FROM c")
        val reader = Partitions(query, emptyMap(), listOf(orders.mapIndexed { i, doc -> "k$i" to doc }), 100)
        val token = checkNotNull(QueryPager(query, emptyMap(), 1, null, "orders").page(listOf(0), reader).continuation)
        assertThrows(QueryException::class.java) { QueryPager(Query.parse("SELECT * FROM c WHERE c.total > 1"), emptyMap(), 1, token, "orders") }
        assertThrows(QueryException::class.java) { QueryPager(query, emptyMap(), 1, token, "other container") }
        assertThrows(QueryException::class.java) { QueryPager(query, emptyMap(), 1, "not a token", "orders") }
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

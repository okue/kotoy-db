package kotoy.sql

import com.fasterxml.jackson.databind.JsonNode

/** A query the caller can fix: a syntax error, an unknown function or a misplaced aggregate. */
class QueryException(message: String) : IllegalArgumentException(message)

/** One SELECT output: an expression and the property name it is stored under, when given with AS. */
internal data class SelectItem(val expr: Expr, val name: String?)

/**
 * A Cosmos DB style query over the JSON items of one container, such as
 *
 *     SELECT c.id, c.total FROM c WHERE c.customerId = @customer AND c.total > 10 ORDER BY c.total DESC
 *
 * A query runs in two steps so that it can fan out over physical partitions: every partition keeps the
 * items that pass WHERE ([matches]), and the caller then sorts, groups, projects and pages the union
 * ([finish]). Values follow Cosmos DB: a missing property is `undefined`, not `null`, and a comparison
 * involving `undefined` is neither true nor false, so WHERE leaves the item out.
 */
class Query internal constructor(
    val text: String,
    internal val alias: String,
    internal val distinct: Boolean,
    internal val top: Long?,
    /** SELECT VALUE expr; null otherwise. */
    internal val value: Expr?,
    /** SELECT items; null for SELECT * and SELECT VALUE. */
    internal val items: List<SelectItem>?,
    internal val where: Expr?,
    internal val groupBy: List<Expr>,
    /** Expression and whether it sorts descending. */
    internal val orderBy: List<Pair<Expr, Boolean>>,
    internal val offset: Long?,
    internal val limit: Long?,
    /** Every @parameter the query mentions. */
    val parameterNames: Set<String>,
) {
    private val aggregated = groupBy.isNotEmpty() || listOfNotNull(value).plus(items.orEmpty().map { it.expr }).any(::hasAggregate)

    /** Whether [doc] passes WHERE. Unknown parameters count as `undefined`. */
    fun matches(doc: JsonNode, parameters: Map<String, JsonNode>): Boolean =
        where == null || truth(eval(where, Scope(doc, parameters, null))) == true

    /**
     * How many matches one partition needs to return, when the result keeps only the first rows of an
     * unordered stream; null when every match matters (ORDER BY, aggregates or DISTINCT).
     */
    val partitionLimit: Int?
        get() {
            if (orderBy.isNotEmpty() || aggregated || distinct) return null
            val paged = limit?.let { (offset ?: 0) + it }
            val first = listOfNotNull(top, paged).minOrNull() ?: return null
            return first.coerceAtMost(Int.MAX_VALUE.toLong()).toInt()
        }

    /** Sorts, groups, projects and pages the items that passed WHERE in every partition asked. */
    fun finish(matched: List<JsonNode>, parameters: Map<String, JsonNode>): List<JsonNode> {
        val rows = if (aggregated) {
            val groups = LinkedHashMap<String, MutableList<JsonNode>>()
            if (groupBy.isEmpty()) groups[""] = matched.toMutableList()
            for (doc in matched) {
                if (groupBy.isEmpty()) break
                val key = groupBy.map { eval(it, Scope(doc, parameters, null)) }
                groups.getOrPut(canonical(key)) { mutableListOf() }.add(doc)
            }
            // An aggregate without GROUP BY returns one row even for no items: COUNT is 0.
            groups.values.mapNotNull { group -> project(Scope(group.firstOrNull() ?: emptyObject(), parameters, group)) }
        } else {
            val sorted = if (orderBy.isEmpty()) matched else matched.sortedWith(ordering(parameters))
            sorted.mapNotNull { project(Scope(it, parameters, null)) }
        }
        var result: List<JsonNode> = rows
        if (distinct) result = result.distinctBy { canonical(listOf(it)) }
        offset?.let { result = result.drop(it.coerceAtMost(Int.MAX_VALUE.toLong()).toInt()) }
        limit?.let { result = result.take(it.coerceAtMost(Int.MAX_VALUE.toLong()).toInt()) }
        top?.let { result = result.take(it.coerceAtMost(Int.MAX_VALUE.toLong()).toInt()) }
        return result
    }

    private fun ordering(parameters: Map<String, JsonNode>): Comparator<JsonNode> = Comparator { a, b ->
        for ((expr, descending) in orderBy) {
            val order = sortOrder(eval(expr, Scope(a, parameters, null)), eval(expr, Scope(b, parameters, null)))
            if (order != 0) return@Comparator if (descending) -order else order
        }
        0
    }

    /** One output row, or null when SELECT VALUE yields `undefined`, which Cosmos DB leaves out. */
    private fun project(scope: Scope): JsonNode? {
        if (value != null) return eval(value, scope)
        val selected = items ?: return scope.doc
        val row = emptyObject()
        var unnamed = 0
        for (item in selected) {
            val name = item.name ?: defaultName(item.expr) ?: "$${++unnamed}"
            eval(item.expr, scope)?.let { row.set<JsonNode>(name, it) }
        }
        return row
    }

    private fun defaultName(expr: Expr): String? = when (expr) {
        is Doc -> alias
        is Member -> (expr.key as? Literal)?.value?.takeIf { it.isTextual }?.textValue()
        else -> null
    }

    /**
     * The value WHERE requires at [path] (property names from the item root) through a top-level AND of
     * equalities, such as `c.customerId = 'c1'`. A caller can then ask only the partition that holds it.
     */
    fun equality(path: List<String>, parameters: Map<String, JsonNode>): JsonNode? {
        fun constant(side: Expr, other: Expr): JsonNode? = if (staticPath(side) != path) null else when (other) {
            is Literal -> other.value
            is Param -> parameters[other.name]
            else -> null
        }
        fun walk(expr: Expr?): JsonNode? = when {
            expr is Binary && expr.op == "AND" -> walk(expr.left) ?: walk(expr.right)
            expr is Binary && expr.op == "=" -> constant(expr.left, expr.right) ?: constant(expr.right, expr.left)
            else -> null
        }
        return walk(where)
    }

    /**
     * The index ranges that hold every item passing WHERE, from its top-level AND conditions on [path]
     * (property names from the item root): `=` and `IN` against constants, or `<`, `<=`, `>`, `>=` and
     * `BETWEEN`. An empty list means no item can pass; null means WHERE does not narrow [path].
     * Every range is a superset: the caller still checks WHERE on each item it finds.
     */
    fun indexRanges(path: List<String>, parameters: Map<String, JsonNode>): List<IndexRange>? {
        fun constant(expr: Expr): JsonNode? = when (expr) {
            is Literal -> expr.value
            is Param -> parameters[expr.name]
            else -> null
        }?.takeIf { it.isValueNode }
        val conditions = ArrayList<Expr>()
        fun flatten(expr: Expr?) {
            if (expr is Binary && expr.op == "AND") { flatten(expr.left); flatten(expr.right) } else if (expr != null) conditions += expr
        }
        flatten(where)
        val lows = ArrayList<JsonNode>()
        val highs = ArrayList<JsonNode>()
        for (condition in conditions) {
            when {
                condition is Binary && condition.op in setOf("=", "<", "<=", ">", ">=") -> {
                    val (value, op) = when {
                        staticPath(condition.left) == path -> constant(condition.right) to condition.op
                        staticPath(condition.right) == path -> constant(condition.left) to flipped(condition.op)
                        else -> null to null
                    }
                    if (value == null) continue
                    when (op) {
                        "=" -> return listOf(IndexRange(value, value))
                        ">", ">=" -> lows.add(value)
                        "<", "<=" -> highs.add(value)
                    }
                }
                condition is InList && !condition.negated && staticPath(condition.value) == path -> {
                    val values = condition.options.map(::constant)
                    if (values.all { it != null }) return values.filterNotNull().map { IndexRange(it, it) }
                }
                condition is Between && !condition.negated && staticPath(condition.value) == path -> {
                    constant(condition.low)?.let(lows::add)
                    constant(condition.high)?.let(highs::add)
                }
            }
        }
        if (lows.isEmpty() && highs.isEmpty()) return null
        // An ordering compares two values of one type only, so every bound must share the type.
        val bounds = lows + highs
        if (bounds.any { compare(it, bounds.first()) == null }) return emptyList()
        val low = lows.maxWithOrNull { a, b -> compare(a, b)!! }
        val high = highs.minWithOrNull { a, b -> compare(a, b)!! }
        if (low != null && high != null && compare(low, high)!! > 0) return emptyList()
        return listOf(IndexRange(low, high))
    }

    override fun toString() = text

    companion object {
        /** Parses a query. Throws [QueryException] with the position of the first problem. */
        fun parse(text: String): Query = Parser(text).query()
    }
}

/** Values in an index scan from [low] to [high], both included; a null end is open within the other end's type. */
class IndexRange(val low: JsonNode?, val high: JsonNode?)

private fun flipped(op: String) = when (op) {
    "<" -> ">"
    "<=" -> ">="
    ">" -> "<"
    ">=" -> "<="
    else -> op
}

private fun staticPath(expr: Expr): List<String>? = when (expr) {
    is Doc -> emptyList()
    is Member -> (expr.key as? Literal)?.value?.takeIf { it.isTextual }?.let { key -> staticPath(expr.target)?.plus(key.textValue()) }
    else -> null
}

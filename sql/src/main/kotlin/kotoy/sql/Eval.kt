package kotoy.sql

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.BooleanNode
import com.fasterxml.jackson.databind.node.DoubleNode
import com.fasterxml.jackson.databind.node.JsonNodeFactory
import com.fasterxml.jackson.databind.node.LongNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.node.TextNode
import kotlin.math.abs
import kotlin.math.ceil
import kotlin.math.floor
import kotlin.math.round

private val mapper = ObjectMapper()

internal fun emptyObject(): ObjectNode = JsonNodeFactory.instance.objectNode()

/**
 * What an expression sees: the current item, the parameters, and, when a row of an aggregated query is
 * projected, the value of every aggregate over the row's group.
 */
internal class Scope(val doc: JsonNode, val parameters: Map<String, JsonNode>, val aggregates: Map<Aggregate, JsonNode?>? = null)

/**
 * Evaluates an expression. A Kotlin null is `undefined`: a missing property, an operation on the wrong
 * types, or a comparison that involves `undefined`. Evaluation never throws, because the same code runs
 * inside the replicated state machine.
 */
internal fun eval(expr: Expr, scope: Scope): JsonNode? = when (expr) {
    is Literal -> expr.value
    is Param -> scope.parameters[expr.name]
    Doc -> scope.doc
    is Member -> member(eval(expr.target, scope), eval(expr.key, scope))
    is Unary -> when (expr.op) {
        "NOT" -> truth(eval(expr.operand, scope))?.let { BooleanNode.valueOf(!it) }
        else -> eval(expr.operand, scope)?.takeIf { it.isNumber }?.let { number(-it.doubleValue(), it.isIntegralNumber && it.canConvertToLong(), -it.longValue()) }
    }
    is Binary -> binary(expr, scope)
    is InList -> {
        val value = eval(expr.value, scope)
        if (value == null) null else {
            val found = expr.options.any { equal(value, eval(it, scope)) == true }
            BooleanNode.valueOf(found != expr.negated)
        }
    }
    is Between -> {
        val value = eval(expr.value, scope)
        val low = compare(value, eval(expr.low, scope))
        val high = compare(value, eval(expr.high, scope))
        if (low == null || high == null) null else BooleanNode.valueOf((low >= 0 && high <= 0) != expr.negated)
    }
    is Like -> {
        val value = eval(expr.value, scope)
        val pattern = eval(expr.pattern, scope)
        if (value == null || pattern == null || !value.isTextual || !pattern.isTextual) null
        else BooleanNode.valueOf(like(value.textValue(), pattern.textValue()) != expr.negated)
    }
    is Call -> call(expr.name, expr.args.map { eval(it, scope) })
    is Aggregate -> scope.aggregates?.get(expr)
    is ArrayExpr -> JsonNodeFactory.instance.arrayNode().apply {
        // Cosmos DB leaves undefined elements out of an array literal.
        expr.items.forEach { item -> eval(item, scope)?.let { add(it) } }
    }
    is ObjectExpr -> emptyObject().apply {
        expr.fields.forEach { (name, value) -> eval(value, scope)?.let { set<JsonNode>(name, it) } }
    }
}

private fun member(target: JsonNode?, key: JsonNode?): JsonNode? = when {
    target == null || key == null -> null
    target.isObject && key.isTextual -> target.get(key.textValue())
    target.isArray && key.isIntegralNumber && key.canConvertToInt() -> target.get(key.intValue())
    else -> null
}

/** The truth value of a condition: only JSON booleans count; anything else is `undefined`. */
internal fun truth(value: JsonNode?): Boolean? = if (value != null && value.isBoolean) value.booleanValue() else null

private fun binary(expr: Binary, scope: Scope): JsonNode? {
    when (expr.op) {
        // Three-valued logic: false wins in AND, true wins in OR, otherwise undefined unless both are known.
        "AND" -> {
            val left = truth(eval(expr.left, scope))
            if (left == false) return BooleanNode.FALSE
            val right = truth(eval(expr.right, scope))
            return when {
                right == false -> BooleanNode.FALSE
                left == true && right == true -> BooleanNode.TRUE
                else -> null
            }
        }
        "OR" -> {
            val left = truth(eval(expr.left, scope))
            if (left == true) return BooleanNode.TRUE
            val right = truth(eval(expr.right, scope))
            return when {
                right == true -> BooleanNode.TRUE
                left == false && right == false -> BooleanNode.FALSE
                else -> null
            }
        }
    }
    val left = eval(expr.left, scope)
    val right = eval(expr.right, scope)
    return when (expr.op) {
        "=" -> equal(left, right)?.let(BooleanNode::valueOf)
        "!=" -> equal(left, right)?.let { BooleanNode.valueOf(!it) }
        "<" -> compare(left, right)?.let { BooleanNode.valueOf(it < 0) }
        "<=" -> compare(left, right)?.let { BooleanNode.valueOf(it <= 0) }
        ">" -> compare(left, right)?.let { BooleanNode.valueOf(it > 0) }
        ">=" -> compare(left, right)?.let { BooleanNode.valueOf(it >= 0) }
        "||" -> if (left != null && right != null && left.isTextual && right.isTextual) TextNode.valueOf(left.textValue() + right.textValue()) else null
        else -> arithmetic(expr.op, left, right)
    }
}

private fun arithmetic(op: String, left: JsonNode?, right: JsonNode?): JsonNode? {
    if (left == null || right == null || !left.isNumber || !right.isNumber) return null
    val integral = left.isIntegralNumber && right.isIntegralNumber && left.canConvertToLong() && right.canConvertToLong()
    if (integral && op != "/") {
        val a = left.longValue()
        val b = right.longValue()
        try {
            return LongNode.valueOf(when (op) {
                "+" -> Math.addExact(a, b)
                "-" -> Math.subtractExact(a, b)
                "*" -> Math.multiplyExact(a, b)
                else -> if (b == 0L) return null else a % b
            })
        } catch (_: ArithmeticException) {
            // Overflow: fall back to floating point below.
        }
    }
    val a = left.doubleValue()
    val b = right.doubleValue()
    return number(when (op) {
        "+" -> a + b
        "-" -> a - b
        "*" -> a * b
        "/" -> if (b == 0.0) return null else a / b
        else -> if (b == 0.0) return null else a % b
    })
}

/** A number result: whole values print as integers (4 / 2 is 2), and NaN or infinity is `undefined`. */
private fun number(value: Double, integral: Boolean = false, exact: Long = 0): JsonNode? = when {
    integral && exact != Long.MIN_VALUE -> LongNode.valueOf(exact)
    !value.isFinite() -> null
    value == floor(value) && abs(value) < 9.0e15 -> LongNode.valueOf(value.toLong())
    else -> DoubleNode.valueOf(value)
}

private fun compareNumbers(a: JsonNode, b: JsonNode): Int =
    if (a.isIntegralNumber && b.isIntegralNumber && a.canConvertToLong() && b.canConvertToLong()) a.longValue().compareTo(b.longValue())
    else a.decimalValue().compareTo(b.decimalValue())

/**
 * Equality: values of different types are unequal, numbers compare by value (1 = 1.0), arrays and
 * objects compare deeply. `undefined` on either side gives `undefined`.
 */
internal fun equal(a: JsonNode?, b: JsonNode?): Boolean? {
    if (a == null || b == null) return null
    return same(a, b)
}

private fun same(a: JsonNode, b: JsonNode): Boolean = when {
    a.isNumber && b.isNumber -> compareNumbers(a, b) == 0
    a.isArray && b.isArray -> a.size() == b.size() && (0 until a.size()).all { same(a[it], b[it]) }
    a.isObject && b.isObject -> a.size() == b.size() && a.fieldNames().asSequence().all { name -> b.has(name) && same(a[name], b[name]) }
    else -> a.nodeType == b.nodeType && a == b
}

/** Ordering for <, >, BETWEEN: only two numbers, two strings, two booleans or two nulls; otherwise `undefined`. */
internal fun compare(a: JsonNode?, b: JsonNode?): Int? = when {
    a == null || b == null -> null
    a.isNumber && b.isNumber -> compareNumbers(a, b)
    a.isTextual && b.isTextual -> a.textValue().compareTo(b.textValue())
    a.isBoolean && b.isBoolean -> a.booleanValue().compareTo(b.booleanValue())
    a.isNull && b.isNull -> 0
    else -> null
}

private fun rank(value: JsonNode?): Int = when {
    value == null -> 0
    value.isNull -> 1
    value.isBoolean -> 2
    value.isNumber -> 3
    value.isTextual -> 4
    value.isArray -> 5
    else -> 6
}

/** A total order for ORDER BY, MIN and MAX: undefined < null < booleans < numbers < strings < arrays < objects. */
internal fun sortOrder(a: JsonNode?, b: JsonNode?): Int {
    val byType = rank(a).compareTo(rank(b))
    return if (byType != 0) byType else compare(a, b) ?: 0
}

/** A key that is equal for equal values, for GROUP BY and DISTINCT. */
internal fun canonical(values: List<JsonNode?>): String = mapper.writeValueAsString(values.map { normalize(it) })

private fun normalize(value: JsonNode?): Any? = when {
    value == null -> mapOf("\$undefined" to true)
    value.isNumber -> value.decimalValue().stripTrailingZeros().toPlainString().let { "n:$it" }
    value.isObject -> value.fieldNames().asSequence().sorted().associateWith { normalize(value[it]) }
    value.isArray -> value.map { normalize(it) }
    value.isTextual -> "s:" + value.textValue()
    else -> value.toString()
}

/**
 * LIKE with % (any run) and _ (one character). Greedy matching that backs up only to the last %, so it
 * takes at most length(value) * length(pattern) steps, unlike a backtracking regular expression.
 */
private fun like(value: String, pattern: String): Boolean {
    var i = 0
    var j = 0
    var star = -1
    var resume = 0
    while (i < value.length) {
        when {
            j < pattern.length && pattern[j] == '%' -> { star = j++; resume = i }
            j < pattern.length && (pattern[j] == '_' || pattern[j] == value[i]) -> { i++; j++ }
            star >= 0 -> { j = star + 1; i = ++resume }
            else -> return false
        }
    }
    while (j < pattern.length && pattern[j] == '%') j++
    return j == pattern.length
}

private fun text(value: JsonNode?) = value?.takeIf { it.isTextual }?.textValue()

private fun call(name: String, args: List<JsonNode?>): JsonNode? {
    val first = args.firstOrNull()
    fun bool(condition: Boolean) = BooleanNode.valueOf(condition)
    return when (name) {
        "IS_DEFINED" -> bool(first != null)
        "IS_NULL" -> bool(first?.isNull == true)
        "IS_STRING" -> bool(first?.isTextual == true)
        "IS_NUMBER" -> bool(first?.isNumber == true)
        "IS_BOOL" -> bool(first?.isBoolean == true)
        "IS_ARRAY" -> bool(first?.isArray == true)
        "IS_OBJECT" -> bool(first?.isObject == true)
        "LOWER" -> text(first)?.let { TextNode.valueOf(it.lowercase()) }
        "UPPER" -> text(first)?.let { TextNode.valueOf(it.uppercase()) }
        "TRIM" -> text(first)?.let { TextNode.valueOf(it.trim()) }
        "LENGTH" -> text(first)?.let { LongNode.valueOf(it.length.toLong()) }
        "CONCAT" -> args.map { text(it) ?: return null }.joinToString("").let(TextNode::valueOf)
        "CONTAINS" -> textTest(args) { s, part, ignoreCase -> s.contains(part, ignoreCase) }
        "STARTSWITH" -> textTest(args) { s, part, ignoreCase -> s.startsWith(part, ignoreCase) }
        "ENDSWITH" -> textTest(args) { s, part, ignoreCase -> s.endsWith(part, ignoreCase) }
        "INDEX_OF" -> {
            val s = text(first) ?: return null
            LongNode.valueOf(s.indexOf(text(args[1]) ?: return null).toLong())
        }
        "SUBSTRING" -> {
            val s = text(first) ?: return null
            val start = args[1]?.takeIf { it.isIntegralNumber }?.longValue() ?: return null
            val length = args[2]?.takeIf { it.isIntegralNumber }?.longValue() ?: return null
            val from = start.coerceIn(0, s.length.toLong()).toInt()
            TextNode.valueOf(s.substring(from, (from + length.coerceAtLeast(0)).coerceAtMost(s.length.toLong()).toInt()))
        }
        "REPLACE" -> {
            val s = text(first) ?: return null
            val old = text(args[1]) ?: return null
            val new = text(args[2]) ?: return null
            if (old.isEmpty()) TextNode.valueOf(s) else TextNode.valueOf(s.replace(old, new))
        }
        "TOSTRING" -> first?.let { TextNode.valueOf(if (it.isTextual) it.textValue() else mapper.writeValueAsString(it)) }
        "ABS" -> first?.takeIf { it.isNumber }?.let { number(abs(it.doubleValue()), it.isIntegralNumber && it.canConvertToLong(), abs(it.longValue())) }
        "CEILING" -> first?.takeIf { it.isNumber }?.let { number(ceil(it.doubleValue())) }
        "FLOOR" -> first?.takeIf { it.isNumber }?.let { number(floor(it.doubleValue())) }
        "ROUND" -> first?.takeIf { it.isNumber }?.let { number(round(it.doubleValue())) }
        "ARRAY_LENGTH" -> first?.takeIf { it.isArray }?.let { LongNode.valueOf(it.size().toLong()) }
        "ARRAY_CONTAINS" -> {
            val array = first?.takeIf { it.isArray } ?: return null
            val wanted = args[1] ?: return null
            val partial = args.getOrNull(2)?.let { truth(it) ?: return null } ?: false
            bool(array.any { element ->
                if (partial && wanted.isObject && element.isObject) {
                    wanted.fieldNames().asSequence().all { field -> element.has(field) && same(element[field], wanted[field]) }
                } else same(element, wanted)
            })
        }
        "IIF" -> if (truth(first) == true) args[1] else args[2]
        else -> null
    }
}

/** CONTAINS, STARTSWITH and ENDSWITH: two strings and an optional boolean that ignores case. */
private inline fun textTest(args: List<JsonNode?>, test: (String, String, Boolean) -> Boolean): JsonNode? {
    val s = text(args[0]) ?: return null
    val part = text(args[1]) ?: return null
    val ignoreCase = if (args.size < 3) false else truth(args[2]) ?: return null
    return BooleanNode.valueOf(test(s, part, ignoreCase))
}

/**
 * One aggregate over the items of a group, built item by item in a partition and merged in the driver.
 * COUNT counts defined values; SUM and AVG are `undefined` once a defined value is not a number; MIN and
 * MAX use the ORDER BY order and keep the first of equal values.
 */
internal class Accumulator(val name: String) {
    private var count = 0L
    private var notNumber = false
    /** The sum while every value is an integer and nothing overflowed; null after that, when [approximate] holds it. */
    private var exact: Long? = 0L
    private var approximate = 0.0
    private var extreme: JsonNode? = null

    /** Adds one item's value of the argument; `undefined` (null) counts for nothing. */
    fun add(value: JsonNode?) {
        if (value == null) return
        count++
        when (name) {
            "SUM", "AVG" -> if (!value.isNumber) notNumber = true else {
                approximate += value.doubleValue()
                exact = exact?.let { sum -> if (value.isIntegralNumber && value.canConvertToLong()) plus(sum, value.longValue()) else null }
            }
            "MIN", "MAX" -> keep(value)
        }
    }

    /** Folds in the accumulator of items that come after this one's. */
    fun merge(other: Accumulator) {
        count += other.count
        notNumber = notNumber || other.notNumber
        exact = exact?.let { sum -> other.exact?.let { plus(sum, it) } }
        approximate += other.approximate
        other.extreme?.let(::keep)
    }

    private fun keep(value: JsonNode) {
        val current = extreme
        if (current == null || (name == "MIN" && sortOrder(value, current) < 0) || (name == "MAX" && sortOrder(value, current) > 0)) extreme = value
    }

    private fun plus(a: Long, b: Long): Long? = try { Math.addExact(a, b) } catch (_: ArithmeticException) { null }

    fun result(): JsonNode? = when (name) {
        "COUNT" -> LongNode.valueOf(count)
        "SUM", "AVG" -> when {
            notNumber || (name == "AVG" && count == 0L) -> null
            else -> {
                val sum = exact?.let(LongNode::valueOf) ?: number(approximate)
                if (name == "SUM") sum else sum?.let { number(it.doubleValue() / count) }
            }
        }
        "MIN", "MAX" -> extreme
        else -> null
    }

    fun toJson(): ObjectNode = emptyObject().apply {
        put("n", count)
        put("notNumber", notNumber)
        exact?.let { put("exact", it) }
        // As text, so that an infinite partial sum survives JSON.
        put("approximate", approximate.toString())
        extreme?.let { set<JsonNode>("extreme", it) }
    }

    companion object {
        fun parse(name: String, node: JsonNode): Accumulator = Accumulator(name).apply {
            count = node.path("n").asLong()
            notNumber = node.path("notNumber").asBoolean()
            exact = node.get("exact")?.takeIf { it.canConvertToLong() }?.longValue()
            approximate = node.path("approximate").asText("0").toDoubleOrNull() ?: throw QueryException("Invalid partial aggregate")
            extreme = node.get("extreme")
        }
    }
}

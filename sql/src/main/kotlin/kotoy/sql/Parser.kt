package kotoy.sql

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.BooleanNode
import com.fasterxml.jackson.databind.node.DoubleNode
import com.fasterxml.jackson.databind.node.LongNode
import com.fasterxml.jackson.databind.node.NullNode
import com.fasterxml.jackson.databind.node.TextNode

// ---- syntax tree ----

internal sealed interface Expr

/** A constant. A null value is `undefined`. */
internal data class Literal(val value: JsonNode?) : Expr
internal data class Param(val name: String) : Expr
/** The FROM alias: the item itself. */
internal data object Doc : Expr
/** `target.name` or `target[key]`. */
internal data class Member(val target: Expr, val key: Expr) : Expr
internal data class Unary(val op: String, val operand: Expr) : Expr
internal data class Binary(val op: String, val left: Expr, val right: Expr) : Expr
internal data class InList(val value: Expr, val options: List<Expr>, val negated: Boolean) : Expr
internal data class Between(val value: Expr, val low: Expr, val high: Expr, val negated: Boolean) : Expr
internal data class Like(val value: Expr, val pattern: Expr, val negated: Boolean) : Expr
internal data class Call(val name: String, val args: List<Expr>) : Expr
internal data class Aggregate(val name: String, val arg: Expr) : Expr
internal data class ArrayExpr(val items: List<Expr>) : Expr
internal data class ObjectExpr(val fields: List<Pair<String, Expr>>) : Expr

internal fun hasAggregate(expr: Expr): Boolean = when (expr) {
    is Aggregate -> true
    is Member -> hasAggregate(expr.target) || hasAggregate(expr.key)
    is Unary -> hasAggregate(expr.operand)
    is Binary -> hasAggregate(expr.left) || hasAggregate(expr.right)
    is InList -> hasAggregate(expr.value) || expr.options.any(::hasAggregate)
    is Between -> hasAggregate(expr.value) || hasAggregate(expr.low) || hasAggregate(expr.high)
    is Like -> hasAggregate(expr.value) || hasAggregate(expr.pattern)
    is Call -> expr.args.any(::hasAggregate)
    is ArrayExpr -> expr.items.any(::hasAggregate)
    is ObjectExpr -> expr.fields.any { hasAggregate(it.second) }
    is Literal, is Param, Doc -> false
}

internal val AGGREGATES = setOf("COUNT", "SUM", "AVG", "MIN", "MAX")

/** Built-in functions and how many arguments each takes. */
internal val FUNCTIONS: Map<String, IntRange> = mapOf(
    "IS_DEFINED" to 1..1, "IS_NULL" to 1..1, "IS_STRING" to 1..1, "IS_NUMBER" to 1..1, "IS_BOOL" to 1..1,
    "IS_ARRAY" to 1..1, "IS_OBJECT" to 1..1,
    "LOWER" to 1..1, "UPPER" to 1..1, "LENGTH" to 1..1, "TRIM" to 1..1, "CONCAT" to 2..16,
    "CONTAINS" to 2..3, "STARTSWITH" to 2..3, "ENDSWITH" to 2..3, "INDEX_OF" to 2..2,
    "SUBSTRING" to 3..3, "REPLACE" to 3..3, "TOSTRING" to 1..1,
    "ABS" to 1..1, "CEILING" to 1..1, "FLOOR" to 1..1, "ROUND" to 1..1,
    "ARRAY_CONTAINS" to 2..3, "ARRAY_LENGTH" to 1..1, "IIF" to 3..3,
)

/** Words that end an expression or an alias, so they cannot name an output column without AS. */
private val CLAUSES = setOf("FROM", "WHERE", "GROUP", "ORDER", "OFFSET", "LIMIT", "AS", "ASC", "DESC", "AND", "OR",
    "NOT", "IN", "BETWEEN", "LIKE", "JOIN", "BY", "SELECT", "VALUE", "TOP", "DISTINCT")

// ---- tokens ----

private enum class Kind { IDENT, NUMBER, STRING, PARAM, SYMBOL, END }

private data class Token(val kind: Kind, val text: String, val position: Int, val value: JsonNode? = null)

private val SYMBOLS = listOf("!=", "<>", "<=", ">=", "||", "(", ")", "[", "]", "{", "}", ",", ".", "*", "+", "-", "/", "%",
    "=", "<", ">", ":")

private fun tokenize(text: String): List<Token> {
    val tokens = ArrayList<Token>()
    var i = 0
    fun fail(message: String): Nothing = throw QueryException("$message at position ${i + 1}")
    while (i < text.length) {
        val c = text[i]
        val start = i
        when {
            c.isWhitespace() -> i++
            text.startsWith("--", i) -> while (i < text.length && text[i] != '\n') i++
            c.isLetter() || c == '_' -> {
                while (i < text.length && (text[i].isLetterOrDigit() || text[i] == '_')) i++
                tokens += Token(Kind.IDENT, text.substring(start, i), start)
            }
            c == '@' -> {
                i++
                while (i < text.length && (text[i].isLetterOrDigit() || text[i] == '_')) i++
                if (i == start + 1) fail("Expected a parameter name after @")
                tokens += Token(Kind.PARAM, text.substring(start, i), start)
            }
            c.isDigit() -> {
                while (i < text.length && text[i].isDigit()) i++
                var decimal = false
                if (i + 1 < text.length && text[i] == '.' && text[i + 1].isDigit()) {
                    decimal = true
                    i++
                    while (i < text.length && text[i].isDigit()) i++
                }
                if (i < text.length && (text[i] == 'e' || text[i] == 'E')) {
                    decimal = true
                    i++
                    if (i < text.length && (text[i] == '+' || text[i] == '-')) i++
                    if (i >= text.length || !text[i].isDigit()) fail("Malformed number")
                    while (i < text.length && text[i].isDigit()) i++
                }
                val literal = text.substring(start, i)
                val value = if (!decimal) literal.toLongOrNull()?.let(LongNode::valueOf) else null
                tokens += Token(Kind.NUMBER, literal, start, value ?: DoubleNode.valueOf(literal.toDouble()))
            }
            c == '\'' || c == '"' -> {
                val out = StringBuilder()
                i++
                while (true) {
                    if (i >= text.length) fail("Unterminated string")
                    val d = text[i++]
                    if (d == c) break
                    if (d != '\\') {
                        out.append(d)
                        continue
                    }
                    if (i >= text.length) fail("Unterminated string")
                    when (val e = text[i++]) {
                        'n' -> out.append('\n')
                        't' -> out.append('\t')
                        'r' -> out.append('\r')
                        'b' -> out.append('\b')
                        'f' -> out.append('\u000c')
                        'u' -> {
                            if (i + 4 > text.length) fail("Malformed \\u escape")
                            out.append(text.substring(i, i + 4).toIntOrNull(16)?.toChar() ?: fail("Malformed \\u escape"))
                            i += 4
                        }
                        else -> out.append(e)
                    }
                }
                tokens += Token(Kind.STRING, text.substring(start, i), start, TextNode.valueOf(out.toString()))
            }
            else -> {
                val symbol = SYMBOLS.firstOrNull { text.startsWith(it, i) } ?: fail("Unexpected character '$c'")
                i += symbol.length
                tokens += Token(Kind.SYMBOL, symbol, start)
            }
        }
    }
    tokens += Token(Kind.END, "", text.length)
    return tokens
}

// ---- parser ----

/** Recursive descent over the grammar in docs/guides/sql.md. Nesting is capped so that no query overflows the stack. */
internal class Parser(private val text: String) {
    private val tokens = tokenize(text)
    private var at = 0
    private var depth = 0
    private val parameters = LinkedHashSet<String>()
    private val alias = findAlias()

    private fun peek(offset: Int = 0) = tokens[minOf(at + offset, tokens.size - 1)]

    private fun fail(message: String): Nothing {
        val token = peek()
        val near = if (token.kind == Kind.END) "the end" else "'${token.text}'"
        throw QueryException("$message at position ${token.position + 1}, near $near")
    }

    private fun isWord(word: String, offset: Int = 0) = peek(offset).let { it.kind == Kind.IDENT && it.text.equals(word, ignoreCase = true) }
    private fun accept(word: String) = isWord(word).also { if (it) at++ }
    private fun expect(word: String) { if (!accept(word)) fail("Expected $word") }
    private fun isSymbol(symbol: String) = peek().let { it.kind == Kind.SYMBOL && it.text == symbol }
    private fun acceptSymbol(symbol: String) = isSymbol(symbol).also { if (it) at++ }
    private fun expectSymbol(symbol: String) { if (!acceptSymbol(symbol)) fail("Expected '$symbol'") }

    private fun identifier(): String {
        val token = peek()
        if (token.kind != Kind.IDENT) fail("Expected a name")
        at++
        return token.text
    }

    private fun integer(): Long {
        val token = peek()
        val value = token.value
        if (token.kind != Kind.NUMBER || value !is LongNode || value.longValue() < 0) fail("Expected a non-negative integer")
        at++
        return value.longValue()
    }

    /** The alias declared after FROM, needed before the SELECT list that uses it is parsed. */
    private fun findAlias(): String {
        var nesting = 0
        for ((index, token) in tokens.withIndex()) {
            if (token.kind == Kind.SYMBOL && token.text in setOf("(", "[", "{")) nesting++
            if (token.kind == Kind.SYMBOL && token.text in setOf(")", "]", "}")) nesting--
            if (nesting != 0 || token.kind != Kind.IDENT || !token.text.equals("FROM", ignoreCase = true)) continue
            val names = ArrayList<String>()
            var next = index + 1
            while (tokens[next].kind == Kind.IDENT) {
                val word = tokens[next].text
                if (word.equals("AS", ignoreCase = true)) { next++; continue }
                if (word.uppercase() in CLAUSES) break
                names += word
                next++
            }
            if (names.isEmpty() || names.size > 2) {
                throw QueryException("Expected FROM <container> [AS] <alias>, such as FROM c, at position ${token.position + 1}")
            }
            return names.last()
        }
        throw QueryException("Expected FROM")
    }

    fun query(): Query {
        expect("SELECT")
        val distinct = accept("DISTINCT")
        val top = if (accept("TOP")) integer() else null
        var value: Expr? = null
        var items: List<SelectItem>? = null
        when {
            acceptSymbol("*") -> {}
            accept("VALUE") -> value = expression()
            else -> items = list(::selectItem)
        }
        expect("FROM")
        identifier()
        if (accept("AS")) identifier() else if (peek().kind == Kind.IDENT && peek().text.uppercase() !in CLAUSES) identifier()
        if (isWord("JOIN")) fail("JOIN is not supported")
        val where = if (accept("WHERE")) expression() else null
        val groupBy = if (accept("GROUP")) { expect("BY"); list(::expression) } else emptyList()
        val orderBy = if (accept("ORDER")) {
            expect("BY")
            list {
                val key = expression()
                val descending = accept("DESC")
                if (!descending) accept("ASC")
                key to descending
            }
        } else emptyList()
        var offset: Long? = null
        var limit: Long? = null
        if (accept("OFFSET")) {
            offset = integer()
            expect("LIMIT")
            limit = integer()
        }
        if (peek().kind != Kind.END) fail("Unexpected input")
        for (expr in listOfNotNull(where) + groupBy + orderBy.map { it.first }) {
            if (hasAggregate(expr)) throw QueryException("Aggregates such as COUNT belong in SELECT, not in WHERE, GROUP BY or ORDER BY")
        }
        if (items == null && value == null && groupBy.isNotEmpty()) throw QueryException("SELECT * cannot be used with GROUP BY")
        if (groupBy.isNotEmpty() && orderBy.isNotEmpty()) throw QueryException("ORDER BY cannot be used with GROUP BY")
        return Query(text, alias, distinct, top, value, items, where, groupBy, orderBy, offset, limit, parameters)
    }

    private fun <T> list(item: () -> T): List<T> {
        val out = arrayListOf(item())
        while (acceptSymbol(",")) out += item()
        return out
    }

    private fun selectItem(): SelectItem {
        val expr = expression()
        val name = when {
            accept("AS") -> identifier()
            peek().kind == Kind.IDENT && peek().text.uppercase() !in CLAUSES -> identifier()
            else -> null
        }
        return SelectItem(expr, name)
    }

    private fun expression(): Expr {
        if (++depth > 64) fail("The query nests too deeply")
        try {
            return or()
        } finally {
            depth--
        }
    }

    private fun or(): Expr {
        var left = and()
        while (accept("OR")) left = Binary("OR", left, and())
        return left
    }

    private fun and(): Expr {
        var left = not()
        while (accept("AND")) left = Binary("AND", left, not())
        return left
    }

    private fun not(): Expr = if (accept("NOT")) Unary("NOT", not()) else comparison()

    private fun comparison(): Expr {
        val left = additive()
        val negated = isWord("NOT") && (isWord("IN", 1) || isWord("BETWEEN", 1) || isWord("LIKE", 1))
        if (negated) at++
        return when {
            accept("IN") -> {
                expectSymbol("(")
                val options = list(::expression)
                expectSymbol(")")
                InList(left, options, negated)
            }
            accept("BETWEEN") -> {
                val low = additive()
                expect("AND")
                Between(left, low, additive(), negated)
            }
            accept("LIKE") -> Like(left, additive(), negated)
            else -> {
                val op = listOf("=", "!=", "<>", "<=", ">=", "<", ">").firstOrNull(::acceptSymbol) ?: return left
                Binary(if (op == "<>") "!=" else op, left, additive())
            }
        }
    }

    private fun additive(): Expr {
        var left = multiplicative()
        while (true) {
            val op = listOf("+", "-", "||").firstOrNull(::acceptSymbol) ?: return left
            left = Binary(op, left, multiplicative())
        }
    }

    private fun multiplicative(): Expr {
        var left = unary()
        while (true) {
            val op = listOf("*", "/", "%").firstOrNull(::acceptSymbol) ?: return left
            left = Binary(op, left, unary())
        }
    }

    private fun unary(): Expr = when {
        acceptSymbol("-") -> Unary("-", unary())
        acceptSymbol("+") -> unary()
        else -> postfix(primary())
    }

    private fun postfix(start: Expr): Expr {
        var expr = start
        while (true) {
            expr = when {
                acceptSymbol(".") -> Member(expr, Literal(TextNode.valueOf(identifier())))
                acceptSymbol("[") -> Member(expr, expression()).also { expectSymbol("]") }
                else -> return expr
            }
        }
    }

    private fun primary(): Expr {
        val token = peek()
        when (token.kind) {
            Kind.NUMBER, Kind.STRING -> { at++; return Literal(token.value) }
            Kind.PARAM -> { at++; parameters += token.text; return Param(token.text) }
            Kind.SYMBOL -> when (token.text) {
                "(" -> { at++; return expression().also { expectSymbol(")") } }
                "[" -> {
                    at++
                    val items = if (isSymbol("]")) emptyList() else list(::expression)
                    expectSymbol("]")
                    return ArrayExpr(items)
                }
                "{" -> {
                    at++
                    val fields = if (isSymbol("}")) emptyList() else list {
                        val key = peek()
                        val name = when (key.kind) {
                            Kind.IDENT -> key.text
                            Kind.STRING -> key.value!!.textValue()
                            else -> fail("Expected a property name")
                        }
                        at++
                        expectSymbol(":")
                        name to expression()
                    }
                    expectSymbol("}")
                    return ObjectExpr(fields)
                }
                else -> fail("Expected a value")
            }
            Kind.IDENT -> {}
            Kind.END -> fail("Expected a value")
        }
        at++
        val word = token.text.uppercase()
        when (word) {
            "TRUE" -> return Literal(BooleanNode.TRUE)
            "FALSE" -> return Literal(BooleanNode.FALSE)
            "NULL" -> return Literal(NullNode.instance)
            "UNDEFINED" -> return Literal(null)
        }
        if (acceptSymbol("(")) {
            if (word in AGGREGATES) {
                val arg = if (word == "COUNT" && acceptSymbol("*")) Literal(LongNode.valueOf(1)) else expression()
                expectSymbol(")")
                if (hasAggregate(arg)) throw QueryException("Aggregates cannot be nested: $word")
                return Aggregate(word, arg)
            }
            val arity = FUNCTIONS[word] ?: throw QueryException("Unknown function ${token.text}")
            val args = if (isSymbol(")")) emptyList() else list(::expression)
            expectSymbol(")")
            if (args.size !in arity) throw QueryException("$word takes ${arity.first}" +
                (if (arity.last != arity.first) " to ${arity.last}" else "") + " arguments, not ${args.size}")
            return Call(word, args)
        }
        if (token.text != alias) {
            throw QueryException("Identifier '${token.text}' could not be resolved: start property paths with the alias '$alias'")
        }
        return Doc
    }
}

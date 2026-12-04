package kotoy.client

import com.fasterxml.jackson.databind.ObjectMapper
import org.junit.Assert.*
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.util.concurrent.TimeUnit

class KotoyClientTest {
    @get:Rule val folder = TemporaryFolder()

    @Test(timeout = 30000)
    fun sharesCommittedRowsAndRollsBackFailedBlocks() {
        val server = ProcessBuilder(System.getProperty("kotoy.bin"), folder.root.path, "serve", "0")
            .redirectError(ProcessBuilder.Redirect.INHERIT).start()
        try {
            val port = ObjectMapper().readTree(server.inputStream.bufferedReader().readLine())["port"].intValue()
            KotoyClient.connect(port).use { first ->
                KotoyClient.connect(port).use { second ->
                    assertNull(second.get("a"))
                    val value = first.transaction {
                        put("a", "改行\nあり")
                        query("INSERT INTO kv (k,v) VALUES (?,?)", listOf("b", ""))
                        query("SELECT v FROM kv WHERE k = ?", listOf("a")).rows.single().single()
                    }
                    assertEquals("改行\nあり", value)
                    assertEquals(listOf("a" to "改行\nあり", "b" to ""), second.scan("a", "b"))
                    assertThrows(KotoyException::class.java) {
                        first.transaction {
                            delete("a")
                            query("INSERT INTO kv (k,v) VALUES (?,?)", listOf("b", "duplicate"))
                        }
                    }
                    assertEquals(value, second.get("a"))
                    first.delete("b")
                    assertNull(second.get("b"))
                }
            }
        } finally {
            server.destroyForcibly()
            server.waitFor(5, TimeUnit.SECONDS)
        }
    }
}

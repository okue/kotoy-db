package kotoy.console

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assume.assumeTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.net.InetSocketAddress
import java.nio.file.Files
import java.nio.file.attribute.PosixFilePermissions

class ConsoleTokenTest {
    @get:Rule val folder = TemporaryFolder()

    @Test fun listenTakesAPortOrAHostAndPort() {
        assertEquals(InetSocketAddress("127.0.0.1", 8080), listenAddress("8080"))
        assertEquals(InetSocketAddress("0.0.0.0", 8080), listenAddress("0.0.0.0:8080"))
        assertEquals(InetSocketAddress("::1", 0), listenAddress("[::1]:0"))
        assertThrows(IllegalArgumentException::class.java) { listenAddress("0.0.0.0") }
    }

    @Test fun aConsoleBeyondLoopbackKeepsItsTokenInAnOwnerOnlyFile() {
        assumeTrue("KOTOY_TOKEN would take precedence", System.getenv("KOTOY_TOKEN").isNullOrBlank())
        val directory = folder.newFolder().toPath()
        assertNull(consoleToken(InetSocketAddress("127.0.0.1", 0), directory))
        val token = consoleToken(InetSocketAddress("0.0.0.0", 0), directory)!!
        assertEquals(43, token.length) // 32 random bytes in URL-safe Base64
        assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(directory.resolve("token"))))
        assertEquals(token, consoleToken(InetSocketAddress("0.0.0.0", 0), directory))
        assertThrows(IllegalArgumentException::class.java) { consoleToken(InetSocketAddress("0.0.0.0", 0), null) }
    }
}

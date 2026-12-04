package kotoy.raft

import kotoy.storage.ReplicatedStateMachine
import org.apache.ratis.server.protocol.TermIndex
import org.apache.ratis.server.storage.FileInfo
import org.apache.ratis.statemachine.impl.SimpleStateMachineStorage
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo
import org.apache.ratis.util.MD5FileUtil
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption.ATOMIC_MOVE
import java.nio.file.StandardCopyOption.REPLACE_EXISTING
import java.nio.file.StandardOpenOption.READ
import java.nio.file.StandardOpenOption.WRITE
import java.util.UUID
import java.util.zip.ZipEntry
import java.util.zip.ZipInputStream
import java.util.zip.ZipOutputStream

/** Ratis transfers one archive; the engine opens and validates a staged checkpoint before publication. */
internal class ReplicaSnapshots(
    private val root: Path,
    private val open: (Path) -> ReplicatedStateMachine,
) : AutoCloseable {
    val storage = SimpleStateMachineStorage()
    private val pointer = root.resolve("active-replica")
    private var active = if (Files.exists(pointer)) {
        val id = UUID.fromString(Files.readString(pointer))
        root.resolve("replica-$id")
    } else root.resolve("replica")
    var replica = open(active)
        private set

    private fun sync(path: Path) = FileChannel.open(path, if (Files.isDirectory(path)) READ else WRITE).use { it.force(true) }
    private fun discard(path: Path) {
        if (Files.exists(path)) Files.walk(path).use { entries ->
            entries.sorted(Comparator.reverseOrder()).forEach(Files::delete)
        }
    }

    fun save(group: UUID, point: TermIndex): Long {
        check(replica.lastApplied == point.index + 1)
        if (storage.latestSnapshot?.termIndex == point) return point.index
        val file = storage.getSnapshotFile(point.term, point.index)
        val scratch = Files.createTempDirectory(file.parentFile.toPath(), ".building-")
        try {
            val checkpoint = scratch.resolve("db")
            replica.checkpoint(checkpoint)
            val archive = scratch.resolve("archive")
            ZipOutputStream(Files.newOutputStream(archive).buffered()).use { zip ->
                zip.putNextEntry(ZipEntry("snapshot"))
                zip.write("$group\n${point.term}\n${point.index}\n".encodeToByteArray())
                zip.closeEntry()
                Files.list(checkpoint).use { entries -> entries.sorted().forEach { entry ->
                    require(Files.isRegularFile(entry))
                    zip.putNextEntry(ZipEntry("db/${entry.fileName}"))
                    Files.copy(entry, zip)
                    zip.closeEntry()
                } }
            }
            sync(archive)
            val digest = MD5FileUtil.computeMd5ForFile(archive.toFile())
            MD5FileUtil.saveMD5File(file, digest)
            Files.move(archive, file.toPath(), ATOMIC_MOVE, REPLACE_EXISTING)
            sync(file.parentFile.toPath())
            storage.updateLatestSnapshot(SingleFileSnapshotInfo(FileInfo(file.toPath(), digest), point))
            return point.index
        } finally {
            discard(scratch)
        }
    }

    fun restore(group: UUID): TermIndex? {
        val snapshot = storage.loadLatestSnapshot() ?: return null
        val point = snapshot.termIndex
        val archive = snapshot.file.path
        val digest = MD5FileUtil.computeMd5ForFile(archive.toFile())
        require(snapshot.file.fileDigest == digest) { "Snapshot checksum mismatch" }
        if (replica.lastApplied >= point.index + 1) return point
        val generation = UUID.randomUUID()
        val target = Files.createDirectory(root.resolve("replica-$generation"))
        var installed = false
        try {
            ZipInputStream(Files.newInputStream(archive).buffered()).use { zip ->
                require(zip.nextEntry?.name == "snapshot")
                val expected = "$group\n${point.term}\n${point.index}\n".encodeToByteArray()
                require(zip.readNBytes(expected.size + 1).contentEquals(expected)) { "Snapshot identity mismatch" }
                while (true) {
                    val entry = zip.nextEntry ?: break
                    require(entry.name.matches(Regex("db/[A-Za-z0-9_-][A-Za-z0-9._-]*")))
                    val file = target.resolve(entry.name.substringAfter('/'))
                    Files.copy(zip, file)
                    sync(file)
                }
            }
            sync(target)
            val replacement = open(target)
            try {
                require(replacement.lastApplied == point.index + 1) { "Checkpoint position mismatch" }
                val temp = Files.createTempFile(root, ".pointer-", ".tmp")
                try {
                    Files.writeString(temp, generation.toString())
                    sync(temp)
                    Files.move(temp, pointer, ATOMIC_MOVE, REPLACE_EXISTING)
                    installed = true
                    sync(root)
                } finally { Files.deleteIfExists(temp) }
            } catch (failure: Throwable) {
                replacement.close()
                throw failure
            }
            val previous = active
            val old = replica
            replica = replacement
            active = target
            old.close()
            discard(previous)
        } finally {
            if (!installed) discard(target)
        }
        return point
    }

    override fun close() = replica.close()
}

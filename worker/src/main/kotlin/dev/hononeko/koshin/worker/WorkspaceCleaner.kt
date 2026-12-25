package dev.hononeko.koshin.worker

import dev.hononeko.koshin.core.model.RepoRef
import dev.hononeko.koshin.core.ports.WorkspaceCleanerPort
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import java.io.IOException
import java.nio.file.FileVisitOption
import java.nio.file.FileVisitResult
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.SimpleFileVisitor
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.attribute.PosixFilePermission
import java.util.EnumSet
import kotlin.io.path.ExperimentalPathApi
import kotlin.io.path.createDirectories
import kotlin.io.path.deleteIfExists
import kotlin.io.path.deleteRecursively
import kotlin.io.path.exists
import kotlin.io.path.isDirectory
import kotlin.io.path.isSymbolicLink
import kotlin.io.path.listDirectoryEntries

/**
 * Deletes Renovate clones under `<baseDir>/repos/<platform>/<repository>` (Renovate's default `localDir` layout),
 * wipes ephemeral per-run subdirs (`home/`, `tmp/`) under `baseDir`, and empties Renovate's `cacheDir` after every
 * run: the repository cache file, cached HTTP bodies of private presets, and tool caches would otherwise linger for
 * the next run on the pod, maybe another tenant's. Recursive deletes never follow symlinks and restore owner write
 * permissions on read-only (`0555`) directories first (e.g. Go module caches and Git object stores).
 */
@OptIn(ExperimentalPathApi::class)
class WorkspaceCleaner(
    baseDir: Path,
    cacheDir: Path = baseDir.resolve(WorkerSettings.RENOVATE_CACHE_SUBDIR),
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
) : WorkspaceCleanerPort {

    private val logger = LoggerFactory.getLogger(WorkspaceCleaner::class.java)
    private val baseDir: Path = baseDir.toAbsolutePath().normalize()
    private val cacheDir: Path = cacheDir.toAbsolutePath().normalize()
    private val reposDir: Path = this.baseDir.resolve(REPOS_DIR)

    init {
        require(this.baseDir.nameCount > 0) { "Refusing to use filesystem root as workspace base dir" }
        require(this.cacheDir == this.baseDir || !this.baseDir.startsWith(this.cacheDir)) {
            "RENOVATE_CACHE_DIR ${this.cacheDir} contains RENOVATE_BASE_DIR, and is emptied after every run"
        }
    }

    fun workspaceFor(repo: RepoRef): Path {
        val dir = reposDir.resolve(repo.platform.name.lowercase()).resolve(repo.repository).normalize()
        require(dir.startsWith(reposDir) && dir != reposDir) { "Workspace for $repo escapes $reposDir" }
        return dir
    }

    override suspend fun cleanup(repo: RepoRef) {
        val dir = workspaceFor(repo)
        withContext(ioDispatcher) {
            try {
                val planted = plantedSymlinkBetween(baseDir, dir)
                if (planted != null) {
                    runCatching { planted.deleteIfExists() }
                        .onSuccess { logger.warn("Deleted symlink {} in workspace path for {}", planted, repo) }
                        .onFailure { logger.warn("Could not delete symlink {} in workspace path", planted, it) }
                } else if (dir.exists(LinkOption.NOFOLLOW_LINKS)) {
                    deleteTree(dir)
                    logger.debug("Deleted workspace {} for {}", dir, repo)
                }
                pruneEmptyParents(dir.parent)
            } catch (@Suppress("TooGenericExceptionCaught") e: Exception) {
                logger.warn("Could not delete workspace {} for {}", dir, repo, e)
                throw e
            } finally {
                wipeEphemeralSubdirs()
                wipeCacheDir()
            }
        }
    }

    /** Wipes everything under the base dir and the cache dir (left over by a previous container in the same pod). */
    override suspend fun purgeAll() {
        withContext(ioDispatcher) {
            baseDir.createDirectories()
            val entries = baseDir.listDirectoryEntries()
            entries.forEach { entry ->
                runCatching { deleteTree(entry) }
                    .onFailure { logger.warn("Could not purge {}; leaving it in place", entry, it) }
            }
            if (entries.isNotEmpty()) {
                logger.info("Purged leftover entries from {}", baseDir)
            }
            wipeCacheDir()
        }
    }

    /** Empties ephemeral per-run subdirs (`home/`, `tmp/`) under [baseDir] while preserving the dirs themselves. */
    private fun wipeEphemeralSubdirs() {
        EPHEMERAL_SUBDIRS.forEach { name ->
            val sub = baseDir.resolve(name)
            when {
                sub.isSymbolicLink() -> runCatching { sub.deleteIfExists() }
                    .onFailure { logger.warn("Could not delete symlink {}", sub, it) }

                sub.isDirectory(LinkOption.NOFOLLOW_LINKS) -> sub.listDirectoryEntries().forEach { entry ->
                    runCatching { deleteTree(entry) }
                        .onFailure { logger.warn("Could not delete {} from {}", entry, sub, it) }
                }
            }
        }
    }

    /**
     * Empties the cache dir but keeps it, since it may be a mount point. A symlink in its place, or in place of a dir
     * between the base dir and it, is deleted rather than followed: a run may have left it there.
     */
    private fun wipeCacheDir() {
        val planted = plantedSymlink()
        when {
            planted != null -> runCatching { planted.deleteIfExists() }
                .onSuccess { logger.warn("Deleted symlink {} in place of the Renovate cache dir", planted) }
                .onFailure { logger.warn("Could not delete symlink {} in the Renovate cache dir", planted, it) }

            cacheDir.isDirectory(LinkOption.NOFOLLOW_LINKS) -> {
                cacheDir.listDirectoryEntries().forEach { entry ->
                    runCatching { deleteTree(entry) }
                        .onFailure { logger.warn("Could not delete {} from the Renovate cache dir", entry, it) }
                }
                logger.debug("Emptied Renovate cache dir {}", cacheDir)
            }
        }
    }

    /** Restores owner `rwx` permissions on read-only directories (without following symlinks) before deleting. */
    private fun deleteTree(root: Path) {
        if (root.isDirectory(LinkOption.NOFOLLOW_LINKS)) {
            makeWritable(root)
        }
        root.deleteRecursively()
    }

    private fun makeWritable(root: Path) {
        Files.walkFileTree(
            root,
            EnumSet.noneOf(FileVisitOption::class.java),
            Int.MAX_VALUE,
            object : SimpleFileVisitor<Path>() {
                override fun preVisitDirectory(dir: Path, attrs: BasicFileAttributes): FileVisitResult {
                    if (!attrs.isSymbolicLink) ensureOwnerPerms(dir, DIR_OWNER_PERMS)
                    return FileVisitResult.CONTINUE
                }

                override fun visitFile(file: Path, attrs: BasicFileAttributes): FileVisitResult {
                    if (!attrs.isSymbolicLink) ensureOwnerPerms(file, FILE_OWNER_PERMS)
                    return FileVisitResult.CONTINUE
                }

                override fun visitFileFailed(file: Path, exc: IOException): FileVisitResult {
                    if (!file.isSymbolicLink()) ensureOwnerPerms(file, DIR_OWNER_PERMS)
                    return FileVisitResult.CONTINUE
                }
            },
        )
    }

    private fun ensureOwnerPerms(path: Path, required: Set<PosixFilePermission>) {
        val _ = runCatching {
            val current = Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS)
            if (!current.containsAll(required)) {
                Files.setPosixFilePermissions(path, current + required)
            }
        }
    }

    /** The first symlink from below the base dir (Renovate's runs can write there) down to the cache dir. */
    private fun plantedSymlink(): Path? = if (cacheDir.startsWith(baseDir)) {
        plantedSymlinkBetween(baseDir, cacheDir)
    } else {
        cacheDir.takeIf { it.isSymbolicLink() }
    }

    /** The first symlink along the relative path from [root] (exclusive) down to [target] (inclusive). */
    private fun plantedSymlinkBetween(root: Path, target: Path): Path? = root.relativize(target)
        .runningFold(root) { dir, segment -> dir.resolve(segment) }
        .drop(1)
        .firstOrNull { it.isSymbolicLink() }

    private fun pruneEmptyParents(start: Path) {
        var current: Path? = start
        while (current != null && current.startsWith(reposDir) && current != reposDir) {
            if (!current.isDirectory(LinkOption.NOFOLLOW_LINKS) || current.listDirectoryEntries().isNotEmpty()) return
            current.deleteIfExists()
            current = current.parent
        }
    }

    companion object {
        const val REPOS_DIR = "repos"
        private val EPHEMERAL_SUBDIRS = listOf("home", "tmp")
        private val DIR_OWNER_PERMS = setOf(
            PosixFilePermission.OWNER_READ,
            PosixFilePermission.OWNER_WRITE,
            PosixFilePermission.OWNER_EXECUTE,
        )
        private val FILE_OWNER_PERMS = setOf(PosixFilePermission.OWNER_WRITE)
    }
}

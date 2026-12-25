package dev.hononeko.koshin.proxy

import io.ktor.http.ContentType
import io.ktor.http.HeaderValueParam
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.attribute.FileTime
import java.util.concurrent.atomic.AtomicReference

/**
 * koshin's armored OpenPGP public key (`RENOVATE_PUBLIC_KEY_PATH`), served at `GET /api/v1/encryption-key` so tenants
 * can encrypt their registry credentials for Renovate's `encrypted` config. Cached by file mtime+size so high request
 * volume doesn't hammer disk I/O while a key rotated in a mounted Secret is served without a restart; [load] checks
 * the file once at startup and rejects private keys.
 */
class EncryptionKey(private val path: Path, private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO) {

    private data class CachedKey(val mtime: FileTime, val size: Long, val armored: String)

    private val cached = AtomicReference<CachedKey?>(null)

    /** Throws an [IOException] if the key can't be read, is blank, or isn't an armored OpenPGP public key. */
    suspend fun armored(): String = withContext(ioDispatcher) { read() }

    private fun read(): String {
        val attrs = Files.readAttributes(path, BasicFileAttributes::class.java)
        val size = attrs.size()
        if (size > MAX_KEY_BYTES) {
            throw IOException("$path exceeds maximum public key size of $MAX_KEY_BYTES bytes")
        }
        val mtime = attrs.lastModifiedTime()
        cached.get()?.takeIf { it.mtime == mtime && it.size == size }?.let { return it.armored }

        val key = validateArmoredKey(Files.readString(path))
        cached.set(CachedKey(mtime, size, key))
        return key
    }

    private fun validateArmoredKey(key: String): String {
        val error = when {
            key.isBlank() -> "$path is blank"

            key.contains(PRIVATE_KEY_MARKER, ignoreCase = true) ->
                "$path appears to contain a private key; refusing to serve it"

            !key.contains(PUBLIC_KEY_HEADER) || !key.contains(PUBLIC_KEY_FOOTER) ->
                "$path is not an ASCII-armored OpenPGP public key"

            else -> null
        }
        if (error != null) throw IOException(error)
        return key
    }

    companion object {
        val CONTENT_TYPE = ContentType("application", "pgp-keys", listOf(HeaderValueParam("charset", "utf-8")))
        private const val MAX_KEY_BYTES = 1024L * 1024L
        private const val PUBLIC_KEY_HEADER = "-----BEGIN PGP PUBLIC KEY BLOCK-----"
        private const val PUBLIC_KEY_FOOTER = "-----END PGP PUBLIC KEY BLOCK-----"
        private const val PRIVATE_KEY_MARKER = "PRIVATE KEY"

        /** The key at [path], if it's readable, valid, and not a private key. */
        fun load(path: String): EncryptionKey = EncryptionKey(Path.of(path)).also { key ->
            try {
                key.read()
            } catch (e: IOException) {
                throw IllegalArgumentException("Cannot read RENOVATE_PUBLIC_KEY_PATH $path: ${e.message}", e)
            }
        }
    }
}

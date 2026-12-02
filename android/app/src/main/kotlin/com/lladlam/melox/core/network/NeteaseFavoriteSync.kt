package com.lladlam.melox.core.network

import android.content.Context
import com.lladlam.melox.core.account.NeteaseSessionStore
import com.lladlam.melox.core.library.NeteaseLibraryClient
import java.util.concurrent.ConcurrentHashMap
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext

/**
 * 网易云「收藏」写库的唯一入口。
 *
 * 修复前每个入口各自 `runCatching { ops.setSongLiked(...) }`、发完不问结果，于是：
 *  1. 防抖 `delay(350)` 挂在**界面协程**上 —— 退到后台 / 关掉播放页 / 划走快照就被取消，
 *     点击只改了界面和本地歌单，网易云端一条记录都没有；第二天以服务端真值刷新，歌就「消失」。
 *  2. 失败被 `runCatching` 吞掉，用户看到红心，服务端没落库。
 *  3. `/api/song/like` 只写 like 关系，「我喜欢的音乐」歌单的 trackIds 由服务端后台任务
 *     **异步**同步 ⇒ MeloX 已收藏、网易云 App 里要等一会儿才出现。
 *
 * 这里改成应用级协程（SupervisorJob + IO）串行化每个 songId 的写入：
 *  - 同一首歌连点只按最后意图发一次（350ms 合并窗口）；
 *  - 失败落 [NeteaseFavoriteOutbox]，由 [NeteaseFavoriteOutboxDriver] 在下次启动/回前台续写；
 *  - like 成功后立刻把 trackIds 也写一遍（`playlist/manipulate/tracks` + `imme:true`），
 *    两个数据源同时更新，官方 App 刷新即见。
 */
internal object NeteaseFavoriteSync {
    /** 同一首歌两次点击的合并窗口。只合并同歌：跨歌串行会让批量收藏变成几十秒。 */
    private const val DEBOUNCE_MS = 350L
    private const val MAX_ATTEMPTS = 3

    private class Entry(val mutex: Mutex = Mutex()) {
        @Volatile var revision: Long = 0L
        @Volatile var desired: Boolean = false
    }

    private val entries = ConcurrentHashMap<Long, Entry>()
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    @Volatile private var appContext: Context? = null

    /** 由 `MeloXApplication.onCreate()` 注入一次。 */
    fun install(context: Context) {
        appContext = context.applicationContext
    }

    /**
     * 排一次收藏写入。
     *
     * @param queueOffline true 表示网络终究不可用时把最终状态记进待补写队列
     *   （[NeteaseFavoriteOutbox]），由下次启动/回前台续写。手动点「喜欢」传 true：
     *   那是用户的明确意图，宁可晚到也不能丢。
     * @param onResult 最终结果；同一首歌又有新点击代替它发请求时，这一次不再回调。
     */
    fun submit(
        context: Context,
        songId: Long,
        liked: Boolean,
        queueOffline: Boolean = true,
        onResult: (Result<Unit>) -> Unit = {},
    ) {
        if (songId <= 0L) return
        val app = context.applicationContext
        if (appContext == null) appContext = app
        val entry = entries.computeIfAbsent(songId) { Entry() }
        synchronized(entry) {
            entry.revision++
            entry.desired = liked
        }
        scope.launch {
            delay(DEBOUNCE_MS)
            // 每首歌一把锁：连点时后面的写入等前面的落库，最终状态一定最后写入。
            entry.mutex.withLock {
                val desired = synchronized(entry) { entry.desired }
                val result = write(app, songId, desired, queueOffline)
                val supersededByNewerWrite = synchronized(entry) {
                    val newer = entry.desired != desired
                    if (!newer) entries.remove(songId, entry)
                    newer
                }
                if (!supersededByNewerWrite) onResult(result)
            }
        }
    }

    /** 由 [NeteaseFavoriteOutboxDriver] 调用：把队列里的一条重新写一遍（含 trackIds 双写）。 */
    suspend fun replay(context: Context, songId: Long, liked: Boolean): Boolean =
        write(context.applicationContext, songId, liked, queueOffline = true).isSuccess

    private suspend fun write(
        app: Context,
        songId: Long,
        liked: Boolean,
        queueOffline: Boolean,
    ): Result<Unit> {
        val result = runCatching {
            retryNeteaseFavorite(maxAttempts = MAX_ATTEMPTS) {
                // ⚠ 每次重试都现读 cookie：MUSIC_U 会刷新，用启动时的旧 cookie
                //   重试只会一直拿到 301/401，最后被当成「网易云没保存」。
                NeteaseMusicOperationsClient(
                    cookieProvider = { NeteaseSessionStore.readCookie(app) },
                ).setSongLiked(songId, liked)
            }
        }
        // like 成功后立刻补写歌单 trackIds：like 关系才是权威记录，这一步只影响
        // 「官方 App 里是否立刻可见」，失败不影响主结果。
        if (result.isSuccess) {
            runCatching { syncLikedPlaylistTrack(app, songId, liked) }
        }
        val error = result.exceptionOrNull()
        // 301/400/401/403 ⇒ 没登录 / 登录失效：不是网络问题，排队重试毫无意义。
        val authFailure = error is NeteaseRequestException && error.code in setOf(301, 400, 401, 403)
        if (result.isSuccess) {
            NeteaseFavoriteOutbox.clear(songId)
        } else if (error !is CancellationException && !authFailure &&
            (queueOffline || NeteaseFavoriteOutbox.contains(songId))
        ) {
            NeteaseFavoriteOutbox.enqueue(songId, liked)
        }
        return result
    }

    /** 「我喜欢的音乐」歌单 id（specialType == 5）缓存；按 cookie 失效。 */
    private var cachedLikedPlaylistId = 0L
    private var cachedLikedPlaylistCookie = ""

    /**
     * 把 like 关系同步到「我喜欢的音乐」歌单的 trackIds。
     *
     * 服务端这两套数据是分开写的：`/api/song/like` 只改 like 关系，歌单页读的是
     * trackIds，由后台任务异步同步 ⇒ 只写 like 会出现「MeloX 已收藏、网易云没出现」。
     * 这里用 `playlist/manipulate/tracks`（`imme:true`）立即补齐。
     */
    private suspend fun syncLikedPlaylistTrack(app: Context, songId: Long, liked: Boolean) {
        val cookie = NeteaseSessionStore.readCookie(app)
        if (!NeteaseSessionStore.containsMusicU(cookie)) return
        val playlistId = resolveLikedPlaylistId(app, cookie)
        if (playlistId <= 0L) return
        val ops = NeteaseMusicOperationsClient(
            cookieProvider = { NeteaseSessionStore.readCookie(app) },
        )
        runCatching {
            if (liked) {
                ops.addSongToPlaylist(songId, playlistId)
            } else {
                ops.removeSongFromPlaylist(songId, playlistId)
            }
        }
    }

    /** 取「我喜欢的音乐」歌单 id（specialType == 5），按 cookie 缓存一次。 */
    private suspend fun resolveLikedPlaylistId(app: Context, cookie: String): Long {
        if (cachedLikedPlaylistId > 0L && cachedLikedPlaylistCookie == cookie) {
            return cachedLikedPlaylistId
        }
        val userId = runCatching {
            NeteaseSearchClient(cookieProvider = { cookie }).accountProfile(cookie).userId
        }.getOrDefault(0L)
        if (userId <= 0L) return 0L
        val id = withContext(Dispatchers.IO) {
            NeteaseLibraryClient(cookieProvider = { cookie }).userPlaylistsBlocking(userId)
        }.firstOrNull { it.specialType == 5 }?.id ?: return 0L
        cachedLikedPlaylistId = id
        cachedLikedPlaylistCookie = cookie
        return id
    }
}

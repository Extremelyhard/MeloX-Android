package com.lladlam.melox.core.network

import android.content.Context
import android.content.SharedPreferences

/**
 * 网易云收藏写库失败的「补写队列」。
 *
 * 背景：收藏是一次 `POST /api/song/like` 的**非幂等**写库。以前一旦这条请求在网络抖动 /
 * 限流 / 短暂未登录时失败，本地歌单照样乐观更新——用户以为收藏好了，第二天
 * 「我喜欢的音乐」按服务端真值刷新，这首歌就消失了。
 *
 * 设计：
 *  - 只记 `(songId, desired)`，同一首歌反复点按最后一次意图为准；
 *  - 一次成功或被服务端明确拒绝（301/400/401/403）都会从队列里删掉；
 *  - 顺序持久化（`SharedPreferences` 里一个 JSON 数组），重启进程后仍在；
 *  - 上限 [MAX_ENTRIES]，超出按插入顺序丢最旧的。
 */
internal object NeteaseFavoriteOutbox {
    private const val PREFS_NAME = "melox_netease_favorite_outbox"
    private const val KEY_QUEUE = "queue"
    private const val MAX_ENTRIES = 500

    private var prefs: SharedPreferences? = null

    fun install(context: Context) {
        prefs = context.applicationContext.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
    }

    fun contains(songId: Long): Boolean = read().any { it.first == songId }

    fun enqueue(songId: Long, liked: Boolean) {
        if (songId <= 0L) return
        synchronized(this) {
            val current = read().filterNot { it.first == songId }
            write((current + (songId to liked)).takeLast(MAX_ENTRIES))
        }
    }

    fun clear(songId: Long) {
        synchronized(this) {
            val current = read()
            val next = current.filterNot { it.first == songId }
            if (next.size != current.size) write(next)
        }
    }

    /** 弹出一条待补写项（用于重试驱动器）。 */
    fun peek(): Pair<Long, Boolean>? = synchronized(this) { read().firstOrNull() }

    fun size(): Int = read().size

    private fun read(): List<Pair<Long, Boolean>> {
        val raw = prefs?.getString(KEY_QUEUE, null) ?: return emptyList()
        if (raw.isBlank()) return emptyList()
        return runCatching {
            val array = org.json.JSONArray(raw)
            buildList {
                for (i in 0 until array.length()) {
                    val item = array.optJSONObject(i) ?: continue
                    val id = item.optLong("id", 0L)
                    if (id > 0L) add(id to item.optBoolean("liked", false))
                }
            }
        }.getOrDefault(emptyList())
    }

    private fun write(queue: List<Pair<Long, Boolean>>) {
        val array = org.json.JSONArray()
        queue.forEach { (id, liked) ->
            array.put(org.json.JSONObject().put("id", id).put("liked", liked))
        }
        prefs?.edit()?.putString(KEY_QUEUE, array.toString())?.apply()
    }
}

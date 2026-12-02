package com.lladlam.melox.playback

import android.content.Context
import com.lladlam.melox.core.music.model.SourceId
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow

/** Legacy records can be sent only to the specific release reviewed for this migration. */
internal object KuwoPluginCompatibility {
    val source = requireNotNull(SourceId.parse("plugin:org.melox.kuwo"))
    private val trustedDigests = setOf(
        "b2dc08b120c0462bd6f3f93e3a66a2ce21d52b64fba0e73e7f3d1d167b9cdd1a",
        "e30fcdf8749575769c65ac121b7fc9b863c9045e0d489682c5898ac986e43a1b",
    )
    private const val Key = "kuwo_legacy_playback"
    private val state = MutableStateFlow(false)
    val enabled = state.asStateFlow()
    private var initialized = false

    @Synchronized
    fun initialize(context: Context) {
        if (initialized) return
        state.value = preferences(context).getBoolean(Key, false)
        initialized = true
    }

    @Synchronized
    fun setEnabled(context: Context, enabled: Boolean) {
        preferences(context).edit().putBoolean(Key, enabled).apply()
        state.value = enabled
        initialized = true
    }

    fun isTrusted(digest: String): Boolean = digest in trustedDigests

    fun approved(digest: String): Boolean = state.value && isTrusted(digest)

    private fun preferences(context: Context) =
        context.applicationContext.getSharedPreferences("melox_source_migration", Context.MODE_PRIVATE)
}

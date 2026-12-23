package com.quantlens.app

import android.content.Context
import android.media.AudioAttributes
import android.media.MediaPlayer
import android.os.Handler
import android.os.Looper
import java.io.File

/** Plays the user's chosen alert-tone file (copied into the app's private storage) for a limited time. */
object TonePlayer {
    const val MAX_BYTES = 15L * 1024 * 1024
    private val main = Handler(Looper.getMainLooper())
    private var player: MediaPlayer? = null
    private var stopper: Runnable? = null

    fun file(ctx: Context) = File(File(ctx.filesDir, "quantlens").apply { mkdirs() }, "alert_tone")
    fun exists(ctx: Context) = file(ctx).let { it.isFile && it.length() > 0 }

    @Synchronized
    fun play(ctx: Context, stream: String, maxSeconds: Int): Boolean {
        if (!exists(ctx)) return false
        stop()
        return try {
            val mp = MediaPlayer()
            mp.setAudioAttributes(
                AudioAttributes.Builder()
                    .setUsage(if (stream == "alarm") AudioAttributes.USAGE_ALARM else AudioAttributes.USAGE_NOTIFICATION)
                    .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION).build())
            mp.setDataSource(file(ctx).absolutePath)
            mp.setOnCompletionListener { stop() }
            mp.setOnErrorListener { _, _, _ -> stop(); true }
            mp.prepare()
            mp.start()
            player = mp
            val r = Runnable { stop() }
            stopper = r
            main.postDelayed(r, maxSeconds.coerceIn(1, 30) * 1000L)
            true
        } catch (_: Throwable) { stop(); false }
    }

    @Synchronized
    fun stop() {
        stopper?.let { main.removeCallbacks(it) }
        stopper = null
        player?.let {
            try { if (it.isPlaying) it.stop() } catch (_: Throwable) {}
            try { it.release() } catch (_: Throwable) {}
        }
        player = null
    }
}

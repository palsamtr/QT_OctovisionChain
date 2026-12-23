package com.quantlens.app

import android.content.Context
import com.chaquo.python.Python
import com.chaquo.python.android.AndroidPlatform
import java.io.File

/** Starts the embedded Python engine once per process and hands out the local UI address. */
object Backend {
    @Volatile private var started = false
    @Volatile var port: Int = 0
    @Volatile var token: String = ""

    @Synchronized
    fun ensureStarted(ctx: Context) {
        if (started) return
        if (!Python.isStarted()) Python.start(AndroidPlatform(ctx.applicationContext))
        val home = File(ctx.filesDir, "quantlens").apply { mkdirs() }.absolutePath
        // Visible folder: Android/data/com.quantlens.app/files/QuantLens  (created now, so it shows up straight away)
        val shared = ctx.applicationContext.getExternalFilesDir(null)
            ?.let { File(it, "QuantLens").apply { mkdirs() }.absolutePath } ?: ""
        val srv = Python.getInstance().getModule("ql_android.server")
        val r = srv.callAttr("start_android", home, shared).asList()
        port = r[0].toInt()
        token = r[1].toString()
        started = true
    }

    fun url() = "http://127.0.0.1:$port/?t=$token"

    private fun server() = Python.getInstance().getModule("ql_android.server")
    fun popNotifications(): String = server().callAttr("pop_notifications").toString()
    fun liveRunning(): Boolean = server().callAttr("live_running").toBoolean()
    fun stopAll() { try { server().callAttr("stop") } catch (_: Throwable) {} }
}

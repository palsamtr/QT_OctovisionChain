package com.quantlens.app

import android.app.Activity
import android.app.PendingIntent
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.PackageInstaller
import android.net.Uri
import android.os.Build
import android.provider.Settings
import org.json.JSONObject
import java.io.File
import java.net.HttpURLConnection
import java.net.URL

/**
 * Self-update from a PRIVATE GitHub repo's latest Release (built by the GitHub Action).
 * Checks the release, downloads the APK with the saved token, and hands it to Android's installer.
 * Android always shows its own "Install / Update" confirmation; the app cannot skip that.
 * Touches nothing in the engine or the databases: the new APK installs over this one and keeps all data.
 */
class Updater(private val act: Activity, private val emit: (String) -> Unit) {
    private val prefs = act.getSharedPreferences("ql_update", Context.MODE_PRIVATE)
    private val action = "com.quantlens.app.UPDATE_RESULT"
    private var asset: JSONObject? = null
    @Volatile private var busy = false

    private val receiver = object : BroadcastReceiver() {
        override fun onReceive(c: Context, i: Intent) {
            when (val st = i.getIntExtra(PackageInstaller.EXTRA_STATUS, -1)) {
                PackageInstaller.STATUS_PENDING_USER_ACTION -> {
                    val next = if (Build.VERSION.SDK_INT >= 33) i.getParcelableExtra(Intent.EXTRA_INTENT, Intent::class.java)
                               else @Suppress("DEPRECATION") i.getParcelableExtra<Intent>(Intent.EXTRA_INTENT)
                    next?.let { it.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK); c.startActivity(it) }
                }
                PackageInstaller.STATUS_SUCCESS -> status("installed", "Updated.")
                PackageInstaller.STATUS_FAILURE_CONFLICT, PackageInstaller.STATUS_FAILURE_INCOMPATIBLE ->
                    status("error", "Android refused the update because this APK is signed with a different key than the installed app. " +
                        "Export the databases, uninstall once, install this APK and import them. Later updates will work in place.")
                else -> status("error", "Install not completed (code $st): " + (i.getStringExtra(PackageInstaller.EXTRA_STATUS_MESSAGE) ?: ""))
            }
        }
    }

    init {
        val f = IntentFilter(action)
        if (Build.VERSION.SDK_INT >= 33) act.registerReceiver(receiver, f, Context.RECEIVER_NOT_EXPORTED) else act.registerReceiver(receiver, f)
    }

    fun close() { try { act.unregisterReceiver(receiver) } catch (_: Exception) {} }

    private fun status(state: String, msg: String, extra: JSONObject? = null) {
        val o = (extra ?: JSONObject()).put("state", state).put("msg", msg)
        emit(o.toString())
    }

    @Suppress("DEPRECATION")
    private fun versionCode(): Long = act.packageManager.getPackageInfo(act.packageName, 0).let {
        if (Build.VERSION.SDK_INT >= 28) it.longVersionCode else it.versionCode.toLong()
    }
    private fun versionName(): String = act.packageManager.getPackageInfo(act.packageName, 0).versionName ?: ""

    fun config(): String = JSONObject().put("repo", prefs.getString("repo", "") ?: "")
        .put("hasToken", !prefs.getString("token", "").isNullOrEmpty())
        .put("versionCode", versionCode()).put("versionName", versionName()).toString()

    fun save(repo: String, token: String) {
        val r = repo.trim().removePrefix("https://github.com/").trim('/').removeSuffix(".git")
        prefs.edit().putString("repo", r).apply { if (token.isNotBlank()) putString("token", token.trim()) }.apply()
    }

    private fun open(url: String, accept: String, auth: Boolean): HttpURLConnection {
        val c = URL(url).openConnection() as HttpURLConnection
        c.connectTimeout = 20000; c.readTimeout = 60000; c.instanceFollowRedirects = false
        c.setRequestProperty("Accept", accept)
        c.setRequestProperty("User-Agent", "QuantLens-Android")
        if (auth) {
            c.setRequestProperty("Authorization", "Bearer " + prefs.getString("token", ""))
            c.setRequestProperty("X-GitHub-Api-Version", "2022-11-28")
        }
        return c
    }

    fun check() {
        if (busy) return
        val repo = prefs.getString("repo", "") ?: ""
        if (!repo.contains("/") || prefs.getString("token", "").isNullOrEmpty()) {
            status("error", "Enter the repo (owner/name) and a GitHub token, then press Save."); return
        }
        busy = true
        status("working", "Checking GitHub...")
        Thread {
            try {
                val c = open("https://api.github.com/repos/$repo/releases/latest", "application/vnd.github+json", true)
                val code = c.responseCode
                if (code == 401 || code == 403) { status("error", "GitHub refused the token (HTTP $code). Check it has read access to the repo."); return@Thread }
                if (code == 404) { status("error", "No release found. Check the repo name, and that the GitHub Action has published a release."); return@Thread }
                if (code != 200) { status("error", "GitHub answered HTTP $code."); return@Thread }
                val rel = JSONObject(c.inputStream.bufferedReader().readText())
                val tag = rel.optString("tag_name")
                val remote = tag.filter { it.isDigit() }.toLongOrNull() ?: 0L
                val assets = rel.optJSONArray("assets")
                var apk: JSONObject? = null
                if (assets != null) for (i in 0 until assets.length()) if (assets.getJSONObject(i).optString("name").endsWith(".apk")) apk = assets.getJSONObject(i)
                val cur = versionCode()
                if (apk == null) { status("error", "Release $tag has no APK file."); return@Thread }
                if (remote <= cur) { asset = null; status("uptodate", "You are up to date (build $cur).", JSONObject().put("remote", remote)); return@Thread }
                asset = apk
                status("available", "Update available: build $remote (you have $cur).",
                    JSONObject().put("remote", remote).put("notes", rel.optString("body").take(400)))
            } catch (t: Throwable) {
                status("error", "Could not reach GitHub: " + (t.message ?: t.toString()))
            } finally { busy = false }
        }.start()
    }

    fun install() {
        if (busy) return
        val a = asset ?: run { status("error", "Press Check for update first."); return }
        if (Build.VERSION.SDK_INT >= 26 && !act.packageManager.canRequestPackageInstalls()) {
            status("perm", "Allow QuantLens to install apps on the next screen, then come back and press Install again.")
            act.startActivity(Intent(Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES, Uri.parse("package:" + act.packageName)))
            return
        }
        busy = true
        status("working", "Downloading...")
        Thread {
            try {
                val repo = prefs.getString("repo", "") ?: ""
                var c = open("https://api.github.com/repos/$repo/releases/assets/${a.getLong("id")}", "application/octet-stream", true)
                var code = c.responseCode
                if (code in 301..308) {                      // the file itself lives on another host: do NOT send the token there
                    val loc = c.getHeaderField("Location"); c.disconnect()
                    c = open(loc, "application/octet-stream", false); code = c.responseCode
                }
                if (code != 200) { status("error", "Download failed (HTTP $code)."); return@Thread }
                val total = c.contentLengthLong
                val f = File(act.cacheDir, "update.apk")
                var done = 0L; var lastPct = -1
                c.inputStream.use { ins -> f.outputStream().use { out ->
                    val buf = ByteArray(65536)
                    while (true) {
                        val n = ins.read(buf); if (n < 0) break
                        out.write(buf, 0, n); done += n
                        if (total > 0) { val p = (done * 100 / total).toInt(); if (p != lastPct && p % 5 == 0) { lastPct = p; status("working", "Downloading... $p%") } }
                    }
                } }
                if (f.length() < 100000) { status("error", "Downloaded file looks wrong (${f.length()} bytes)."); return@Thread }
                status("working", "Opening Android installer...")
                val pi = act.packageManager.packageInstaller
                val id = pi.createSession(PackageInstaller.SessionParams(PackageInstaller.SessionParams.MODE_FULL_INSTALL))
                pi.openSession(id).use { s ->
                    f.inputStream().use { i -> s.openWrite("quantlens", 0, f.length()).use { o -> i.copyTo(o); s.fsync(o) } }
                    val pend = PendingIntent.getBroadcast(act, id, Intent(action).setPackage(act.packageName),
                        PendingIntent.FLAG_UPDATE_CURRENT or (if (Build.VERSION.SDK_INT >= 31) PendingIntent.FLAG_MUTABLE else 0))
                    s.commit(pend.intentSender)
                }
            } catch (t: Throwable) {
                status("error", "Update failed: " + (t.message ?: t.toString()))
            } finally { busy = false }
        }.start()
    }
}

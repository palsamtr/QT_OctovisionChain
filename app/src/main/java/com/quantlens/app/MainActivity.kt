package com.quantlens.app

import android.Manifest
import android.app.Activity
import android.content.Intent
import android.content.pm.PackageManager
import android.net.Uri
import java.io.File
import android.provider.DocumentsContract
import android.os.Build
import android.os.Bundle
import android.app.NotificationManager
import android.os.PowerManager
import android.media.MediaPlayer
import android.provider.OpenableColumns
import android.provider.Settings
import android.webkit.JavascriptInterface
import android.webkit.ValueCallback
import org.json.JSONObject
import android.webkit.WebChromeClient
import android.webkit.WebView
import android.webkit.WebViewClient

class MainActivity : Activity() {
    private lateinit var web: WebView
    private var chooser: ValueCallback<Array<Uri>>? = null
    private lateinit var updater: Updater

    companion object { @Volatile var visible = false }

    override fun onResume() { super.onResume(); visible = true }
    override fun onPause() { visible = false; super.onPause() }

    /** Asked once: needed for the signal popup to appear while another app is open or the phone is locked. */
    private fun askPopupPermission() {
        val prefs = getSharedPreferences("popup", MODE_PRIVATE)
        if (Settings.canDrawOverlays(this) || prefs.getBoolean("asked", false)) return
        prefs.edit().putBoolean("asked", true).apply()
        android.app.AlertDialog.Builder(this)
            .setTitle("Signal popup")
            .setMessage("To show signals as a popup over other apps, allow \"Display over other apps\" for QuantLens.")
            .setPositiveButton("Allow") { _, _ ->
                try { startActivity(Intent(Settings.ACTION_MANAGE_OVERLAY_PERMISSION, Uri.parse("package:$packageName"))) }
                catch (_: Throwable) { }
            }
            .setNegativeButton("Later", null).show()
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        updater = Updater(this) { json -> js("window.onUpdate(" + JSONObject.quote(json) + ")") }
        if (Build.VERSION.SDK_INT >= 33 &&
            checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED) {
            requestPermissions(arrayOf(Manifest.permission.POST_NOTIFICATIONS), 1)
        }
        web = WebView(this)
        setContentView(web)
        web.settings.javaScriptEnabled = true
        web.settings.domStorageEnabled = true
        configureTheme()
        web.webViewClient = object : WebViewClient() {
            // The page is local; never navigate the WebView (or its JS bridge) to anywhere else.
            override fun shouldOverrideUrlLoading(v: WebView, req: android.webkit.WebResourceRequest): Boolean =
                req.url.host != "127.0.0.1"
        }
        web.addJavascriptInterface(Bridge(), "QLAndroid")
        web.webChromeClient = object : WebChromeClient() {
            override fun onShowFileChooser(w: WebView, cb: ValueCallback<Array<Uri>>, p: FileChooserParams): Boolean {
                chooser?.onReceiveValue(null)
                chooser = cb
                val i = Intent(Intent.ACTION_OPEN_DOCUMENT).apply {
                    addCategory(Intent.CATEGORY_OPENABLE)
                    type = "*/*"
                    putExtra(Intent.EXTRA_ALLOW_MULTIPLE, true)
                }
                startActivityForResult(i, 42)
                return true
            }
        }
        Thread {
            try {
                Backend.ensureStarted(this)
                runOnUiThread { web.loadUrl(Backend.url()) }
            } catch (t: Throwable) {
                runOnUiThread { web.loadData("<h3>QuantLens failed to start</h3><pre>${t}</pre>", "text/html", "utf-8") }
            }
        }.start()
        startForegroundService(Intent(this, LiveService::class.java))
        askPopupPermission()
    }

    /** The page chooses its own light/dark colours (Settings -> Screen theme), so stop Android re-darkening it. */
    @Suppress("DEPRECATION")
    private fun configureTheme() {
        if (Build.VERSION.SDK_INT in 29..32) web.settings.forceDark = android.webkit.WebSettings.FORCE_DARK_OFF
        web.setBackgroundColor(android.graphics.Color.parseColor("#0f1218"))      // no white flash while the page loads
    }

    /** Only used by the app's own Settings page: reports phone state and opens the system settings pages. */
    private var exportSource = ""

    private fun pickTree(code: Int) = runOnUiThread {
        try { startActivityForResult(Intent(Intent.ACTION_OPEN_DOCUMENT_TREE), code) }
        catch (_: Throwable) { js("window.onFolderMsg('No folder picker on this phone.')") }
    }

    /** Export: copy the exported files into the chosen folder. Import: copy them out of it for the engine. */
    private fun copyTree(tree: Uri, export: Boolean) = Thread {
        try {
            val dirId = DocumentsContract.getTreeDocumentId(tree)
            val found = HashMap<String, Uri>()
            contentResolver.query(DocumentsContract.buildChildDocumentsUriUsingTree(tree, dirId),
                arrayOf(DocumentsContract.Document.COLUMN_DOCUMENT_ID, DocumentsContract.Document.COLUMN_DISPLAY_NAME),
                null, null, null)?.use { c ->
                while (c.moveToNext()) found[c.getString(1)] = DocumentsContract.buildDocumentUriUsingTree(tree, c.getString(0))
            }
            fun wanted(n: String) = n.endsWith(".db") || n == "quantlens_notes.zip"
            if (export) {
                val dir = DocumentsContract.buildDocumentUriUsingTree(tree, dirId)
                val files = File(exportSource).listFiles()?.filter { wanted(it.name) } ?: emptyList()
                for (f in files) {
                    val doc = found[f.name]
                        ?: DocumentsContract.createDocument(contentResolver, dir, "application/octet-stream", f.name)
                        ?: throw Exception("cannot create ${f.name}")
                    contentResolver.openOutputStream(doc, "wt")!!.use { out -> f.inputStream().use { it.copyTo(out) } }
                }
                js("window.onFolderMsg(${JSONObject.quote("Saved ${files.size} file(s) to the chosen folder.")})")
            } else {
                val target = File(cacheDir, "picked").apply { deleteRecursively(); mkdirs() }
                for ((name, doc) in found) if (wanted(name))
                    contentResolver.openInputStream(doc)!!.use { i -> File(target, name).outputStream().use { i.copyTo(it) } }
                js("window.onFolderPicked(${JSONObject.quote(target.absolutePath)})")
            }
        } catch (e: Throwable) {
            js("window.onFolderMsg(${JSONObject.quote("Error: " + e.message)})")
        }
    }.start()

    inner class Bridge {
        @JavascriptInterface fun exportTo(source: String) { exportSource = source; pickTree(43) }
        @JavascriptInterface fun importFrom() { pickTree(44) }
        @JavascriptInterface fun openTv(symbol: String) {
            runOnUiThread {
                try { startActivity(Intent(Intent.ACTION_VIEW, Uri.parse("https://in.tradingview.com/chart/?symbol=" + Uri.encode(symbol)))) }
                catch (_: Throwable) { }
            }
        }
        @JavascriptInterface fun info(): String {
            val nm = getSystemService(NotificationManager::class.java)
            val pm = getSystemService(POWER_SERVICE) as PowerManager
            val perm = if (Build.VERSION.SDK_INT >= 33)
                checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) == PackageManager.PERMISSION_GRANTED else true
            return JSONObject().put("permission", perm).put("enabled", nm.areNotificationsEnabled())
                .put("battery", pm.isIgnoringBatteryOptimizations(packageName)).put("sdk", Build.VERSION.SDK_INT).toString()
        }
        /** True when the phone is in night / dark mode (the page uses this for the "Auto" theme). */
        @JavascriptInterface fun isNight(): Boolean =
            (resources.configuration.uiMode and android.content.res.Configuration.UI_MODE_NIGHT_MASK) ==
                android.content.res.Configuration.UI_MODE_NIGHT_YES
        @JavascriptInterface fun askPermission() {
            runOnUiThread { if (Build.VERSION.SDK_INT >= 33) requestPermissions(arrayOf(Manifest.permission.POST_NOTIFICATIONS), 1) }
        }
        @JavascriptInterface fun openNotificationSettings() {
            runOnUiThread { startActivity(Intent(Settings.ACTION_APP_NOTIFICATION_SETTINGS).putExtra(Settings.EXTRA_APP_PACKAGE, packageName)) }
        }
        @JavascriptInterface fun openBatterySettings() {
            runOnUiThread {
                try {   // one-tap system dialog "allow to always run in background?"
                    startActivity(Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS).setData(Uri.parse("package:$packageName")))
                } catch (_: Throwable) {
                    startActivity(Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS))
                }
            }
        }
        @JavascriptInterface fun pickTone() {
            runOnUiThread {
                startActivityForResult(Intent(Intent.ACTION_OPEN_DOCUMENT).apply {
                    addCategory(Intent.CATEGORY_OPENABLE); type = "audio/*" }, 43)
            }
        }
        /** Copies an exported signals file into the phone's Downloads folder (and optionally opens the share sheet). */
        @JavascriptInterface fun saveExport(path: String, mime: String, share: Boolean) {
            Thread {
                try {
                    val src = java.io.File(path)
                    require(src.isFile && src.parentFile?.name == "Export") { "not an export file" }
                    var uri: Uri? = null
                    var where = "the Export folder"
                    if (Build.VERSION.SDK_INT >= 29) {
                        val cv = android.content.ContentValues().apply {
                            put(android.provider.MediaStore.MediaColumns.DISPLAY_NAME, src.name)
                            put(android.provider.MediaStore.MediaColumns.MIME_TYPE, mime)
                            put(android.provider.MediaStore.MediaColumns.RELATIVE_PATH, "Download/QuantLens")
                        }
                        uri = contentResolver.insert(android.provider.MediaStore.Downloads.EXTERNAL_CONTENT_URI, cv)
                        uri?.let { u -> contentResolver.openOutputStream(u)!!.use { o -> src.inputStream().use { it.copyTo(o) } }; where = "Downloads/QuantLens" }
                    }
                    if (share && uri != null) {
                        runOnUiThread {
                            startActivity(Intent.createChooser(Intent(Intent.ACTION_SEND).apply {
                                type = mime; putExtra(Intent.EXTRA_STREAM, uri); addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
                            }, "Share signals"))
                        }
                    }
                    js("window.onExportDone(true," + JSONObject.quote("Saved " + src.name + " to " + where) + ")")
                } catch (t: Throwable) {
                    js("window.onExportDone(false," + JSONObject.quote("Saved in the Export folder only: " + (t.message ?: t.toString())) + ")")
                }
            }.start()
        }
        @JavascriptInterface fun updConfig(): String = updater.config()
        @JavascriptInterface fun updSave(repo: String, token: String) = updater.save(repo, token)
        @JavascriptInterface fun updCheck() = updater.check()
        @JavascriptInterface fun updInstall() = updater.install()
        /** Opens an attachment (PDF, document, audio...) in whatever app on the phone can show it. */
        @JavascriptInterface fun openFile(path: String, mime: String) {
            Thread {
                try {
                    val src = java.io.File(path)
                    require(src.isFile && src.canonicalPath.contains("/notes/files/")) { "not an attachment" }
                    require(Build.VERSION.SDK_INT >= 29) { "needs Android 10 or newer" }
                    val name = src.name.substringAfter('_', src.name)
                    val cv = android.content.ContentValues().apply {
                        put(android.provider.MediaStore.MediaColumns.DISPLAY_NAME, name)
                        put(android.provider.MediaStore.MediaColumns.MIME_TYPE, mime)
                        put(android.provider.MediaStore.MediaColumns.RELATIVE_PATH, "Download/QuantLens/Attachments")
                    }
                    val uri = contentResolver.insert(android.provider.MediaStore.Downloads.EXTERNAL_CONTENT_URI, cv)!!
                    contentResolver.openOutputStream(uri)!!.use { o -> src.inputStream().use { it.copyTo(o) } }
                    runOnUiThread {
                        try {
                            startActivity(Intent.createChooser(Intent(Intent.ACTION_VIEW).apply {
                                setDataAndType(uri, mime); addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
                            }, "Open attachment"))
                        } catch (t: Throwable) { js("alert(" + JSONObject.quote("No app can open this file. It was saved to Downloads/QuantLens/Attachments.") + ")") }
                    }
                } catch (t: Throwable) {
                    js("alert(" + JSONObject.quote("Could not open the attachment: " + (t.message ?: t.toString())) + ")")
                }
            }.start()
        }
        @JavascriptInterface fun clearTone() { TonePlayer.stop(); TonePlayer.file(this@MainActivity).delete() }
        @JavascriptInterface fun toneInfo(): String = JSONObject().put("exists", TonePlayer.exists(this@MainActivity)).toString()
        @JavascriptInterface fun playTone(stream: String, seconds: Int): Boolean = TonePlayer.play(this@MainActivity, stream, seconds)
    }

    @Deprecated("kept to avoid an AndroidX dependency")
    override fun onActivityResult(requestCode: Int, resultCode: Int, data: Intent?) {
        if (requestCode == 43 || requestCode == 44) {
            val tree = data?.data
            if (resultCode == RESULT_OK && tree != null) copyTree(tree, requestCode == 43)
            else js("window.onFolderMsg('Cancelled.')")
            return
        }
        if (requestCode == 42) {
            val uris = mutableListOf<Uri>()
            if (resultCode == RESULT_OK && data != null) {
                data.clipData?.let { c -> for (k in 0 until c.itemCount) uris.add(c.getItemAt(k).uri) }
                data.data?.let { uris.add(it) }
            }
            chooser?.onReceiveValue(if (uris.isEmpty()) null else uris.toTypedArray())
            chooser = null
        } else if (requestCode == 43) {
            val uri = data?.data
            if (resultCode == RESULT_OK && uri != null) Thread { importTone(uri) }.start()
        } else super.onActivityResult(requestCode, resultCode, data)
    }

    private fun js(code: String) = runOnUiThread { web.evaluateJavascript(code, null) }

    /** Copy the chosen audio file into private storage (so it keeps working later) after checking it plays. */
    private fun importTone(uri: Uri) {
        val dest = TonePlayer.file(this)
        val tmp = java.io.File(dest.parentFile, "alert_tone.tmp")
        try {
            var name = "tone"
            contentResolver.query(uri, null, null, null, null)?.use { c ->
                val i = c.getColumnIndex(OpenableColumns.DISPLAY_NAME)
                if (i >= 0 && c.moveToFirst()) name = c.getString(i) ?: name
            }
            var total = 0L
            contentResolver.openInputStream(uri)!!.use { input ->
                tmp.outputStream().use { out ->
                    val buf = ByteArray(65536)
                    while (true) {
                        val n = input.read(buf)
                        if (n <= 0) break
                        total += n
                        if (total > TonePlayer.MAX_BYTES) throw IllegalStateException("File is larger than 15 MB")
                        out.write(buf, 0, n)
                    }
                }
            }
            val mp = MediaPlayer()
            try { mp.setDataSource(tmp.absolutePath); mp.prepare() } finally { mp.release() }   // must be a playable audio file
            tmp.copyTo(dest, overwrite = true)
            tmp.delete()
            js("window.onToneChosen(" + JSONObject.quote(name) + ")")
        } catch (t: Throwable) {
            tmp.delete()
            js("window.onToneError(" + JSONObject.quote(t.message ?: "not a playable audio file") + ")")
        }
    }

    @Deprecated("kept to avoid an AndroidX dependency")
    override fun onBackPressed() { if (web.canGoBack()) web.goBack() else moveTaskToBack(true) }

    override fun onDestroy() {
        try { updater.close() } catch (_: Exception) {}
        super.onDestroy()
    }
}

package com.quantlens.app

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Intent
import android.content.pm.ServiceInfo
import android.net.wifi.WifiManager
import android.os.Build
import android.os.IBinder
import android.os.PowerManager
import android.provider.Settings
import org.json.JSONArray
import org.json.JSONObject

private data class Quad(val a: String, val b: String, val c: Boolean, val d: Boolean)

/**
 * Keeps the app process (and so the Python live loop) alive while the screen is off or the phone is locked,
 * and turns alerts found by the engine into phone notifications. It makes no trading/matching decisions.
 */
class LiveService : Service() {
    @Volatile private var running = false
    private var wake: PowerManager.WakeLock? = null
    private var wifi: WifiManager.WifiLock? = null

    override fun onBind(i: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == "STOP") { Backend.stopAll(); stopSelf(); return START_NOT_STICKY }
        val nm = getSystemService(NotificationManager::class.java)
        nm.createNotificationChannel(NotificationChannel("status", "QuantLens status", NotificationManager.IMPORTANCE_LOW))
        // Android fixes a channel's sound/vibration once created, so one channel per combination;
        // the app picks the channel from the Settings page (sound / vibrate switches).
        for ((id, name, snd, vib) in listOf(
            Quad("alerts_sv", "QuantLens alerts (sound + vibrate)", true, true),
            Quad("alerts_s", "QuantLens alerts (sound)", true, false),
            Quad("alerts_v", "QuantLens alerts (vibrate only)", false, true),
            Quad("alerts_q", "QuantLens alerts (silent)", false, false))) {
            nm.createNotificationChannel(NotificationChannel(id, name,
                if (snd || vib) NotificationManager.IMPORTANCE_HIGH else NotificationManager.IMPORTANCE_LOW).apply {
                enableVibration(vib)
                if (!snd) setSound(null, null)
                lockscreenVisibility = Notification.VISIBILITY_PUBLIC
            })
        }
        val open = PendingIntent.getActivity(this, 0, Intent(this, MainActivity::class.java), PendingIntent.FLAG_IMMUTABLE)
        val stop = PendingIntent.getService(this, 1, Intent(this, LiveService::class.java).setAction("STOP"), PendingIntent.FLAG_IMMUTABLE)
        val n = Notification.Builder(this, "status").setContentTitle("QuantLens running")
            .setContentText("Matching engine active").setSmallIcon(android.R.drawable.ic_dialog_info)
            .setContentIntent(open).addAction(Notification.Action.Builder(null, "Stop", stop).build()).setOngoing(true).build()
        // "specialUse" has no daily time limit (dataSync services are time-limited on newer Android versions).
        if (Build.VERSION.SDK_INT >= 34) startForeground(1, n, ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE)
        else if (Build.VERSION.SDK_INT >= 29) startForeground(1, n, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
        else startForeground(1, n)
        if (!running) {
            running = true
            Thread {
                var id = 100
                while (running) {
                    try {
                        Backend.ensureStarted(this)
                        if (Backend.liveRunning()) holdLocks() else releaseLocks()
                        val arr = JSONArray(Backend.popNotifications())
                        for (k in 0 until arr.length()) deliver(nm, arr.getJSONObject(k), id++)
                    } catch (_: Throwable) { }
                    try { Thread.sleep(2000) } catch (_: InterruptedException) { }
                }
            }.start()
        }
        return START_STICKY
    }

    /** Keep the CPU and Wi-Fi awake while live matching runs, so a locked / screen-off phone keeps polling. */
    @Suppress("DEPRECATION")
    private fun holdLocks() {
        if (wake?.isHeld != true) {
            wake = (getSystemService(POWER_SERVICE) as PowerManager)
                .newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "quantlens:live").apply { acquire(30 * 60 * 1000L) }
        }
        if (wifi?.isHeld != true) {
            try {
                if (wifi == null) wifi = (applicationContext.getSystemService(WIFI_SERVICE) as WifiManager)
                    .createWifiLock(WifiManager.WIFI_MODE_FULL_HIGH_PERF, "quantlens:wifi").apply { setReferenceCounted(false) }
                wifi?.acquire()
            } catch (_: Throwable) { }
        }
    }

    private fun releaseLocks() {
        wake?.let { if (it.isHeld) it.release() }
        wifi?.let { if (it.isHeld) it.release() }
    }

    @Suppress("DEPRECATION")
    private fun wakeScreen() {
        try {
            (getSystemService(POWER_SERVICE) as PowerManager).newWakeLock(
                PowerManager.SCREEN_BRIGHT_WAKE_LOCK or PowerManager.ACQUIRE_CAUSES_WAKEUP or PowerManager.ON_AFTER_RELEASE,
                "quantlens:alert").acquire(8000L)           // screen lights up; the phone stays locked
        } catch (_: Throwable) { }
    }

    private fun deliver(nm: NotificationManager, o: JSONObject, id: Int) {
        val snd = o.optBoolean("sound", true)
        val vib = o.optBoolean("vibrate", true)
        val custom = o.optBoolean("tone", false) && TonePlayer.exists(this)
        val channelSound = snd && !custom            // a custom tone is played by the app, so the channel stays silent
        val ch = when { channelSound && vib -> "alerts_sv"; channelSound -> "alerts_s"; vib -> "alerts_v"; else -> "alerts_q" }
        val wake = o.optBoolean("wake", true)
        if (wake) wakeScreen()
        val popup = Intent(this, PopupActivity::class.java)
            .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            .putExtra("title", o.optString("title"))
            .putExtra("detail", o.optString("detail", o.optString("body")))
            .putExtra("wake", wake)
        // tapping the notification opens the same popup
        val tap = PendingIntent.getActivity(this, id, popup, PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT)
        nm.notify(id, Notification.Builder(this, ch).setContentTitle(o.optString("title"))
            .setContentText(o.optString("body")).setStyle(Notification.BigTextStyle().bigText(o.optString("body")))
            .setSmallIcon(android.R.drawable.ic_dialog_alert).setContentIntent(tap).setAutoCancel(true)
            .setVisibility(Notification.VISIBILITY_PUBLIC).build())
        // Android lets a background app open a window only with the "display over other apps" permission
        if (MainActivity.visible || PopupActivity.visible || Settings.canDrawOverlays(this)) {
            try { startActivity(popup) } catch (_: Throwable) { }
        }
        if (custom) TonePlayer.play(this, o.optString("tone_stream", "notification"), o.optInt("tone_max_seconds", 10))
    }

    override fun onDestroy() {
        running = false
        TonePlayer.stop()
        releaseLocks()
        super.onDestroy()
    }
}

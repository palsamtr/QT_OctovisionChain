package com.quantlens.app

import android.app.Activity
import android.content.Intent
import android.os.Build
import android.os.Bundle
import android.view.WindowManager
import android.widget.Button
import android.widget.LinearLayout
import android.widget.ScrollView
import android.widget.TextView

/** Popup showing the data of a new signal. Signals arriving while it is open are added on top. */
class PopupActivity : Activity() {
    companion object { @Volatile var visible = false }

    private val items = mutableListOf<String>()
    private lateinit var text: TextView
    private lateinit var scroll: ScrollView

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        val pad = (16 * resources.displayMetrics.density).toInt()
        text = TextView(this).apply { textSize = 15f; setTextIsSelectable(true) }
        scroll = ScrollView(this).apply { addView(text) }
        val close = Button(this).apply { this.text = "Close"; setOnClickListener { finish() } }
        val open = Button(this).apply {
            this.text = "Open app"
            setOnClickListener {
                startActivity(Intent(this@PopupActivity, MainActivity::class.java)
                    .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK))
                finish()
            }
        }
        val buttons = LinearLayout(this).apply {
            addView(close, LinearLayout.LayoutParams(0, -2, 1f))
            addView(open, LinearLayout.LayoutParams(0, -2, 1f))
        }
        setContentView(LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(pad, pad, pad, pad)
            addView(scroll, LinearLayout.LayoutParams(-1, 0, 1f))
            addView(buttons, LinearLayout.LayoutParams(-1, -2))
        })
        window.setLayout((resources.displayMetrics.widthPixels * 0.92).toInt(),
            (resources.displayMetrics.heightPixels * 0.75).toInt())
        setFinishOnTouchOutside(false)        // an accidental tap must not lose the signal
        show(intent)
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        show(intent)
    }

    @Suppress("DEPRECATION")
    private fun show(i: Intent) {
        val wake = i.getBooleanExtra("wake", true)
        if (Build.VERSION.SDK_INT >= 27) { setShowWhenLocked(true); setTurnScreenOn(wake) }
        else {
            window.addFlags(WindowManager.LayoutParams.FLAG_SHOW_WHEN_LOCKED)
            if (wake) window.addFlags(WindowManager.LayoutParams.FLAG_TURN_SCREEN_ON)
        }
        val item = (i.getStringExtra("title") ?: "") + "\n\n" + (i.getStringExtra("detail") ?: "")
        items.remove(item)
        items.add(0, item)
        text.text = items.joinToString("\n\n\n")
        scroll.scrollTo(0, 0)
    }

    override fun onStart() { super.onStart(); visible = true }
    override fun onStop() { visible = false; super.onStop() }
}

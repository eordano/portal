package dev.decent.rock

import android.content.Context
import android.view.MotionEvent
import android.view.ViewConfiguration
import android.webkit.WebView
import android.widget.FrameLayout

// The one native gesture over the page: a pull down while the page sits at
// its top reloads it, so a phone can pick up a fresh Portal without
// reinstalling anything. Any other touch goes straight to the page.
class PullToRefresh(context: Context, private val web: WebView, private val onPull: () -> Unit) : FrameLayout(context) {
    private var startY = -1f
    private var pulled = false
    private val threshold = (120 * resources.displayMetrics.density)
    private val slop = ViewConfiguration.get(context).scaledTouchSlop

    init { addView(web, LayoutParams(LayoutParams.MATCH_PARENT, LayoutParams.MATCH_PARENT)) }

    override fun onInterceptTouchEvent(ev: MotionEvent): Boolean {
        when (ev.actionMasked) {
            MotionEvent.ACTION_DOWN -> { startY = if (web.scrollY == 0) ev.y else -1f; pulled = false }
            MotionEvent.ACTION_MOVE -> {
                if (startY >= 0 && !pulled && web.scrollY == 0 && ev.y - startY > threshold) {
                    pulled = true
                    onPull()
                    return true
                }
                if (startY >= 0 && ev.y - startY < -slop) startY = -1f
            }
            MotionEvent.ACTION_UP, MotionEvent.ACTION_CANCEL -> startY = -1f
        }
        return false
    }

    override fun onTouchEvent(ev: MotionEvent): Boolean = pulled
}

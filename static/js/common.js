/**
 * Common utility functions shared across all templates.
 * Loaded via base.html before page-specific scripts.
 */

/**
 * Escape HTML entities to prevent XSS.
 * @param {string} text - Raw text to escape
 * @returns {string} HTML-safe string
 */
function escapeHtml(text) {
    if (text === null || text === undefined) return '';
    return String(text)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#039;');
}

/**
 * Encode a value as a JavaScript literal for an inline onclick="..." attribute.
 * The browser HTML-decodes attribute values before running them, so quoting
 * with '${escapeHtml(x)}' breaks on any apostrophe (#323). JSON is a valid JS
 * literal, and escaping it keeps the attribute intact.
 */
function jsArg(value) {
    return escapeHtml(JSON.stringify(value === undefined ? null : value));
}

/**
 * Show a toast notification.
 * @param {string} message - Message to display
 * @param {string} [type='info'] - One of: success, danger, info, warning
 */
function showToast(message, type) {
    type = type || 'info';
    var colors = {
        success: 'var(--theme-accent-success)',
        danger: 'var(--theme-accent-primary)',
        info: 'var(--theme-accent-secondary)',
        warning: 'var(--theme-accent-warning)'
    };
    var toast = document.createElement('div');
    toast.className = 'toast-notification';
    toast.style.background = colors[type] || colors.info;
    toast.textContent = message;
    document.body.appendChild(toast);
    requestAnimationFrame(function() { toast.style.opacity = '1'; });
    setTimeout(function() {
        toast.style.opacity = '0';
        setTimeout(function() { toast.remove(); }, 300);
    }, 3000);
}

/**
 * Issue #337: offer the official title of a pending fix in the user's preferred
 * language. The lookup only suggests; the user must confirm before the fix's
 * title (and destination folder) changes. Always asks, even with confirmations
 * skipped, because the title comes from an AI lookup.
 * @param {number} historyId - Pending fix id
 * @param {HTMLElement} [btn] - Button to show progress on
 * @param {Function} [onDone] - Called after the title was changed
 */
function findLocalizedTitle(historyId, btn, onDone) {
    var original = btn ? btn.innerHTML : '';
    if (btn) {
        btn.disabled = true;
        btn.innerHTML = '<span class="spinner-border spinner-border-sm" role="status" aria-label="Looking up"></span>';
    }
    var restore = function() {
        if (btn) { btn.disabled = false; btn.innerHTML = original; }
    };
    fetch('/api/localized_title/' + historyId, {method: 'POST'})
        .then(function(r) { return r.json(); })
        .then(function(data) {
            if (!data.success) { restore(); showToast(data.error || 'Lookup failed', 'danger'); return; }
            if (!data.title) { restore(); showToast(data.message || 'No official title found', 'info'); return; }
            var question = 'Official ' + data.language_name + ' title for "' + data.current_title + '":\n\n' +
                '    ' + data.title + '\n\n' +
                'Found by your AI provider' + (data.notes ? ' (' + data.notes + ')' : '') +
                '. AI lookups can be wrong, so check it before applying.\n\nUse this title for the fix?';
            if (!confirm(question)) { restore(); return; }
            return fetch('/api/localized_title/' + historyId + '/use', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({title: data.title})
            })
                .then(function(r) { return r.json(); })
                .then(function(res) {
                    restore();
                    if (!res.success) { showToast(res.error || 'Could not change the title', 'danger'); return; }
                    showToast('Fix now uses "' + res.title + '"', 'success');
                    if (typeof onDone === 'function') onDone(res);
                });
        })
        .catch(function(e) { restore(); showToast('Lookup failed: ' + e, 'danger'); });
}

#!/usr/bin/env python3
"""Issue #323: History/dashboard rendering polish found in the e2e run.

- a missing author renders as "Unknown author", never a literal None
- icon-only History buttons have an accessible name
- a title with an apostrophe doesn't break the Edit button's onclick
- undo doesn't mention a tag sidecar when none was ever written
- the dashboard shows series #4.0 as 4 (not B4) and escapes tag-derived text
"""
import importlib.util
import json
import re
import sys
import tempfile
from html.parser import HTMLParser
from pathlib import Path
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

_spec = importlib.util.spec_from_file_location('apply_fix_fixtures', HERE / 'test-apply-fix-atomicity.py')
fixtures = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fixtures)

app_module = fixtures.app_module
database = fixtures.database

passed = 0
failed = 0


def check(name, cond, details=""):
    global passed, failed
    if cond:
        passed += 1
        print(f"  PASS {name}")
    else:
        failed += 1
        print(f"  FAIL {name} {details}")


class ButtonCollector(HTMLParser):
    """Collect <button> attributes and their visible text inside the History table."""

    def __init__(self):
        super().__init__()
        self.buttons = []
        self._current = None
        self._in_table = False

    def handle_starttag(self, tag, attrs):
        if tag == 'table':
            self._in_table = True
        if tag == 'button' and self._in_table:
            self._current = {'attrs': dict(attrs), 'text': ''}

    def handle_endtag(self, tag):
        if tag == 'table':
            self._in_table = False
        if tag == 'button' and self._current is not None:
            self.buttons.append(self._current)
            self._current = None

    def handle_data(self, data):
        if self._current is not None:
            self._current['text'] += data


def make_case(temp_dir):
    case = fixtures.create_case(Path(temp_dir))
    conn = database.get_db()
    conn.execute('''UPDATE history SET old_author = NULL, new_author = 'Orson Scott Card',
                    new_title = 'Ender''s Game' WHERE id = ?''', (case['history_id'],))
    conn.execute('UPDATE books SET current_author = NULL WHERE id = ?', (case['book_id'],))
    conn.commit()
    conn.close()
    return case


def history_html(case):
    with patch.object(app_module, 'load_config', return_value=fixtures.test_config(case['library_root'])):
        return app_module.app.test_client().get('/history').get_data(as_text=True)


with tempfile.TemporaryDirectory() as temp_dir:
    case = make_case(temp_dir)

    print("\n--- History page: pending fix ---")
    html = history_html(case)
    check("no literal None author", '>None<' not in html, "found '>None<'")
    check("missing author shown as Unknown author", 'Unknown author' in html)

    collector = ButtonCollector()
    collector.feed(html)
    icon_only = [b for b in collector.buttons if not b['text'].strip()]
    check("history has icon-only buttons to check", len(icon_only) >= 3, f"got {len(icon_only)}")
    unnamed = [b['attrs'].get('onclick', '?') for b in icon_only if not b['attrs'].get('aria-label')]
    check("every icon-only button has an aria-label", not unnamed, f"missing: {unnamed}")

    edit = next((b for b in collector.buttons if (b['attrs'].get('onclick') or '').startswith('editItem(')), None)
    check("edit button present", edit is not None)
    if edit:
        onclick = edit['attrs']['onclick']  # already HTML-decoded, as the browser sees it
        args = onclick[len('editItem('):-1]
        try:
            parsed = json.loads('[' + args + ']')
        except ValueError as exc:
            parsed = None
            check("edit onclick arguments are valid JS literals", False, f"{onclick!r}: {exc}")
        if parsed is not None:
            check("edit onclick arguments are valid JS literals", True)
            check("apostrophe title survives", parsed[3] == "Ender's Game", f"got {parsed[3]!r}")

    print("\n--- Queue page ---")
    conn = database.get_db()
    conn.execute("UPDATE books SET current_title = 'Ender''s Game' WHERE id = ?", (case['book_id'],))
    conn.execute("INSERT INTO queue (book_id, reason, priority) VALUES (?, 'test', 1)", (case['book_id'],))
    conn.commit()
    conn.close()
    with patch.object(app_module, 'load_config', return_value=fixtures.test_config(case['library_root'])):
        queue_html = app_module.app.test_client().get('/queue').get_data(as_text=True)
    queue_buttons = ButtonCollector()
    queue_buttons.feed(queue_html)
    q_edit = next((b for b in queue_buttons.buttons if (b['attrs'].get('onclick') or '').startswith('editItem(')), None)
    check("queue edit button present", q_edit is not None)
    if q_edit:
        q_args = q_edit['attrs']['onclick'][len('editItem('):-1]
        try:
            check("queue edit apostrophe survives", json.loads('[' + q_args + ']')[2] == "Ender's Game")
        except ValueError as exc:
            check("queue edit arguments are valid JS literals", False, f"{q_args!r}: {exc}")
    q_unnamed = [b['attrs'].get('onclick') for b in queue_buttons.buttons
                 if not b['text'].strip() and not b['attrs'].get('aria-label')]
    check("queue icon-only buttons have aria-labels", not q_unnamed, f"missing: {q_unnamed}")
    conn = database.get_db()
    conn.execute("DELETE FROM queue WHERE book_id = ?", (case['book_id'],))
    conn.execute("UPDATE books SET current_title = 'Old Title' WHERE id = ?", (case['book_id'],))
    conn.commit()
    conn.close()

    print("\n--- Undo message ---")
    success, message = fixtures.run_apply(case)
    check("apply succeeded", success, message)
    with patch.object(app_module, 'load_config', return_value=fixtures.test_config(case['library_root'])):
        payload = app_module.app.test_client().post(f"/api/undo/{case['history_id']}").get_json()
    check("undo succeeded", payload.get('success') is True, payload)
    msg = payload.get('message', '')
    check("undo message has no literal None", 'None' not in msg, msg)
    check("undo message names the unknown author", 'Unknown author' in msg, msg)
    check("no sidecar note when tags were never written", 'sidecar' not in msg.lower(), msg)

    print("\n--- Dashboard activity ---")
    profile = {'series': {'value': 'Alien Movie'}, 'series_num': {'value': '4.0'},
               'narrator': {'value': '<img src=x onerror=alert(1)>'}}
    conn = database.get_db()
    conn.execute("UPDATE books SET profile = ?, verification_layer = 2, current_author = 'Alan Dean Foster' WHERE id = ?",
                 (json.dumps(profile), case['book_id']))
    conn.commit()
    conn.close()
    items = app_module.app.test_client().get('/api/recent_activity').get_json()['items']
    item = next((i for i in items if i['id'] == case['book_id']), None)
    check("activity item present", item is not None)
    if item:
        check("series #4.0 shown as 4", item['book_num'] == '4', f"got {item['book_num']!r}")

    dashboard = (HERE.parent / 'templates' / 'dashboard.html').read_text()
    row_js = dashboard[dashboard.index("const narratorDisplay"):dashboard.index("}).join('');", dashboard.index("const narratorDisplay"))]
    check("narrator display is escaped", '${escapeHtml(narratorDisplay)}' in row_js)
    check("book number is escaped", '${escapeHtml(bookNum)}' in row_js)
    check("no raw template values left", not re.search(r'\$\{(narratorDisplay|bookNum)\}', row_js))

    print("\n--- No hand-rolled quote escaping left in inline handlers ---")
    for template in sorted((HERE.parent / 'templates').glob('*.html')):
        bad = re.findall(r'onclick="[^"]*replace\(/\'/g', template.read_text())
        check(f"{template.name}: no .replace(/'/g) inside onclick", not bad, f"found {len(bad)}")
    library_js = (HERE.parent / 'templates' / 'library.html').read_text()
    check("orphan file names are escaped", "${escapeHtml(f.split('/').pop())}" in library_js)

    print("\n--- Shared escaping is not shadowed ---")
    for template in sorted((HERE.parent / 'templates').glob('*.html')):
        text = template.read_text()
        if 'jsArg(' in text:
            check(f"{template.name} uses the shared escapeHtml", 'function escapeHtml' not in text)

print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)

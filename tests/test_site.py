"""Checks for the demo website: index.html and the files in site/.

GitHub Pages publishes the repository root, so index.html is the site's home
page and site/ holds what it loads. The page must stay self-contained, and
the queue in site/tito.js must answer every call exactly as the Python package
does, since the playground shows each result as Python's repr().
"""
import json
import os
import random
import re
import shutil
import subprocess
import unittest
from html.parser import HTMLParser

from tito import TitoError, TitoQueue

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SITE = os.path.join(ROOT, "site")
INDEX = os.path.join(ROOT, "index.html")
NODE = shutil.which("node")


def read(path):
    with open(path, encoding="utf-8") as handle:
        return handle.read()


class Page(HTMLParser):
    """Collects every element's attributes, and any inline script or style."""

    def __init__(self):
        super().__init__()
        self.elements = []
        self.inline = []
        self._tag = None

    def handle_starttag(self, tag, attrs):
        self.elements.append((tag, dict(attrs)))
        self._tag = tag

    def handle_startendtag(self, tag, attrs):
        self.elements.append((tag, dict(attrs)))

    def handle_endtag(self, tag):
        self._tag = None

    def handle_data(self, data):
        if self._tag in ("script", "style") and data.strip():
            self.inline.append(self._tag)


class SitePageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.page = Page()
        cls.page.feed(read(INDEX))
        cls.ids = {attrs["id"] for _, attrs in cls.page.elements if "id" in attrs}

    def test_files_are_published_as_they_are(self):
        # Jekyll renders files that open with front matter and skips names
        # starting with "_" or "."; Pages copies everything else unchanged.
        for path in [INDEX] + [os.path.join(SITE, name) for name in os.listdir(SITE)]:
            with self.subTest(path=os.path.relpath(path, ROOT)):
                self.assertFalse(read(path).startswith("---"))
                self.assertFalse(os.path.basename(path).startswith(("_", ".")))

    def test_local_links_resolve(self):
        for tag, attrs in self.page.elements:
            for name in ("href", "src"):
                url = attrs.get(name)
                if url is None or url.startswith("https://"):
                    continue
                with self.subTest(tag=tag, url=url):
                    if url.startswith("#"):
                        self.assertIn(url[1:], self.ids)
                    else:
                        # The site is served from /TITO/, so links stay relative.
                        self.assertNotIn(":", url)
                        self.assertFalse(url.startswith("/"))
                        self.assertTrue(os.path.isfile(os.path.join(ROOT, url)))

    def test_every_site_file_is_used(self):
        used = {attrs.get("src") or attrs.get("href") for _, attrs in self.page.elements}
        for name in os.listdir(SITE):
            self.assertIn(f"site/{name}", used)

    def test_page_runs_only_its_own_files(self):
        loads = [
            attrs.get("src") or attrs.get("href")
            for tag, attrs in self.page.elements
            if tag in ("script", "img", "link")
        ]
        self.assertTrue(loads)
        for url in loads:
            self.assertTrue(url and url.startswith("site/"), url)
        self.assertEqual(self.page.inline, [])
        self.assertNotIn("style", [tag for tag, _ in self.page.elements])
        for tag, attrs in self.page.elements:
            self.assertNotIn("style", attrs, tag)
            self.assertEqual([name for name in attrs if name.startswith("on")], [], tag)
        policies = [
            attrs.get("content", "")
            for tag, attrs in self.page.elements
            if tag == "meta" and attrs.get("http-equiv") == "Content-Security-Policy"
        ]
        self.assertEqual(len(policies), 1)
        self.assertIn("default-src 'none'", policies[0])
        self.assertIn("script-src 'self'", policies[0])

    def test_playground_elements_exist(self):
        wanted = set(re.findall(r"byId\('([\w-]+)'\)", read(os.path.join(SITE, "app.js"))))
        self.assertTrue(wanted)
        self.assertEqual(sorted(wanted - self.ids), [])


# Runs scenarios against site/tito.js. Results are compared as Python's repr(),
# or as "TitoError: <message>" when a call raises.
HARNESS = r"""
const { TitoError, TitoQueue, pyRepr } = require(process.argv[1]);

function run(scenario) {
  const queue = new TitoQueue(scenario.strict);
  const admitted = [];
  const pick = (i, use) => (admitted.length ? use(admitted[i % admitted.length]) : 'no group');
  const ops = {
    admit: (id, members) => {
      const group = queue.admit(id, members);
      admitted.push(group);
      return group;
    },
    mark_ready: (member) => queue.markReady(member),
    mark_waiting: (member) => queue.markWaiting(member),
    mark_group_ready: (id) => queue.markGroupReady(id),
    cancel: (id) => queue.cancel(id),
    clear: () => queue.clear(),
    peek: () => queue.peek(),
    release: () => queue.release(),
    release_all: () => queue.releaseAll(),
    get: (id) => queue.get(id),
    group_of: (member) => queue.groupOf(member),
    len: () => queue.size,
    contains: (member) => queue.contains(member),
    groups: () => queue.groups.map((group) => group.groupId),
    strict_order: () => queue.strictOrder,
    repr: () => queue,
    group_mark_ready: (i, member) => pick(i, (group) => group.markReady(member)),
    group_mark_waiting: (i, member) => pick(i, (group) => group.markWaiting(member)),
    group_contains: (i, member) => pick(i, (group) => group.contains(member)),
    group_state: (i) => pick(i, (group) => [group.groupId, group.sequence, group.members,
      group.readyMembers, group.waitingMembers, group.readyCount, group.isReady, group.size]),
  };
  return scenario.ops.map(([name, ...args]) => {
    try {
      return pyRepr(ops[name](...args));
    } catch (error) {
      if (error instanceof TitoError) {
        return `TitoError: ${error.message}`;
      }
      throw error;
    }
  });
}

const scenarios = JSON.parse(require('fs').readFileSync(0, 'utf8'));
process.stdout.write(JSON.stringify(scenarios.map(run)));
"""


def run_python(scenario):
    queue = TitoQueue(strict_order=scenario["strict"])
    admitted = []

    def admit(group_id, members):
        group = queue.admit(group_id, members)
        admitted.append(group)
        return group

    def pick(i, use):
        return use(admitted[i % len(admitted)]) if admitted else "no group"

    def state(group):
        return [group.group_id, group.sequence, list(group.members), list(group.ready_members),
                list(group.waiting_members), group.ready_count, group.is_ready, len(group)]

    ops = {
        "admit": admit,
        "mark_ready": queue.mark_ready,
        "mark_waiting": queue.mark_waiting,
        "mark_group_ready": queue.mark_group_ready,
        "cancel": queue.cancel,
        "clear": queue.clear,
        "peek": queue.peek,
        "release": queue.release,
        "release_all": queue.release_all,
        "get": queue.get,
        "group_of": queue.group_of,
        "len": lambda: len(queue),
        "contains": lambda member: member in queue,
        "groups": lambda: [group.group_id for group in queue.groups],
        "strict_order": lambda: queue.strict_order,
        "repr": lambda: queue,
        "group_mark_ready": lambda i, member: pick(i, lambda group: group.mark_ready(member)),
        "group_mark_waiting": lambda i, member: pick(i, lambda group: group.mark_waiting(member)),
        "group_contains": lambda i, member: pick(i, lambda group: member in group),
        "group_state": lambda i: pick(i, state),
    }
    results = []
    for name, *args in scenario["ops"]:
        try:
            results.append(repr(ops[name](*args)))
        except TitoError as error:
            results.append(f"TitoError: {error}")
    return results


def run_node(scenarios):
    completed = subprocess.run(
        [NODE, "-e", HARNESS, os.path.join(SITE, "tito.js")],
        input=json.dumps(scenarios),
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=120,
    )
    if completed.returncode != 0:
        raise AssertionError(f"node failed:\n{completed.stderr}")
    return json.loads(completed.stdout)


# Every operation, and every error message the playground can show.
SCRIPTED = [
    ["admit", "party-1", ["ann", "bob"]],
    ["admit", "party-2", ["cy"]],
    ["admit", "party-1", ["dee"]],
    ["admit", "party-3", ["dee", "cy", "bob"]],
    ["admit", "party-3", []],
    ["admit", "party-3", ["dee", "eve", "dee", "eve", "dee"]],
    ["admit", "party-3", "dee"],
    ["mark_ready", "cy"],
    ["peek"],
    ["release"],
    ["mark_ready", "ann"],
    ["mark_ready", "ann"],
    ["mark_waiting", "ann"],
    ["mark_waiting", "ann"],
    ["mark_ready", "zed"],
    ["mark_waiting", "zed"],
    ["mark_group_ready", "party-9"],
    ["cancel", "party-9"],
    ["group_mark_ready", 0, "zed"],
    ["group_mark_waiting", 0, "zed"],
    ["group_contains", 0, "ann"],
    ["group_contains", 0, "zed"],
    ["group_state", 0],
    ["mark_group_ready", "party-1"],
    ["group_state", 0],
    ["repr"],
    ["groups"],
    ["len"],
    ["contains", "ann"],
    ["contains", "zed"],
    ["get", "party-2"],
    ["get", "party-9"],
    ["group_of", "bob"],
    ["group_of", "zed"],
    ["strict_order"],
    ["release_all"],
    ["admit", "party-1", ["ann", "zoë"]],
    ["group_mark_waiting", 0, "bob"],
    ["group_state", 0],
    ["group_state", 2],
    ["repr"],
    ["admit", "party-4", ["fay"]],
    ["cancel", "party-1"],
    ["mark_ready", "ann"],
    ["clear"],
    ["clear"],
    ["peek"],
    ["release"],
    ["release_all"],
    ["repr"],
]

NAMES = ["ann", "bob", "cy", "dee", "eve", "fay", "gus", "zoë"]
GROUP_IDS = [f"party-{n}" for n in range(1, 6)]


def random_ops(rng, count=80):
    ops = []
    for _ in range(count):
        kind = rng.choices(
            ["admit", "member", "group", "release", "query", "handle", "clear"],
            weights=[6, 10, 3, 4, 4, 3, 0.3],
        )[0]
        if kind == "admit":
            members = rng.sample(NAMES, rng.choice([0, 1, 2, 2, 3]))
            if members and rng.random() < 0.1:
                members.append(members[0])
            ops.append(["admit", rng.choice(GROUP_IDS), members])
        elif kind == "member":
            ops.append([rng.choice(["mark_ready", "mark_ready", "mark_waiting"]), rng.choice(NAMES)])
        elif kind == "group":
            ops.append([rng.choice(["mark_group_ready", "cancel"]), rng.choice(GROUP_IDS)])
        elif kind == "release":
            ops.append([rng.choice(["release", "release", "release_all", "peek"])])
        elif kind == "query":
            ops.append(rng.choice([
                ["get", rng.choice(GROUP_IDS)],
                ["group_of", rng.choice(NAMES)],
                ["contains", rng.choice(NAMES)],
                ["len"],
                ["groups"],
                ["repr"],
            ]))
        elif kind == "handle":
            name = rng.choice(["group_mark_ready", "group_mark_waiting", "group_contains", "group_state"])
            ops.append([name, rng.randrange(100)] + ([] if name == "group_state" else [rng.choice(NAMES)]))
        else:
            ops.append(["clear"])
    return ops


@unittest.skipUnless(NODE, "Node.js is not installed")
class PlaygroundEngineTests(unittest.TestCase):
    """site/tito.js against the real package, call for call."""

    def assertSameResults(self, scenarios):
        for scenario, got in zip(scenarios, run_node(scenarios)):
            expected = run_python(scenario)
            for op, want, have in zip(scenario["ops"], expected, got):
                self.assertEqual(have, want, f"strict={scenario['strict']} {op}")
            self.assertEqual(len(got), len(expected))

    def test_scripted_calls_match_python(self):
        scenarios = [{"strict": strict, "ops": SCRIPTED} for strict in (True, False)]
        self.assertSameResults(scenarios)
        results = run_python(scenarios[0])
        for message in (
            "is already in the queue; use a distinct group id",
            "members already in the queue",
            "must contain at least one member",
            "contains duplicate members",
            "as its members; pass a collection",
            "is not in the queue; admit the group",
            "is not in the queue; it was never admitted",
            "is not a member of group",
        ):
            self.assertTrue(any(message in result for result in results), message)

    def test_random_calls_match_python(self):
        rng = random.Random(14)
        scenarios = [
            {"strict": strict, "ops": random_ops(rng)}
            for strict in (True, False)
            for _ in range(25)
        ]
        self.assertSameResults(scenarios)
        results = [result for scenario in scenarios for result in run_python(scenario)]
        self.assertTrue(any(result.startswith("Group(") for result in results))
        self.assertTrue(any(result.startswith("TitoError: ") for result in results))


if __name__ == "__main__":
    unittest.main()

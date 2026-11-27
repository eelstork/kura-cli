"""publish streams the tree, sending only what the store lacks, in two requests.

Against a store with POST /packages/{name}/publish2, a publish reads the
package's manifest — which carries the base — and sends one streamed request:
a header naming every file by its digest, then raw bytes for only the files the
store does not hold. Two requests, as before (the base, then the publish). A
store from before keeps the base64 publish (test_tags.py and the rest cover it).
"""

import hashlib
import json
import struct

from test_tags import KEY, TagTest

import kura_cli


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class StreamTest(TagTest):
    streams = True

    def _publish(self, src, **kw):
        kw.setdefault("message", "publish the tree")
        return kura_cli.publish("ikea", src, url=self.url, key=KEY,
                                source={"repo": "eelstork/ikea", "commit": "c0ffee"}, **kw)


class TestStreamedPublish(StreamTest):
    def test_the_tree_lands(self):
        src = self._src({"src/a.ts": b"a", "packs/girl.pack": b"\x00big\xff"})
        res = self._publish(src)
        self.assertEqual(self.store.files["ikea"], {"ikea/src/a.ts": digest(b"a"),
                                                    "ikea/packs/girl.pack": digest(b"\x00big\xff")})
        self.assertEqual(res["written"], 2)

    def test_it_is_two_requests(self):
        self._publish(self._src({"src/a.ts": b"a"}))
        self.assertEqual(self.store.requests, [("GET", "/manifest"), ("POST", "/packages/ikea/publish2")])

    def test_only_what_the_store_lacks_is_sent(self):
        files = {"src/a.ts": b"a", "packs/girl.pack": b"big and unchanging"}
        self._publish(self._src(files))
        files["src/a.ts"] = b"a, changed"
        self._publish(self._src(files))
        self.assertEqual(self.store.streamed[-1], [digest(b"a, changed")])
        self.assertEqual(self.store.files["ikea"]["ikea/packs/girl.pack"], digest(b"big and unchanging"))

    def test_a_publish_that_changed_nothing_sends_no_file(self):
        src = self._src({"src/a.ts": b"a", "packs/girl.pack": b"big"})
        self._publish(src)
        res = self._publish(src)
        self.assertEqual(self.store.streamed[-1], [])
        self.assertEqual(res["sent"], 0)

    def test_identical_files_are_sent_once(self):
        self._publish(self._src({"a.ts": b"same", "b.ts": b"same"}))
        self.assertEqual(self.store.streamed[-1], [digest(b"same")])

    def test_the_header_says_who_where_from_and_coverage(self):
        self._publish(self._src({"src/a.ts": b"a"}), message="publish the tree", coverage=91)
        body = self.store.publishes[-1]
        self.assertEqual(body["source"], {"repo": "eelstork/ikea", "commit": "c0ffee"})
        self.assertEqual(body["coverage"], 91)
        self.assertEqual(body["message"], "publish the tree")

    def test_a_race_reads_the_manifest_again_and_lands(self):
        self.store.races = 1
        self._publish(self._src({"src/a.ts": b"a"}))
        self.assertEqual(self.store.requests, [("GET", "/manifest"), ("POST", "/packages/ikea/publish2")] * 2)
        self.assertIn("ikea/src/a.ts", self.store.files["ikea"])

    def test_on_a_tag_it_publishes_against_the_tag_s_base(self):
        self.store.add("ikea", "src/a.ts", b"main")
        self._publish(self._src({"src/a.ts": b"tagged"}), tag="fern")
        self.assertEqual(self.store.publishes[-1]["tag"], "fern")
        self.assertEqual(self.store.publishes[-1]["base"], 0)
        self.assertEqual(self.store.tag_files["fern"]["ikea"], {"ikea/src/a.ts": digest(b"tagged")})
        self.assertEqual(self.store.files["ikea"], {"ikea/src/a.ts": digest(b"main")})


class TestAStoreFromBefore(TagTest):
    streams = False

    def test_it_publishes_the_old_way(self):
        kura_cli.publish("ikea", self._src({"src/a.ts": b"a"}), url=self.url, key=KEY,
                         source={"repo": "eelstork/ikea", "commit": "c0ffee"}, message="publish the tree")
        self.assertEqual(self.store.requests[-1], ("POST", "/packages/ikea/publish"))
        self.assertIn("ikea/src/a.ts", self.store.files["ikea"])


if __name__ == "__main__":
    import unittest
    unittest.main()

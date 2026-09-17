"""Browser captures reaching the model: as image parts, or as OCR text."""

import base64
import json
import unittest
from unittest import mock

from fakes import text_stream, tool_stream
import fakes
from fakes import (TURN_DONE, PortalServer, collect_until_any, drain_for,
                   open_chat, tool_results)

import server

from test_chat import ChatCase
from test_meta import MetaCase

PNG = base64.b64decode(
    b'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmM'
    b'IQAAAABJRU5ErkJggg==')
PNG_URL = 'data:image/png;base64,' + base64.b64encode(PNG).decode()


def user_message(payload):
    return [m for m in payload['messages'] if m['role'] == 'user'][-1]


class ParseDataUrlTest(unittest.TestCase):
    def test_a_base64_png_data_url_round_trips_to_its_bytes(self):
        self.assertEqual(server.parse_data_url(PNG_URL), ('image/png', PNG))

    def test_the_media_type_is_taken_from_the_url_not_the_payload(self):
        url = 'data:image/jpeg;base64,' + base64.b64encode(PNG).decode()
        self.assertEqual(server.parse_data_url(url)[0], 'image/jpeg')

    def test_a_remote_url_is_refused_so_the_server_never_fetches_for_a_browser(self):
        self.assertIsNone(server.parse_data_url('https://example.com/x.png'))
        self.assertIsNone(server.parse_data_url('file:///etc/passwd'))

    def test_a_non_image_media_type_is_refused(self):
        url = 'data:text/html;base64,' + base64.b64encode(b'<b>hi</b>').decode()
        self.assertIsNone(server.parse_data_url(url))

    def test_a_data_url_that_is_not_base64_is_refused(self):
        self.assertIsNone(server.parse_data_url('data:image/png,notbase64'))

    def test_undecodable_base64_is_refused_rather_than_raised(self):
        self.assertIsNone(server.parse_data_url('data:image/png;base64,@@@@'))

    def test_an_image_over_the_byte_ceiling_is_refused(self):
        big = 'data:image/png;base64,' + base64.b64encode(b'x' * 4096).decode()
        with mock.patch.object(server, 'MAX_IMAGE_BYTES', 1024):
            self.assertIsNone(server.parse_data_url(big))


class CollectImagesTest(unittest.TestCase):
    def test_unusable_captures_are_dropped_and_the_rest_survive(self):
        got = server.collect_images([PNG_URL, 'https://example.com/x.png', PNG_URL])
        self.assertEqual(len(got), 2)

    def test_more_captures_than_the_ceiling_are_truncated(self):
        with mock.patch.object(server, 'MAX_IMAGES_PER_TURN', 2):
            self.assertEqual(len(server.collect_images([PNG_URL] * 5)), 2)

    def test_a_non_list_is_no_captures_rather_than_an_error(self):
        self.assertEqual(server.collect_images('nope'), [])
        self.assertEqual(server.collect_images(None), [])


class UserContentTest(unittest.TestCase):
    def test_openai_without_images_stays_a_plain_string(self):
        self.assertEqual(server.OpenAIBackend().user_content('hi', []), 'hi')

    def test_anthropic_without_images_stays_a_plain_string(self):
        self.assertEqual(server.AnthropicBackend().user_content('hi', []), 'hi')

    def test_openai_renders_captures_as_image_url_data_urls(self):
        parts = server.OpenAIBackend().user_content('what is this', [('image/png', PNG)])
        self.assertEqual(parts[0], {"type": "text", "text": "what is this"})
        self.assertEqual(parts[1]["type"], "image_url")
        self.assertEqual(parts[1]["image_url"]["url"], PNG_URL)

    def test_anthropic_renders_captures_as_base64_image_blocks_before_the_text(self):
        parts = server.AnthropicBackend().user_content('what is this', [('image/png', PNG)])
        self.assertEqual(parts[0]["type"], "image")
        self.assertEqual(parts[0]["source"], {
            "type": "base64", "media_type": "image/png",
            "data": base64.b64encode(PNG).decode()})
        self.assertEqual(parts[-1], {"type": "text", "text": "what is this"})

    def test_a_capture_with_no_question_carries_no_empty_text_part(self):
        for backend in (server.OpenAIBackend(), server.AnthropicBackend()):
            parts = backend.user_content('', [('image/png', PNG)])
            self.assertTrue(parts)
            self.assertNotIn('text', [p.get('type') for p in parts])


class CaptureTurnTest(ChatCase):
    async def chat(self, portal, room, body):
        ws = await open_chat(portal, room)
        await ws.send(json.dumps({"t": "chat", **body}))
        frames = await collect_until_any(ws, TURN_DONE)
        await ws.close()
        return frames

    async def test_image_mode_sends_the_picture_to_the_model(self):
        self.fake.push_sse(text_stream(["a red square"]))
        async with PortalServer() as portal:
            await self.chat(portal, 'i1', {
                "text": "what is this", "images": [PNG_URL], "capture": "image"})
        chat = [r for r in self.fake.requests if r['path'].endswith('/chat/completions')]
        parts = user_message(chat[-1]['payload'])['content']
        self.assertEqual([p['type'] for p in parts], ['text', 'image_url'])
        self.assertEqual(parts[1]['image_url']['url'], PNG_URL)

    async def test_ocr_mode_sends_read_text_and_no_picture(self):
        self.fake.push_raw('TOTAL DUE 42.00')
        self.fake.push_sse(text_stream(["forty two"]))
        with mock.patch.object(server, 'UPSTREAM_HOSTS', ['ocr.test']):
            async with PortalServer() as portal:
                await self.chat(portal, 'i2', {
                    "text": "how much", "images": [PNG_URL], "capture": "ocr"})
        ocr = [r for r in self.fake.requests if r['path'] == '/v1/ocr']
        self.assertEqual(len(ocr), 1)
        chat = [r for r in self.fake.requests if r['path'].endswith('/chat/completions')]
        content = user_message(chat[-1]['payload'])['content']
        self.assertIsInstance(content, str)
        self.assertIn('how much', content)
        self.assertIn('TOTAL DUE 42.00', content)

    async def test_ocr_mode_posts_the_capture_as_multipart_to_v1_ocr(self):
        self.fake.push_raw('hello')
        self.fake.push_sse(text_stream(["ok"]))
        with mock.patch.object(server, 'UPSTREAM_HOSTS', ['ocr.test']):
            async with PortalServer() as portal:
                await self.chat(portal, 'i3', {
                    "text": "read it", "images": [PNG_URL], "capture": "ocr"})
        ocr = [r for r in self.fake.requests if r['path'] == '/v1/ocr'][0]
        self.assertEqual(ocr['method'], 'POST')
        self.assertIn('multipart/form-data', ocr['headers']['Content-Type'])
        self.assertIn(PNG, ocr['body'])
        self.assertIn(b'name="format"', ocr['body'])

    async def test_an_unreadable_capture_still_lets_the_turn_finish(self):
        self.fake.push_raw('upstream exploded', status=500)
        self.fake.push_sse(text_stream(["I could not read it"]))
        with mock.patch.object(server, 'UPSTREAM_HOSTS', ['ocr.test']):
            async with PortalServer() as portal:
                frames = await self.chat(portal, 'i4', {
                    "text": "read it", "images": [PNG_URL], "capture": "ocr"})
        self.assertNotIn('chat_err', [f.get('t') for f in frames])
        chat = [r for r in self.fake.requests if r['path'].endswith('/chat/completions')]
        content = user_message(chat[-1]['payload'])['content']
        self.assertIn('could not be read', content)

    async def test_captures_alone_are_a_turn_even_with_no_typed_question(self):
        self.fake.push_sse(text_stream(["a tiny png"]))
        async with PortalServer() as portal:
            frames = await self.chat(portal, 'i5', {
                "text": "", "images": [PNG_URL], "capture": "image"})
        self.assertIn('chat_final', [f.get('t') for f in frames])
        chat = [r for r in self.fake.requests if r['path'].endswith('/chat/completions')]
        parts = user_message(chat[-1]['payload'])['content']
        self.assertEqual([p['type'] for p in parts], ['image_url'])

    async def test_an_unknown_capture_mode_falls_back_to_the_default(self):
        self.fake.push_sse(text_stream(["ok"]))
        with mock.patch.object(server, 'CAPTURE_MODE_DEFAULT', 'image'):
            async with PortalServer() as portal:
                await self.chat(portal, 'i6', {
                    "text": "hi", "images": [PNG_URL], "capture": "nonsense"})
        chat = [r for r in self.fake.requests if r['path'].endswith('/chat/completions')]
        parts = user_message(chat[-1]['payload'])['content']
        self.assertIn('image_url', [p['type'] for p in parts])

    async def test_a_turn_with_no_captures_is_unchanged(self):
        self.fake.push_sse(text_stream(["plain"]))
        async with PortalServer() as portal:
            await self.chat(portal, 'i7', {"text": "hi"})
        chat = [r for r in self.fake.requests if r['path'].endswith('/chat/completions')]
        self.assertEqual(user_message(chat[-1]['payload'])['content'], 'hi')


class OcrToolTest(MetaCase):
    """The ocr meta tool re-reads natively-sent captures retained on the room."""

    @staticmethod
    def url(raw):
        return 'data:image/png;base64,' + base64.b64encode(raw).decode()

    async def meta_turns(self, room, *bodies):
        """Each body as one chat turn on a live audio lane; returns the last
        turn's frames."""
        async with fakes.voice() as (speaches, portal):
            chat = await open_chat(portal, room)
            audio = await self.open_audio(portal, speaches, room)
            for body in bodies:
                await chat.send(json.dumps({"t": "chat", **body}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
            await audio.close()
            await chat.close()
        return frames

    async def test_a_native_capture_is_re_read_by_the_ocr_tool(self):
        self.fake.push_sse(text_stream(["a receipt"]))
        self.fake.push_sse(tool_stream([("c1", "ocr", {})]))
        self.fake.push_raw('TOTAL DUE 42.00')
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        with mock.patch.object(server, 'UPSTREAM_HOSTS', ['ocr.test']):
            frames = await self.meta_turns(
                'oc1',
                {"text": "look", "images": [PNG_URL], "capture": "image"},
                {"text": "read it exactly"})
        offered = [t['function']['name']
                   for t in self.fake.requests[0]['payload']['tools']]
        self.assertIn('ocr', offered)
        res = tool_results(frames, 'ocr')
        self.assertEqual(len(res), 1)
        self.assertTrue(res[0]['ok'])
        self.assertIn('TOTAL DUE 42.00', res[0]['preview'])
        ocr = [r for r in self.fake.requests if r['path'] == '/v1/ocr']
        self.assertEqual(len(ocr), 1)
        self.assertIn(PNG, ocr[0]['body'])

    async def test_an_ocr_mode_capture_leaves_nothing_to_re_read(self):
        self.fake.push_raw('receipt text')
        self.fake.push_sse(text_stream(["ok"]))
        self.fake.push_sse(tool_stream([("c1", "ocr", {})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        with mock.patch.object(server, 'UPSTREAM_HOSTS', ['ocr.test']):
            frames = await self.meta_turns(
                'oc2',
                {"text": "how much", "images": [PNG_URL], "capture": "ocr"},
                {"text": "read it again"})
        res = tool_results(frames, 'ocr')
        self.assertEqual(len(res), 1)
        self.assertFalse(res[0]['ok'])
        self.assertEqual(res[0]['preview'], 'no recent pictures to read')
        ocr = [r for r in self.fake.requests if r['path'] == '/v1/ocr']
        self.assertEqual(len(ocr), 1,
                         'only the capture-mode read went upstream: the '
                         'consumed picture is gone, not re-readable')

    async def test_only_the_last_four_captures_stay_retained(self):
        urls = [self.url(b'img%d' % i) for i in range(5)]
        self.fake.push_sse(text_stream(["five pictures"]))
        with mock.patch.object(server, 'UPSTREAM_HOSTS', ['ocr.test']):
            await self.meta_turns(
                'oc3', {"text": "look", "images": urls, "capture": "image"})
        self.assertEqual(
            [raw for _, raw in server.ROOMS['oc3'].recent_images],
            [b'img1', b'img2', b'img3', b'img4'],
            'the oldest capture falls off the cap-4 deque')

    async def test_without_an_ocr_upstream_the_tool_is_not_offered(self):
        self.fake.push_sse(text_stream(["hi"]))
        with mock.patch.object(server, 'UPSTREAM_HOSTS', []):
            await self.meta_turns('oc4', {"text": "hello"})
        offered = [t['function']['name']
                   for t in self.fake.requests[0]['payload']['tools']]
        self.assertNotIn('ocr', offered)
        system = self.fake.requests[0]['payload']['messages'][0]['content']
        self.assertNotIn('squinting', system)

    async def test_which_two_reads_the_second_most_recent_capture(self):
        urls = [self.url(b'older-bytes'), self.url(b'newest-bytes')]
        self.fake.push_sse(text_stream(["two pictures"]))
        self.fake.push_sse(tool_stream([("c1", "ocr", {"which": 2})]))
        self.fake.push_raw('OLDER TEXT')
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        with mock.patch.object(server, 'UPSTREAM_HOSTS', ['ocr.test']):
            frames = await self.meta_turns(
                'oc5',
                {"text": "look", "images": urls, "capture": "image"},
                {"text": "read the first one"})
        res = tool_results(frames, 'ocr')
        self.assertTrue(res[0]['ok'])
        self.assertEqual(res[0]['preview'], 'OLDER TEXT')
        ocr = [r for r in self.fake.requests if r['path'] == '/v1/ocr']
        self.assertEqual(len(ocr), 1)
        self.assertIn(b'older-bytes', ocr[0]['body'])
        self.assertNotIn(b'newest-bytes', ocr[0]['body'])


class FailedImageTurnTest(ChatCase):
    async def test_a_failed_image_turn_leaves_no_images_in_history(self):
        self.fake.push_raw(json.dumps(
            {"error": {"code": "invalid_mm_part", "message": "no ocr"}}),
            status=400)
        self.fake.push_sse(text_stream(['Recovered.']))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'fit1')
            await ws.send(json.dumps({"t": "chat", "text": "look at this",
                                      "images": [PNG_URL], "capture": "image"}))
            frames = await collect_until_any(ws, {'chat_err'})
            self.assertEqual(frames[-1]['t'], 'chat_err')
            room = server.ROOMS['fit1']
            blob = json.dumps(room.history)
            self.assertNotIn('image', blob.replace(
                'could not be processed', ''))
            self.assertIn('could not be processed', blob)
            self.assertIn('look at this', blob)
            await ws.send(json.dumps({"t": "chat", "text": "still there?"}))
            frames = await collect_until_any(ws, TURN_DONE)
            self.assertEqual(frames[-1]['t'], 'chat_final')
            self.assertEqual(frames[-1]['text'], 'Recovered.')
            await ws.close()


if __name__ == '__main__':
    unittest.main()


class ParkedCaptureTest(ChatCase):
    """The voice lane starts its turns on the server, where the browser's
    pending captures were never seen: a park frame holds them for the next
    turn that carries a message."""

    async def test_a_parked_capture_rides_the_next_turn(self):
        self.fake.push_sse(text_stream(["a red square"]))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'park1')
            await ws.send(json.dumps({"t": "chat", "park": True,
                                      "images": [PNG_URL], "capture": "image"}))
            await ws.send(json.dumps({"t": "chat", "text": "what is this"}))
            await collect_until_any(ws, TURN_DONE)
            await ws.close()
        chat = [r for r in self.fake.requests if r['path'].endswith('/chat/completions')]
        self.assertEqual(len(chat), 1)
        parts = user_message(chat[-1]['payload'])['content']
        self.assertEqual([p['type'] for p in parts], ['text', 'image_url'])
        self.assertEqual(parts[0]['text'], 'what is this')

    async def test_parking_starts_no_turn_by_itself(self):
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'park2')
            await ws.send(json.dumps({"t": "chat", "park": True, "images": [PNG_URL]}))
            frames = await drain_for(ws, 0.5)
            await ws.close()
        self.assertNotIn('chat_start', [f.get('t') for f in frames])
        self.assertEqual(self.fake.requests, [])

    async def test_parked_file_text_leads_the_spoken_words(self):
        self.fake.push_sse(text_stream(["ok"]))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'park3')
            await ws.send(json.dumps({"t": "chat", "park": True,
                                      "text": "[file a.txt]\nhello"}))
            await ws.send(json.dumps({"t": "chat", "text": "summarize it"}))
            await collect_until_any(ws, TURN_DONE)
            await ws.close()
        chat = [r for r in self.fake.requests if r['path'].endswith('/chat/completions')]
        self.assertEqual(user_message(chat[-1]['payload'])['content'],
                         "[file a.txt]\nhello\n\nsummarize it")


def pictured(text):
    return {"role": "user", "content": [
        {"type": "text", "text": text},
        {"type": "image_url", "image_url": {"url": PNG_URL}}]}


class StaleCaptureTest(unittest.TestCase):
    """A screen shared frame by frame would otherwise fill the context with
    stale screens: only the newest RECENT_IMAGES_MAX picture messages keep
    their images on the wire, and the stored history keeps every one."""

    def test_only_the_newest_picture_messages_keep_their_images(self):
        history = []
        for i in range(6):
            history.append(pictured(f"q{i}"))
            history.append({"role": "assistant", "content": f"a{i}"})
        wire = server.wire_history(history)
        kept = [m for m in wire if server.has_images(m)]
        self.assertEqual(len(kept), server.RECENT_IMAGES_MAX)
        self.assertEqual(wire[0]['content'], [{"type": "text", "text": "q0"}])
        self.assertTrue(server.has_images(history[0]))

    def test_a_picture_only_message_keeps_a_placeholder(self):
        history = [{"role": "user", "content": [
            {"type": "image_url", "image_url": {"url": PNG_URL}}]}]
        for i in range(server.RECENT_IMAGES_MAX):
            history.append({"role": "assistant", "content": "a"})
            history.append(pictured(f"q{i}"))
        first = server.wire_history(history)[0]['content']
        self.assertEqual(first[0]['type'], 'text')
        self.assertIn('earlier capture', first[0]['text'])

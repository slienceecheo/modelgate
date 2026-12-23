"""A throwaway OpenAI-compatible upstream for local smoke runs.

Listens on the port given as argv[1] and answers POST /v1/chat/completions in both shapes: a JSON
completion, or an SSE stream when the request sets stream=true. No model, no API key, no state.
"""

import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 19999


class Handler(BaseHTTPRequestHandler):

    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def do_POST(self):
        length = int(self.headers.get('Content-Length', 0))
        body = self.rfile.read(length).decode('utf-8')
        payload = json.loads(body) if body else {}
        model = payload.get('model')
        path = self.path.split('?')[0]

        if path == '/v1/messages':
            self._json({
                'id': 'msg_1', 'model': model or 'claude-3-5-sonnet',
                'content': [{'type': 'text', 'text': 'hello from claude'}],
                'stop_reason': 'end_turn',
                'usage': {'input_tokens': 5, 'output_tokens': 2},
            })
            return
        if path.startswith('/v1beta/models/') and path.endswith(':generateContent'):
            self._json({
                'candidates': [{'content': {'parts': [{'text': 'hello from gemini'}]},
                                'finishReason': 'STOP'}],
                'usageMetadata': {'promptTokenCount': 4, 'candidatesTokenCount': 2},
            })
            return
        if path == '/api/chat':
            self._json({
                'model': model or 'llama3.1',
                'message': {'role': 'assistant', 'content': 'hello from ollama'},
                'done': True, 'prompt_eval_count': 3, 'eval_count': 2,
            })
            return

        if payload.get('stream'):
            self._stream(model)
        else:
            self._complete(model)

    def _json(self, payload):
        encoded = json.dumps(payload, ensure_ascii=False).encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'application/json;charset=UTF-8')
        self.send_header('Content-Length', str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def _stream(self, model):
        frames = [
            {'id': 'chatcmpl-fake', 'object': 'chat.completion.chunk', 'model': model,
             'choices': [{'index': 0, 'delta': {'role': 'assistant', 'content': ''},
                          'finish_reason': None}]},
            {'id': 'chatcmpl-fake', 'object': 'chat.completion.chunk', 'model': model,
             'choices': [{'index': 0, 'delta': {'content': 'Hello'}, 'finish_reason': None}]},
            {'id': 'chatcmpl-fake', 'object': 'chat.completion.chunk', 'model': model,
             'choices': [{'index': 0, 'delta': {'content': ', 世界'}, 'finish_reason': None}]},
            {'id': 'chatcmpl-fake', 'object': 'chat.completion.chunk', 'model': model,
             'choices': [{'index': 0, 'delta': {}, 'finish_reason': 'stop'}]},
        ]

        self.send_response(200)
        self.send_header('Content-Type', 'text/event-stream;charset=UTF-8')
        self.send_header('Cache-Control', 'no-cache')
        self.send_header('Transfer-Encoding', 'chunked')
        self.end_headers()

        for frame in frames:
            self._write_chunk(f'data: {json.dumps(frame, ensure_ascii=False)}\n\n')
        self._write_chunk('data: [DONE]\n\n')
        self.wfile.write(b'0\r\n\r\n')
        self.wfile.flush()

    def _write_chunk(self, text):
        encoded = text.encode('utf-8')
        self.wfile.write(f'{len(encoded):X}\r\n'.encode('ascii'))
        self.wfile.write(encoded)
        self.wfile.write(b'\r\n')
        self.wfile.flush()

    def _complete(self, model):
        response = {
            'id': 'chatcmpl-fake',
            'object': 'chat.completion',
            'model': model,
            'choices': [{'index': 0, 'message': {'role': 'assistant', 'content': 'Hello, 世界'},
                         'finish_reason': 'stop'}],
            'usage': {'prompt_tokens': 9, 'completion_tokens': 4, 'total_tokens': 13},
        }
        encoded = json.dumps(response, ensure_ascii=False).encode('utf-8')
        self.send_response(200)
        self.send_header('Content-Type', 'application/json;charset=UTF-8')
        self.send_header('Content-Length', str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


HTTPServer(('127.0.0.1', PORT), Handler).serve_forever()

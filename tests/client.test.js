import MistralClient from '../src/client';
import {
  mockListModels,
  mockFetch,
  mockChatResponseStreamingPayload,
  mockEmbeddingRequest,
  mockEmbeddingResponsePayload,
  mockChatResponsePayload,
  mockFetchStream,
} from './utils';

// Test the list models endpoint
describe('Mistral Client', () => {
  let client;
  beforeEach(() => {
    client = new MistralClient();
  });

  describe('chat()', () => {
    it('should return a chat response object', async() => {
      // Mock the fetch function
      const mockResponse = mockChatResponsePayload();
      client._fetch = mockFetch(200, mockResponse);

      const response = await client.chat({
        model: 'mistral-small-latest',
        messages: [
          {
            role: 'user',
            content: 'What is the best French cheese?',
          },
        ],
      });
      expect(response).toEqual(mockResponse);
    });

    it('should return a chat response object if safeMode is set', async() => {
      // Mock the fetch function
      const mockResponse = mockChatResponsePayload();
      client._fetch = mockFetch(200, mockResponse);

      const response = await client.chat({
        model: 'mistral-small-latest',
        messages: [
          {
            role: 'user',
            content: 'What is the best French cheese?',
          },
        ],
        safeMode: true,
      });
      expect(response).toEqual(mockResponse);
    });

    it('should return a chat response object if safePrompt is set', async() => {
      // Mock the fetch function
      const mockResponse = mockChatResponsePayload();
      client._fetch = mockFetch(200, mockResponse);

      const response = await client.chat({
        model: 'mistral-small-latest',
        messages: [
          {
            role: 'user',
            content: 'What is the best French cheese?',
          },
        ],
        safePrompt: true,
      });
      expect(response).toEqual(mockResponse);
    });
  });

  describe('chatStream()', () => {
    it('should return parsed, streamed response', async() => {
      // Mock the fetch function
      const mockResponse = mockChatResponseStreamingPayload();
      client._fetch = mockFetchStream(200, mockResponse);

      const response = await client.chatStream({
        model: 'mistral-small-latest',
        messages: [
          {
            role: 'user',
            content: 'What is the best French cheese?',
          },
        ],
      });

      const parsedResponse = [];
      for await (const r of response) {
        parsedResponse.push(r);
      }

      expect(parsedResponse.length).toEqual(11);
    });

    it('should return parsed, streamed response with safeMode', async() => {
      // Mock the fetch function
      const mockResponse = mockChatResponseStreamingPayload();
      client._fetch = mockFetchStream(200, mockResponse);

      const response = await client.chatStream({
        model: 'mistral-small-latest',
        messages: [
          {
            role: 'user',
            content: 'What is the best French cheese?',
          },
        ],
        safeMode: true,
      });

      const parsedResponse = [];
      for await (const r of response) {
        parsedResponse.push(r);
      }

      expect(parsedResponse.length).toEqual(11);
    });

    it('should return parsed, streamed response with safePrompt', async() => {
      // Mock the fetch function
      const mockResponse = mockChatResponseStreamingPayload();
      client._fetch = mockFetchStream(200, mockResponse);

      const response = await client.chatStream({
        model: 'mistral-small-latest',
        messages: [
          {
            role: 'user',
            content: 'What is the best French cheese?',
          },
        ],
        safePrompt: true,
      });

      const parsedResponse = [];
      for await (const r of response) {
        parsedResponse.push(r);
      }

      expect(parsedResponse.length).toEqual(11);
    });

    it('should parse fragmented, multi-line, CRLF events', async() => {
      const encoder = new TextEncoder();
      const first = {
        id: 'cmpl-fragmented',
        choices: [{index: 0, delta: {content: 'hello'}}],
      };
      const second = {
        id: 'cmpl-multiline',
        choices: [{index: 1, delta: {content: 'world'}}],
      };
      const firstJson = JSON.stringify(first);
      const secondJson = JSON.stringify(second);
      const splitAt = Math.floor(firstJson.length / 2);
      const secondSplitAt = Math.floor(secondJson.length / 2);

      client._fetch = mockFetchStream(200, [
        encoder.encode(`data: ${firstJson.substring(0, splitAt)}`),
        encoder.encode(`${firstJson.substring(splitAt)}\r\n\r\n`),
        encoder.encode(
          `data: ${secondJson.substring(0, secondSplitAt)}\r\n`,
        ),
        encoder.encode(
          `data: ${secondJson.substring(secondSplitAt)}\r\n\r\n`,
        ),
        encoder.encode('data: [DONE]\r\n\r\n'),
      ]);

      const response = client.chatStream({
        model: 'mistral-small-latest',
        messages: [{role: 'user', content: 'fragmented'}],
      });
      const parsedResponse = [];
      for await (const chunk of response) {
        parsedResponse.push(chunk);
      }

      expect(parsedResponse).toEqual([first, second]);
    });

    it('should resume a broken stream without replaying chunks', async() => {
      const fullResponse = mockChatResponseStreamingPayload();
      const firstResponse = fullResponse.slice(0, 4);
      let fetchCalls = 0;

      client._fetch = () => {
        fetchCalls++;
        if (fetchCalls === 1) {
          const partialIterator = async function* () {
            for (const chunk of firstResponse) {
              yield chunk;
            }
            throw new Error('stream interrupted');
          };
          return Promise.resolve({
            body: partialIterator(),
            status: 200,
            ok: true,
          });
        }

        const replay = mockChatResponseStreamingPayload();
        const replayedIterator = async function* () {
          while (replay.length > 0) {
            yield replay.shift();
          }
        };
        return Promise.resolve({
          body: replayedIterator(),
          status: 200,
          ok: true,
        });
      };

      const response = client.chatStream({
        model: 'mistral-small-latest',
        messages: [{role: 'user', content: 'resume'}],
      });
      const parsedResponse = [];
      for await (const chunk of response) {
        parsedResponse.push(chunk);
      }

      expect(fetchCalls).toEqual(2);
      expect(parsedResponse.length).toEqual(11);
      expect(response.emittedCount).toEqual(11);
      expect(
        new Set(parsedResponse.map((chunk) => JSON.stringify(chunk))).size,
      ).toEqual(11);
    });

    it('should use a fresh timeout signal for each retry', async() => {
      client = new MistralClient('test-key', undefined, 2, 0.01);
      const signals = [];
      client._fetch = (url, options) => {
        signals.push(options.signal);
        if (signals.length === 1) {
          return new Promise((resolve, reject) => {
            options.signal.addEventListener('abort', () => {
              reject(options.signal.reason);
            });
          });
        }
        return Promise.resolve({
          json: () => Promise.resolve({ok: true}),
          status: 200,
          ok: true,
        });
      };

      const response = await client.chat({
        model: 'mistral-small-latest',
        messages: [{role: 'user', content: 'retry'}],
      });

      expect(signals).toHaveLength(2);
      expect(signals[0].aborted).toEqual(true);
      expect(signals[1].aborted).toEqual(false);
      expect(response).toEqual({ok: true});
    });

    it('should cancel the underlying reader when stopped early', async() => {
      const encoder = new TextEncoder();
      const event = {
        id: 'cmpl-cancel',
        choices: [{index: 0, delta: {content: 'first'}}],
      };
      const chunk = encoder.encode(
        `data: ${JSON.stringify(event)}\n\n`,
      );
      let readCount = 0;
      const cancelCalls = [];
      const releaseCalls = [];
      const reader = {
        read: () => Promise.resolve(
          readCount++ === 0 ?
            {done: false, value: chunk} :
            {done: true, value: undefined},
        ),
        cancel: () => {
          cancelCalls.push(true);
          return Promise.resolve();
        },
        releaseLock: () => {
          releaseCalls.push(true);
        },
      };

      client._fetch = () => Promise.resolve({
        body: {getReader: () => reader},
        status: 200,
        ok: true,
      });

      const response = client.chatStream({
        model: 'mistral-small-latest',
        messages: [{role: 'user', content: 'cancel'}],
      });
      for await (const streamedChunk of response) {
        expect(streamedChunk).toEqual(event);
        break;
      }

      expect(cancelCalls).toHaveLength(1);
      expect(releaseCalls).toHaveLength(1);
    });

    it('should isolate parser state for concurrent streams', async() => {
      const encoder = new TextEncoder();
      const makeBody = (id) => {
        const events = [
          {id: `${id}-1`, choices: [{index: 0, delta: {content: id}}]},
          {id: `${id}-2`, choices: [{index: 1, delta: {content: id}}]},
        ].map((event) => JSON.stringify(event));

        return async function* () {
          yield encoder.encode(`data: ${events[0].substring(0, 8)}`);
          await Promise.resolve();
          yield encoder.encode(
            `${events[0].substring(8)}\r\n\r\n` +
            `data: ${events[1].substring(0, 8)}`,
          );
          await Promise.resolve();
          yield encoder.encode(`${events[1].substring(8)}\r\n\r\n`);
        };
      };
      const otherClient = new MistralClient();
      client._fetch = () => Promise.resolve({
        body: makeBody('a')(),
        status: 200,
        ok: true,
      });
      otherClient._fetch = () => Promise.resolve({
        body: makeBody('b')(),
        status: 200,
        ok: true,
      });

      const consume = async(stream) => {
        const chunks = [];
        for await (const chunk of stream) {
          chunks.push(chunk);
        }
        return chunks;
      };
      const [first, second] = await Promise.all([
        consume(client.chatStream({
          model: 'mistral-small-latest',
          messages: [{role: 'user', content: 'first'}],
        })),
        consume(otherClient.chatStream({
          model: 'mistral-small-latest',
          messages: [{role: 'user', content: 'second'}],
        })),
      ]);

      expect(first.map((chunk) => chunk.id)).toEqual(['a-1', 'a-2']);
      expect(second.map((chunk) => chunk.id)).toEqual(['b-1', 'b-2']);
    });
  });

  describe('embeddings()', () => {
    it('should return embeddings', async() => {
      // Mock the fetch function
      const mockResponse = mockEmbeddingResponsePayload();
      client._fetch = mockFetch(200, mockResponse);

      const response = await client.embeddings(mockEmbeddingRequest);
      expect(response).toEqual(mockResponse);
    });
  });

  describe('embeddings() batched', () => {
    it('should return batched embeddings', async() => {
      // Mock the fetch function
      const mockResponse = mockEmbeddingResponsePayload(10);
      client._fetch = mockFetch(200, mockResponse);

      const response = await client.embeddings(mockEmbeddingRequest);
      expect(response).toEqual(mockResponse);
    });
  });

  describe('listModels()', () => {
    it('should return a list of models', async() => {
      // Mock the fetch function
      const mockResponse = mockListModels();
      client._fetch = mockFetch(200, mockResponse);

      const response = await client.listModels();
      expect(response).toEqual(mockResponse);
    });
  });

  describe('completion()', () => {
    it('should return a chat response object', async() => {
      // Mock the fetch function
      const mockResponse = mockChatResponsePayload();
      client._fetch = mockFetch(200, mockResponse);

      const response = await client.completion({
        model: 'mistral-small-latest',
        prompt: '# this is a',
      });
      expect(response).toEqual(mockResponse);
    });
  });
});

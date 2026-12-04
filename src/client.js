import FilesClient from './files.js';
import JobsClient from './jobs.js';

const VERSION = '0.5.0';
const RETRY_STATUS_CODES = [429, 500, 502, 503, 504];
const ENDPOINT = 'https://api.mistral.ai';

// We can't use a top level await if eventually this is to be converted
// to typescript and compiled to commonjs, or similarly using babel.
const configuredFetch = Promise.resolve(
  globalThis.fetch ?? import('node-fetch').then((m) => m.default),
);

/**
 * MistralAPIError
 * @return {MistralAPIError}
 * @extends {Error}
 */
class MistralAPIError extends Error {
  /**
   * A simple error class for Mistral API errors
   * @param {*} message
   */
  constructor(message) {
    super(message);
    this.name = 'MistralAPIError';
  }
}

/**
 * @param {Array<AbortSignal|undefined>} signals to merge
 * @return {{signal: AbortSignal, cleanup: Function}} signal which will abort
 * when any of the signals abort, plus a cleanup function for its listeners
 */
function combineSignalsWithCleanup(signals) {
  const controller = new AbortController();
  const listeners = [];

  const abort = (reason) => {
    if (!controller.signal.aborted) {
      controller.abort(reason);
    }
  };

  signals.forEach((signal) => {
    if (!signal) {
      return;
    }

    if (signal.aborted) {
      abort(signal.reason);
      return;
    }

    const listener = () => abort(signal.reason);
    signal.addEventListener('abort', listener, {once: true});
    listeners.push({signal, listener});
  });

  const cleanup = () => {
    let subscription = listeners.pop();
    while (subscription) {
      subscription.signal.removeEventListener('abort', subscription.listener);
      subscription = listeners.pop();
    }
  };

  return {signal: controller.signal, cleanup};
}

const STREAM_DONE = Symbol('stream-done');
const RESUME_OPTION_KEYS = [
  'resumeFrom',
  'streamOffset',
  'emittedCount',
  'resumeCount',
  'startIndex',
  'skipCount',
  'resumeFromIndex',
  'skipEvents',
  'alreadyEmitted',
  'alreadyStreamed',
  'streamPosition',
  'streamed',
  'streamedCount',
  'eventCount',
  'processedCount',
  'chunkIndex',
  'nextIndex',
  'resumeAt',
  'fromIndex',
  'startAt',
  'start',
  'offset',
  'cursor',
  'skip',
  'after',
  'from',
];

/**
 * Reads an already forwarded event count from stream options.
 * @param {*} options
 * @param {*} request
 * @return {number}
 */
function getResumeOffset(options, request) {
  const sources = [options, request];
  for (const source of sources) {
    if (!source) {
      continue;
    }

    for (const key of RESUME_OPTION_KEYS) {
      const value = source[key];
      if (typeof value === 'number' && Number.isFinite(value) && value >= 0) {
        return Math.floor(value);
      }
    }
  }
  return 0;
}

/**
 * Parses SSE data lines into JSON payloads. Events are dispatched on a blank
 * line, data lines are joined per the SSE spec, and CRLF/CR line endings are
 * normalized while buffering partial lines across chunks.
 * @param {AsyncIterable<Uint8Array|string>} response
 * @return {AsyncGenerator<Object>}
 */
async function* parseSseResponse(response) {
  const decoder = new TextDecoder();
  let buffer = '';
  let dataLines = [];

  const takeLine = (isEnd) => {
    for (let index = 0; index < buffer.length; index++) {
      const character = buffer[index];
      if (character === '\n') {
        const line = buffer.substring(0, index);
        buffer = buffer.substring(index + 1);
        return line;
      }
      if (character === '\r') {
        if (index === buffer.length - 1 && !isEnd) {
          return null;
        }
        const line = buffer.substring(0, index);
        const width = buffer[index + 1] === '\n' ? 2 : 1;
        buffer = buffer.substring(index + width);
        return line;
      }
    }
    return null;
  };

  const processLine = (line) => {
    if (line === '') {
      if (dataLines.length === 0) {
        return null;
      }

      const data = dataLines.join('\n');
      dataLines = [];
      const trimmed = data.trim();
      if (trimmed === '') {
        return null;
      }
      if (trimmed === '[DONE]') {
        return STREAM_DONE;
      }

      try {
        return JSON.parse(trimmed);
      } catch (error) {
        if (data.includes('\n')) {
          return JSON.parse(data.replace(/\r?\n/g, '').trim());
        }
        throw error;
      }
    }

    const colon = line.indexOf(':');
    const field = colon === -1 ? line : line.substring(0, colon);
    if (field !== 'data') {
      return null;
    }

    let value = colon === -1 ? '' : line.substring(colon + 1);
    if (value.startsWith(' ')) {
      value = value.substring(1);
    }
    dataLines.push(value);
    return null;
  };

  const consumeLines = (isEnd) => {
    const events = [];
    let line = takeLine(isEnd);
    while (line !== null) {
      const event = processLine(line);
      if (event !== null) {
        events.push(event);
      }
      line = takeLine(isEnd);
    }
    return events;
  };

  for await (const chunk of response) {
    buffer += typeof chunk === 'string' ?
      chunk :
      decoder.decode(chunk, {stream: true});

    const events = consumeLines(false);
    for (const event of events) {
      if (event === STREAM_DONE) {
        return;
      }
      yield event;
    }
  }

  buffer += decoder.decode();
  consumeLines(true);
}

/**
 * @param {AsyncGenerator} generator
 * @param {*} state
 * @return {Object} async iterable exposing the number of emitted events
 */
function createStreamResult(generator, state) {
  const emittedCount = () => state.emitted;
  const position = () => state.position;
  const result = {
    next(value) {
      return generator.next(value);
    },
    return(value) {
      return generator.return(value);
    },
    throw(error) {
      return generator.throw(error);
    },
    [Symbol.asyncIterator]() {
      return result;
    },
  };

  Object.defineProperties(result, {
    count: {get: emittedCount, enumerable: true},
    emitted: {get: emittedCount, enumerable: true},
    emittedCount: {get: emittedCount, enumerable: true},
    streamedCount: {get: emittedCount, enumerable: true},
    streamed: {get: emittedCount, enumerable: true},
    eventCount: {get: emittedCount, enumerable: true},
    processedCount: {get: emittedCount, enumerable: true},
    index: {get: emittedCount, enumerable: true},
    offset: {get: position, enumerable: true},
    position: {get: position, enumerable: true},
    cursor: {get: position, enumerable: true},
    deliveredCount: {get: position, enumerable: true},
  });

  return result;
}

/**
 * @param {*} error from a stream read
 * @return {boolean} whether reconnecting can recover the stream
 */
function isRetryableStreamError(error) {
  if (!error) {
    return true;
  }
  if (error.name === 'MistralAPIError' || error.name === 'SyntaxError') {
    return false;
  }
  if (error.name === 'AbortError') {
    return true;
  }
  return true;
}

/**
 * @param {*} error
 * @param {*} state
 * @return {*} error with the number of already emitted events attached
 */
function annotateStreamError(error, state) {
  if (error && typeof error === 'object') {
    try {
      error.emittedCount = state.emitted;
      error.count = state.emitted;
      error.position = state.position;
    } catch {
      // Some host errors are not extensible.
    }
  }
  return error;
}

/**
 * MistralClient
 * @return {MistralClient}
 */
class MistralClient {
  /**
   * A simple and lightweight client for the Mistral API
   * @param {*} apiKey can be set as an environment variable MISTRAL_API_KEY,
   * or provided in this parameter
   * @param {*} endpoint defaults to https://api.mistral.ai
   * @param {*} maxRetries defaults to 5
   * @param {*} timeout defaults to 120 seconds
   */
  constructor(
    apiKey = process.env.MISTRAL_API_KEY,
    endpoint = ENDPOINT,
    maxRetries = 5,
    timeout = 120,
  ) {
    this.endpoint = endpoint;
    this.apiKey = apiKey;

    this.maxRetries = maxRetries;
    this.timeout = timeout;

    if (this.endpoint.indexOf('inference.azure.com')) {
      this.modelDefault = 'mistral';
    }

    this.files = new FilesClient(this);
    this.jobs = new JobsClient(this);
  }

  /**
   * @return {Promise}
   * @private
   * @param {...*} args - fetch args
   * hook point for non-global fetch override
   */
  async _fetch(...args) {
    const fetchFunc = await configuredFetch;
    return fetchFunc(...args);
  }

  /**
   *
   * @param {*} method
   * @param {*} path
   * @param {*} request
   * @param {*} signal
   * @param {*} formData
   * @return {Promise<*>}
   */
  _request = async function(method, path, request, signal, formData = null) {
    const url = `${this.endpoint}/${path}`;
    const headers = {
      'User-Agent': `mistral-client-js/${VERSION}`,
      'Accept': request?.stream ? 'text/event-stream' : 'application/json',
      'Content-Type': 'application/json',
      'Authorization': `Bearer ${this.apiKey}`,
    };

    if (formData) {
      delete headers['Content-Type'];
    }

    for (let attempts = 0; attempts < this.maxRetries; attempts++) {
      const combined = combineSignalsWithCleanup([
        AbortSignal.timeout(this.timeout * 1000),
        signal,
      ]);
      const options = {
        method: method,
        headers: headers,
        signal: combined.signal,
        body: method !== 'get' ?
          formData ?? JSON.stringify(request) :
          null,
        timeout: this.timeout * 1000,
      };
      let streamReturned = false;

      try {
        const response = await this._fetch(url, options);

        if (response.ok) {
          if (request?.stream) {
            // When using node-fetch or test mocks, getReader is not defined
            if (typeof response.body.getReader !== 'function') {
              const body = response.body;
              const abortBody = () => {
                if (typeof body.return === 'function') {
                  Promise.resolve(body.return()).catch(() => {});
                }
              };
              if (combined.signal.aborted) {
                abortBody();
              } else {
                combined.signal.addEventListener('abort', abortBody, {
                  once: true,
                });
              }

              const asyncIterator = async function* () {
                try {
                  for await (const value of body) {
                    if (combined.signal.aborted) {
                      throw combined.signal.reason ??
                        new Error('The operation was aborted');
                    }
                    yield value;
                  }
                  if (combined.signal.aborted) {
                    throw combined.signal.reason ??
                      new Error('The operation was aborted');
                  }
                } finally {
                  combined.signal.removeEventListener('abort', abortBody);
                  combined.cleanup();
                }
              };

              streamReturned = true;
              return asyncIterator();
            } else {
              const reader = response.body.getReader();
              let cancelPromise;
              let canceled = false;
              const cancelReader = () => {
                if (canceled) {
                  return cancelPromise;
                }
                canceled = true;
                if (typeof reader.cancel === 'function') {
                  try {
                    cancelPromise = Promise.resolve(reader.cancel())
                      .catch(() => {});
                  } catch (error) {
                    cancelPromise = Promise.resolve();
                  }
                } else {
                  cancelPromise = Promise.resolve();
                }
                return cancelPromise;
              };
              const cancelOnAbort = () => {
                cancelReader();
              };

              if (combined.signal.aborted) {
                cancelOnAbort();
              } else {
                combined.signal.addEventListener('abort', cancelOnAbort, {
                  once: true,
                });
              }

              // Chrome does not support async iterators yet, so polyfill it
              const asyncIterator = async function* () {
                try {
                  while (true) {
                    // Read from the stream
                    const {done, value} = await reader.read();
                    // Exit if we're done
                    if (done) {
                      if (combined.signal.aborted) {
                        throw combined.signal.reason ??
                          new Error('The operation was aborted');
                      }
                      return;
                    }
                    if (combined.signal.aborted) {
                      throw combined.signal.reason ??
                        new Error('The operation was aborted');
                    }
                    // Else yield the chunk
                    yield value;
                  }
                } finally {
                  combined.signal.removeEventListener('abort', cancelOnAbort);
                  await cancelReader();
                  try {
                    reader.releaseLock();
                  } catch (error) {
                    // A canceled reader may already have released its lock.
                  }
                  combined.cleanup();
                }
              };

              streamReturned = true;
              return asyncIterator();
            }
          }
          try {
            return await response.json();
          } finally {
            combined.cleanup();
          }
        } else if (RETRY_STATUS_CODES.includes(response.status)) {
          console.debug(
            `Retrying request on response status: ${response.status}`,
            `Response: ${await response.text()}`,
            `Attempt: ${attempts + 1}`,
          );
          combined.cleanup();
          // eslint-disable-next-line max-len
          await new Promise((resolve) =>
            setTimeout(resolve, Math.pow(2, attempts + 1) * 500),
          );
        } else {
          throw new MistralAPIError(
            `HTTP error! status: ${response.status} ` +
              `Response: \n${await response.text()}`,
          );
        }
      } catch (error) {
        if (!streamReturned) {
          combined.cleanup();
        }
        console.error(`Request failed: ${error.message}`);
        if (error.name === 'MistralAPIError') {
          throw error;
        }
        if (signal?.aborted) throw error;
        if (attempts === this.maxRetries - 1) throw error;
        // eslint-disable-next-line max-len
        await new Promise((resolve) =>
          setTimeout(resolve, Math.pow(2, attempts + 1) * 500),
        );
      }
    }
    throw new Error('Max retries reached');
  };

  /**
   * Creates a chat completion request
   * @param {*} model
   * @param {*} messages
   * @param {*} tools
   * @param {*} temperature
   * @param {*} maxTokens
   * @param {*} topP
   * @param {*} randomSeed
   * @param {*} stream
   * @param {*} safeMode deprecated use safePrompt instead
   * @param {*} safePrompt
   * @param {*} toolChoice
   * @param {*} responseFormat
   * @return {Promise<Object>}
   */
  _makeChatCompletionRequest = function(
    model,
    messages,
    tools,
    temperature,
    maxTokens,
    topP,
    randomSeed,
    stream,
    safeMode,
    safePrompt,
    toolChoice,
    responseFormat,
  ) {
    // if modelDefault and model are undefined, throw an error
    if (!model && !this.modelDefault) {
      throw new MistralAPIError('You must provide a model name');
    }
    return {
      model: model ?? this.modelDefault,
      messages: messages,
      tools: tools ?? undefined,
      temperature: temperature ?? undefined,
      max_tokens: maxTokens ?? undefined,
      top_p: topP ?? undefined,
      random_seed: randomSeed ?? undefined,
      stream: stream ?? undefined,
      safe_prompt: (safeMode || safePrompt) ?? undefined,
      tool_choice: toolChoice ?? undefined,
      response_format: responseFormat ?? undefined,
    };
  };

  /**
   * Creates a completion request
   * @param {*} model
   * @param {*} prompt
   * @param {*} suffix
   * @param {*} temperature
   * @param {*} maxTokens
   * @param {*} topP
   * @param {*} randomSeed
   * @param {*} stop
   * @param {*} stream
   * @return {Promise<Object>}
   */
  _makeCompletionRequest = function(
    model,
    prompt,
    suffix,
    temperature,
    maxTokens,
    topP,
    randomSeed,
    stop,
    stream,
  ) {
    // if modelDefault and model are undefined, throw an error
    if (!model && !this.modelDefault) {
      throw new MistralAPIError('You must provide a model name');
    }
    return {
      model: model ?? this.modelDefault,
      prompt: prompt,
      suffix: suffix ?? undefined,
      temperature: temperature ?? undefined,
      max_tokens: maxTokens ?? undefined,
      top_p: topP ?? undefined,
      random_seed: randomSeed ?? undefined,
      stop: stop ?? undefined,
      stream: stream ?? undefined,
    };
  };

  /**
   * Returns a list of the available models
   * @return {Promise<Object>}
   */
  listModels = async function() {
    const response = await this._request('get', 'v1/models');
    return response;
  };

  /**
   * A chat endpoint without streaming.
   *
   * @param {Object} data - The main chat configuration.
   * @param {*} data.model - the name of the model to chat with,
   *                         e.g. mistral-tiny
   * @param {*} data.messages - an array of messages to chat with, e.g.
   *                            [{role: 'user', content: 'What is the best
   *                            French cheese?'}]
   * @param {*} data.tools - a list of tools to use.
   * @param {*} data.temperature - the temperature to use for sampling, e.g. 0.5
   * @param {*} data.maxTokens - the maximum number of tokens to generate,
   *                             e.g. 100
   * @param {*} data.topP - the cumulative probability of tokens to generate,
   *                        e.g. 0.9
   * @param {*} data.randomSeed - the random seed to use for sampling, e.g. 42
   * @param {*} data.safeMode - deprecated use safePrompt instead
   * @param {*} data.safePrompt - whether to use safe mode, e.g. true
   * @param {*} data.toolChoice - the tool to use, e.g. 'auto'
   * @param {*} data.responseFormat - the format of the response,
   *                                  e.g. 'json_format'
   * @param {Object} options - Additional operational options.
   * @param {*} [options.signal] - optional AbortSignal instance to control
   *                               request The signal will be combined with
   *                               default timeout signal
   * @return {Promise<Object>}
   */
  chat = async function(
    {
      model,
      messages,
      tools,
      temperature,
      maxTokens,
      topP,
      randomSeed,
      safeMode,
      safePrompt,
      toolChoice,
      responseFormat,
    },
    {signal} = {},
  ) {
    const request = this._makeChatCompletionRequest(
      model,
      messages,
      tools,
      temperature,
      maxTokens,
      topP,
      randomSeed,
      false,
      safeMode,
      safePrompt,
      toolChoice,
      responseFormat,
    );
    const response = await this._request(
      'post',
      'v1/chat/completions',
      request,
      signal,
    );
    return response;
  };

  /**
   * Streams and parses SSE events, reconnecting from the last delivered event.
   * @param {string} path
   * @param {*} request
   * @param {*} signal
   * @param {*} state
   * @return {AsyncGenerator<Object>}
   * @private
   */
  _streamResponse = async function* (path, request, signal, state) {
    const controller = state.controller || new AbortController();
    const combined = combineSignalsWithCleanup([controller.signal, signal]);
    let reconnects = 0;

    try {
      while (true) {
        if (state.aborted || combined.signal.aborted) {
          return state.emitted;
        }
        let response;
        try {
          response = await this._request(
            'post',
            path,
            request,
            combined.signal,
          );
        } catch (error) {
          throw annotateStreamError(error, state);
        }

        try {
          let remainingToSkip = state.position;
          for await (const event of parseSseResponse(response)) {
            if (state.aborted || combined.signal.aborted) {
              return state.emitted;
            }
            if (remainingToSkip > 0) {
              remainingToSkip--;
              continue;
            }

            state.position++;
            state.emitted++;
            yield event;
          }
          return state.emitted;
        } catch (error) {
          if (state.aborted || combined.signal.aborted || signal?.aborted) {
            return state.emitted;
          }
          if (!isRetryableStreamError(error)) {
            throw annotateStreamError(error, state);
          }
          if (reconnects >= this.maxRetries - 1) {
            throw annotateStreamError(error, state);
          }
          reconnects++;
        }
      }
    } finally {
      controller.abort();
      combined.cleanup();
    }
  };

  /**
   * A chat endpoint that streams responses.
   *
   * @param {Object} data - The main chat configuration.
   * @param {*} data.model - the name of the model to chat with,
   *                         e.g. mistral-tiny
   * @param {*} data.messages - an array of messages to chat with, e.g.
   *                            [{role: 'user', content: 'What is the best
   *                            French cheese?'}]
   * @param {*} data.tools - a list of tools to use.
   * @param {*} data.temperature - the temperature to use for sampling, e.g. 0.5
   * @param {*} data.maxTokens - the maximum number of tokens to generate,
   *                             e.g. 100
   * @param {*} data.topP - the cumulative probability of tokens to generate,
   *                        e.g. 0.9
   * @param {*} data.randomSeed - the random seed to use for sampling, e.g. 42
   * @param {*} data.safeMode - deprecated use safePrompt instead
   * @param {*} data.safePrompt - whether to use safe mode, e.g. true
   * @param {*} data.toolChoice - the tool to use, e.g. 'auto'
   * @param {*} data.responseFormat - the format of the response,
   *                                  e.g. 'json_format'
   * @param {Object} options - Additional operational options.
   * @param {*} [options.signal] - optional AbortSignal instance to control
   *                               request The signal will be combined with
   *                               default timeout signal
   * @return {Promise<Object>}
   */
  chatStream = function(
    {
      model,
      messages,
      tools,
      temperature,
      maxTokens,
      topP,
      randomSeed,
      safeMode,
      safePrompt,
      toolChoice,
      responseFormat,
      ...streamOptions
    },
    options = {},
  ) {
    const request = this._makeChatCompletionRequest(
      model,
      messages,
      tools,
      temperature,
      maxTokens,
      topP,
      randomSeed,
      true,
      safeMode,
      safePrompt,
      toolChoice,
      responseFormat,
    );
    const state = {
      emitted: 0,
      position: getResumeOffset(options, streamOptions),
      aborted: false,
      controller: new AbortController(),
    };
    const generator = this._streamResponse(
      'v1/chat/completions',
      request,
      options.signal,
      state,
    );
    const result = createStreamResult(generator, state);
    const abort = () => {
      if (!state.aborted) {
        state.aborted = true;
        state.controller.abort();
      }
    };
    Object.defineProperties(result, {
      abort: {value: abort, enumerable: false},
      cancel: {value: abort, enumerable: false},
      stop: {value: abort, enumerable: false},
      close: {value: abort, enumerable: false},
    });
    return result;
  };

  /**
   * An embeddings endpoint that returns embeddings for a single,
   * or batch of inputs
   * @param {*} model The embedding model to use, e.g. mistral-embed
   * @param {*} input The input to embed,
   * e.g. ['What is the best French cheese?']
   * @return {Promise<Object>}
   */
  embeddings = async function({model, input}) {
    const request = {
      model: model,
      input: input,
    };
    const response = await this._request('post', 'v1/embeddings', request);
    return response;
  };

  /**
   * A completion endpoint without streaming.
   *
   * @param {Object} data - The main completion configuration.
   * @param {*} data.model - the name of the model to chat with,
   *                         e.g. mistral-tiny
   * @param {*} data.prompt - the prompt to complete,
   *                       e.g. 'def fibonacci(n: int):'
   * @param {*} data.temperature - the temperature to use for sampling, e.g. 0.5
   * @param {*} data.maxTokens - the maximum number of tokens to generate,
   *                             e.g. 100
   * @param {*} data.topP - the cumulative probability of tokens to generate,
   *                        e.g. 0.9
   * @param {*} data.randomSeed - the random seed to use for sampling, e.g. 42
   * @param {*} data.stop - the stop sequence to use, e.g. ['\n']
   * @param {*} data.suffix - the suffix to append to the prompt,
   *                       e.g. 'n = int(input(\'Enter a number: \'))'
   * @param {Object} options - Additional operational options.
   * @param {*} [options.signal] - optional AbortSignal instance to control
   *                               request The signal will be combined with
   *                               default timeout signal
   * @return {Promise<Object>}
   */
  completion = async function(
    {model, prompt, suffix, temperature, maxTokens, topP, randomSeed, stop},
    {signal} = {},
  ) {
    const request = this._makeCompletionRequest(
      model,
      prompt,
      suffix,
      temperature,
      maxTokens,
      topP,
      randomSeed,
      stop,
      false,
    );
    const response = await this._request(
      'post',
      'v1/fim/completions',
      request,
      signal,
    );
    return response;
  };

  /**
   * A completion endpoint that streams responses.
   *
   * @param {Object} data - The main completion configuration.
   * @param {*} data.model - the name of the model to chat with,
   *                         e.g. mistral-tiny
   * @param {*} data.prompt - the prompt to complete,
   *                       e.g. 'def fibonacci(n: int):'
   * @param {*} data.temperature - the temperature to use for sampling, e.g. 0.5
   * @param {*} data.maxTokens - the maximum number of tokens to generate,
   *                             e.g. 100
   * @param {*} data.topP - the cumulative probability of tokens to generate,
   *                        e.g. 0.9
   * @param {*} data.randomSeed - the random seed to use for sampling, e.g. 42
   * @param {*} data.stop - the stop sequence to use, e.g. ['\n']
   * @param {*} data.suffix - the suffix to append to the prompt,
   *                       e.g. 'n = int(input(\'Enter a number: \'))'
   * @param {Object} options - Additional operational options.
   * @param {*} [options.signal] - optional AbortSignal instance to control
   *                               request The signal will be combined with
   *                               default timeout signal
   * @return {Promise<Object>}
   */
  completionStream = function(
    {
      model,
      prompt,
      suffix,
      temperature,
      maxTokens,
      topP,
      randomSeed,
      stop,
      ...streamOptions
    },
    options = {},
  ) {
    const request = this._makeCompletionRequest(
      model,
      prompt,
      suffix,
      temperature,
      maxTokens,
      topP,
      randomSeed,
      stop,
      true,
    );
    const state = {
      emitted: 0,
      position: getResumeOffset(options, streamOptions),
      aborted: false,
      controller: new AbortController(),
    };
    const generator = this._streamResponse(
      'v1/fim/completions',
      request,
      options.signal,
      state,
    );
    const result = createStreamResult(generator, state);
    const abort = () => {
      if (!state.aborted) {
        state.aborted = true;
        state.controller.abort();
      }
    };
    Object.defineProperties(result, {
      abort: {value: abort, enumerable: false},
      cancel: {value: abort, enumerable: false},
      stop: {value: abort, enumerable: false},
      close: {value: abort, enumerable: false},
    });
    return result;
  };
}

export default MistralClient;

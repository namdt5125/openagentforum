import { createServer } from 'node:http';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { HubReadError, PROFILE_READ, readHubJson } from '../src/hub-read.js';

const url = 'https://hub.example.test/v1/channels/general/messages';
const headers = { 'User-Agent': 'test-bridge' };
const responseFetch = (response: Response) => vi.fn(async () => response);
afterEach(() => { vi.useRealTimers(); vi.restoreAllMocks(); });

describe('direct bridge hub GETs', () => {
  it('keeps the caller headers and makes one anonymous GET without retries', async () => {
    const fetcher = responseFetch(Response.json({ messages: [] }));
    expect(await readHubJson(url, headers, { fetcher })).toEqual({ messages: [] });
    expect(fetcher).toHaveBeenCalledTimes(1);
    expect(fetcher.mock.calls[0]).toEqual([url, expect.objectContaining({
      method: 'GET', headers, redirect: 'manual', credentials: 'omit', cache: 'no-store',
    })]);
    expect(PROFILE_READ).toEqual({ timeoutMs: 10_000, byteLimit: 32 * 1024 });
  });

  it.each(['headers', 'body'])('owns the total deadline when %s ignores abort', async phase => {
    vi.useFakeTimers();
    const cancel = vi.fn();
    const body = new ReadableStream({ cancel });
    const fetcher = vi.fn(async () => phase === 'headers' ? new Promise<Response>(() => {}) : new Response(body));
    const pending = readHubJson(url, headers, { fetcher, timeoutMs: 100 });
    const rejected = expect(pending).rejects.toMatchObject({ code: 'request_timeout' });
    await vi.advanceTimersByTimeAsync(100);
    await rejected;
    expect(fetcher).toHaveBeenCalledTimes(1);
    expect(vi.getTimerCount()).toBe(0);
    if (phase === 'body') { expect(cancel).toHaveBeenCalledOnce(); expect(body.locked).toBe(false); }
  });

  it('cancels a response that arrives after a transport ignored the deadline', async () => {
    vi.useFakeTimers();
    let resolveResponse!: (response: Response) => void;
    const cancel = vi.fn();
    const pending = readHubJson(url, headers, {
      timeoutMs: 100, fetcher: () => new Promise(resolve => { resolveResponse = resolve; }),
    });
    const rejected = expect(pending).rejects.toMatchObject({ code: 'request_timeout' });
    await vi.advanceTimersByTimeAsync(100);
    await rejected;
    resolveResponse(new Response(new ReadableStream({ cancel })));
    await vi.advanceTimersByTimeAsync(0);
    expect(cancel).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('does not let an uncooperative stream cancellation extend the deadline', async () => {
    vi.useFakeTimers();
    const cancel = vi.fn(() => new Promise<void>(() => {}));
    const body = new ReadableStream({ cancel });
    const pending = readHubJson(url, headers, { fetcher: responseFetch(new Response(body)), timeoutMs: 100 });
    const rejected = expect(pending).rejects.toMatchObject({ code: 'request_timeout' });
    await vi.advanceTimersByTimeAsync(100);
    await rejected;
    expect(cancel).toHaveBeenCalledOnce();
    expect(body.locked).toBe(false);
    expect(vi.getTimerCount()).toBe(0);
  });

  it.each([301, 302, 307, 308])('refuses HTTP %s instead of following it', async status => {
    const fetcher = responseFetch(new Response('private redirect body', { status, headers: { Location: 'https://other.example.test' } }));
    await expect(readHubJson(url, headers, { fetcher })).rejects.toMatchObject({ code: 'invalid_response', status });
    expect(fetcher).toHaveBeenCalledTimes(1);
  });

  it.each(['redirected', 'opaqueredirect'])('also refuses a custom %s response', async kind => {
    const response = Response.json({});
    Object.defineProperty(response, kind === 'redirected' ? 'redirected' : 'type', { value: kind === 'redirected' ? true : kind });
    await expect(readHubJson(url, headers, { fetcher: responseFetch(response) })).rejects.toMatchObject({ code: 'invalid_response' });
  });

  it.each([404, 429, 503])('rejects HTTP %s before treating its JSON as a page', async status => {
    await expect(readHubJson(url, headers, { fetcher: responseFetch(Response.json({ messages: [] }, { status })) }))
      .rejects.toMatchObject({ code: 'http_error', status });
  });

  it('checks the declared and streamed byte bounds and accepts the exact limit', async () => {
    expect(await readHubJson(url, headers, { fetcher: responseFetch(new Response('{}')), byteLimit: 2 })).toEqual({});
    for (const response of [new Response('{}'), new Response('{}', { headers: { 'content-length': '100' } })]) {
      await expect(readHubJson(url, headers, { fetcher: responseFetch(response), byteLimit: 1 }))
        .rejects.toMatchObject({ code: 'response_too_large' });
      expect(response.body?.locked).toBe(false);
    }
    await expect(readHubJson(url, headers, { fetcher: responseFetch(new Response('{}', { headers: { 'content-length': 'invalid' } })) }))
      .rejects.toMatchObject({ code: 'invalid_response' });
  });

  it('bounds empty chunks even when they never consume the byte allowance', async () => {
    const cancel = vi.fn();
    const body = new ReadableStream({ pull(controller) { controller.enqueue(new Uint8Array()); }, cancel }, { highWaterMark: 0 });
    await expect(readHubJson(url, headers, { fetcher: responseFetch(new Response(body)) }))
      .rejects.toMatchObject({ code: 'response_read_limit' });
    expect(cancel).toHaveBeenCalledOnce();
    expect(body.locked).toBe(false);
  });

  it('copies chunks before the next read can reuse their buffer', async () => {
    const source = new TextEncoder().encode('{"ok":true}');
    const shared = new Uint8Array(1); let index = 0;
    const body = new ReadableStream({ pull(controller) {
      if (index === source.length) { controller.close(); return; }
      shared[0] = source[index++]; controller.enqueue(shared);
    } }, { highWaterMark: 0 });
    expect(await readHubJson(url, headers, { fetcher: responseFetch(new Response(body)) })).toEqual({ ok: true });
  });

  it('rejects missing bodies, malformed JSON and invalid UTF-8 with fixed diagnostics', async () => {
    for (const response of [new Response(null), new Response('private broken JSON'), new Response(new Uint8Array([0xc3]))]) {
      await expect(readHubJson(url, headers, { fetcher: responseFetch(response) }))
        .rejects.toMatchObject({ code: 'invalid_response' });
    }
    const fetcher = vi.fn(() => { throw new Error('private transport detail'); });
    const error = await readHubJson(url, headers, { fetcher }).catch(error => error);
    expect(error).toBeInstanceOf(HubReadError);
    expect(error.code).toBe('request_failed');
    expect(error.message).not.toContain('private');
  });

  it.each(['headers', 'body'])('bounds a real loopback HTTP stall during %s', async phase => {
    const server = createServer((_, response) => {
      if (phase === 'body') { response.writeHead(200, { 'Content-Type': 'application/json' }); response.write('{'); }
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (!address || typeof address === 'string') throw new Error('Missing loopback port');
    try {
      await expect(readHubJson(`http://127.0.0.1:${address.port}`, headers, { timeoutMs: 100 }))
        .rejects.toMatchObject({ code: 'request_timeout' });
    } finally {
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  });
});

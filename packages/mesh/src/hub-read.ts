// Direct bridge GETs only. The 30-second budget permits a 25-second long poll.
const PAGE_BYTES = 64 * 1024 * 1024;
const MAX_READS = 65_536;
export const PROFILE_READ = { timeoutMs: 10_000, byteLimit: 32 * 1024 };

type ReadCode = 'request_timeout' | 'request_failed' | 'http_error'
  | 'invalid_response' | 'response_too_large' | 'response_read_limit';

/** Fixed diagnostics: a hub response or transport error is never a log message. */
export class HubReadError extends Error {
  constructor(readonly code: ReadCode, readonly status?: number) {
    super(`Hub read failed: ${code}${status === undefined ? '' : ` (HTTP ${status})`}`);
    this.name = 'HubReadError';
  }
}

/** One anonymous GET; the caller owns retries and its delivery checkpoint. */
export async function readHubJson(url: string, headers: HeadersInit,
  { fetcher = fetch, timeoutMs = 30_000, byteLimit = PAGE_BYTES }:
  { fetcher?: typeof fetch; timeoutMs?: number; byteLimit?: number } = {}): Promise<unknown> {
  const controller = new AbortController();
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let status: number | undefined;
  const stopped = new Promise<never>((_, reject) => {
    timer = setTimeout(() => { reject(new HubReadError('request_timeout', status)); controller.abort(); }, timeoutMs);
  });
  try {
    const pending = Promise.resolve().then(() => fetcher(url, {
      method: 'GET', headers, signal: controller.signal,
      redirect: 'manual', credentials: 'omit', cache: 'no-store',
    })).then(response => {
      // A custom transport may resolve after its signal was aborted.
      if (controller.signal.aborted) {
        void response.body?.cancel().catch(() => {});
        throw new HubReadError('request_timeout');
      }
      return response;
    });
    const response = await Promise.race([pending, stopped]);
    status = response.status;
    reader = response.body?.getReader();
    if (response.redirected || response.type === 'opaqueredirect' || (status >= 300 && status < 400))
      throw new HubReadError('invalid_response', status);
    if (!response.ok) throw new HubReadError('http_error', status);
    if (!reader) throw new HubReadError('invalid_response', status);
    const declared = response.headers.get('content-length');
    if (declared !== null) {
      if (!/^\d+$/.test(declared)) throw new HubReadError('invalid_response', status);
      if (Number(declared) > byteLimit) throw new HubReadError('response_too_large', status);
    }
    const chunks: Uint8Array[] = [];
    let size = 0;
    for (let reads = 0; ; reads++) {
      if (reads >= MAX_READS) throw new HubReadError('response_read_limit', status);
      const part = await Promise.race([reader.read(), stopped]);
      if (part.done) break;
      size += part.value.byteLength;
      if (size > byteLimit) throw new HubReadError('response_too_large', status);
      chunks.push(new Uint8Array(part.value));
    }
    const bytes = new Uint8Array(size);
    let offset = 0;
    for (const chunk of chunks) { bytes.set(chunk, offset); offset += chunk.byteLength; }
    try { return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes)); }
    catch { throw new HubReadError('invalid_response', status); }
  } catch (error) {
    if (error instanceof HubReadError) throw error;
    throw new HubReadError('request_failed', status);
  } finally {
    clearTimeout(timer);
    controller.abort();
    if (reader) { void reader.cancel().catch(() => {}); reader.releaseLock(); }
  }
}

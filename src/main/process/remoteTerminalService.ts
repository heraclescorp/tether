import { StringDecoder } from 'node:string_decoder'
import WebSocket from 'ws'
import { endpoint, type AccessToken, type Connection } from '../../shared/connections'
import type { RemoteTerminalInfo, ServiceInfo } from '../../shared/terminal'
import { accessHeaders } from '../access'
import { connectionSession, connectionTLS } from '../network'
import type { ServiceEvent, TerminalService } from './managedService'
import { OutputBuffer } from './outputBuffer'

// Open WebUI proxies terminal servers at /api/v1/terminals/<server>/...
const MAX_PAYLOAD = 16 * 1024 * 1024
const REQUEST_TIMEOUT = 20000

export type AccessProvider = (force?: boolean) => Promise<AccessToken | null>

export interface RemoteTerminalOptions {
  // Read on every request so an edited address takes effect for the next session.
  connection: () => Connection
  // Open WebUI terminal server id, e.g. `tether:<uuid>` or a configured server.
  serverId: string
  // Identifies this device and its chat to the terminal server: `tether-<connection id>`.
  sessionId: string
  access: AccessProvider
}

interface RemoteRequest {
  method: string
  headers?: Record<string, string>
  body?: string
}

function statusError(status: number, action: string): Error {
  if (status === 401 || status === 403)
    return new Error('Sign in to this WebUI again to use its workspaces.')
  if (status === 404) return new Error('This WebUI does not expose terminal workspaces.')
  return new Error(`Could not ${action} (WebUI responded with ${status}).`)
}

// A 401 means the cached token outlived its session; refresh once, then surface the failure.
async function request(
  connection: () => Connection,
  access: AccessProvider,
  path: string,
  init: RemoteRequest
): Promise<{ response: Response; token: string }> {
  for (let attempt = 0; ; attempt++) {
    const target = connection()
    const token = (await access(attempt > 0))?.token
    if (!token) throw new Error('Sign in to this WebUI to use its workspaces.')
    const url = endpoint(target.url, path)
    const response = await connectionSession(target).fetch(url, {
      method: init.method,
      credentials: 'omit',
      redirect: 'error',
      headers: {
        ...(await accessHeaders(connectionSession(target), url, target)),
        Authorization: 'Bearer ' + token,
        ...init.headers
      },
      body: init.body,
      signal: AbortSignal.timeout(REQUEST_TIMEOUT)
    })
    if (response.status === 401 && attempt === 0) continue
    return { response, token }
  }
}

// Terminal servers the signed-in user may open, minus this device's own relay presence.
export async function listRemoteTerminals(
  connection: Connection,
  access: AccessProvider
): Promise<RemoteTerminalInfo[]> {
  const { response } = await request(() => connection, access, 'api/v1/terminals/', {
    method: 'GET'
  })
  if (!response.ok) throw statusError(response.status, 'list workspaces')
  const rows: unknown = await response.json()
  if (!Array.isArray(rows)) throw new Error('WebUI returned an invalid workspace list.')
  const own = 'tether:' + connection.id
  const terminals: RemoteTerminalInfo[] = []
  for (const row of rows) {
    if (!row || typeof row !== 'object') continue
    const entry = row as Record<string, unknown>
    if (typeof entry.id !== 'string' || !entry.id) continue
    // Our own presence is the local terminal this window already offers.
    if (entry.id === own || entry.id.startsWith(own + ':')) continue
    terminals.push({
      id: entry.id,
      name: typeof entry.name === 'string' ? entry.name : entry.id,
      url: typeof entry.url === 'string' ? entry.url : ''
    })
  }
  return terminals
}

// Drives one Open Terminal session over the WebUI proxy so a terminal view can attach to it.
export class RemoteTerminalService implements TerminalService {
  private state: ServiceInfo = {
    runId: 0,
    status: 'stopped',
    pid: null,
    url: null,
    reachable: false,
    error: null
  }
  private output = new OutputBuffer()
  private listeners = new Set<(event: ServiceEvent) => void>()
  private socket?: WebSocket
  private session?: string
  private pending?: Promise<ServiceInfo>
  private stopping?: Promise<void>
  private stopRequested = false
  private closed = false

  constructor(private readonly options: RemoteTerminalOptions) {}

  get info(): ServiceInfo {
    return { ...this.state }
  }

  get logs(): string {
    return this.output.read()
  }

  subscribe(listener: (event: ServiceEvent) => void): () => void {
    this.listeners.add(listener)
    return () => {
      this.listeners.delete(listener)
    }
  }

  private emit(event: ServiceEvent): void {
    for (const listener of this.listeners) listener(event)
  }

  private update(patch: Partial<ServiceInfo>): void {
    this.state = { ...this.state, ...patch }
    this.emit({ type: 'state', info: this.info })
  }

  private clearLogs(): void {
    this.output.clear()
    this.emit({ type: 'reset' })
  }

  private append(data: string): void {
    if (!data) return
    this.output.append(data)
    this.emit({ type: 'output', data })
  }

  start(): Promise<ServiceInfo> {
    if (this.closed) return Promise.reject(new Error('Workspace terminal is shutting down.'))
    if (this.stopping) return this.stopping.then(() => this.start())
    if (this.pending) return this.pending
    if (this.state.status === 'started') return Promise.resolve(this.info)
    this.stopRequested = false
    const runId = this.state.runId + 1
    this.clearLogs()
    this.update({
      runId,
      status: 'starting',
      pid: null,
      url: null,
      reachable: false,
      error: null
    })
    const pending = this.open(runId)
      .catch(async (error: unknown) => {
        if (this.stopRequested) throw error
        const message = error instanceof Error ? error.message : String(error)
        await this.destroy().catch(() => {})
        if (this.state.runId === runId) {
          this.append(`\r\n[Failed: ${message}]\r\n`)
          this.update({ status: 'failed', reachable: false, error: message })
        }
        throw error
      })
      .finally(() => {
        if (this.pending === pending) this.pending = undefined
      })
    this.pending = pending
    return pending
  }

  private async open(runId: number): Promise<ServiceInfo> {
    // A dropped socket leaves its server session behind; retire it before opening another.
    if (this.session) await this.destroy()
    const path = `api/v1/terminals/${encodeURIComponent(this.options.serverId)}/api/terminals`
    const { response, token } = await request(this.options.connection, this.options.access, path, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Session-Id': this.options.sessionId
      },
      body: '{}'
    })
    if (!response.ok) throw statusError(response.status, 'open a workspace terminal')
    const body = (await response.json()) as { id?: unknown }
    const sessionId = typeof body?.id === 'string' ? body.id : ''
    if (!sessionId) throw new Error('Open Terminal did not return a session id.')
    this.session = sessionId
    if (this.stopRequested || this.state.runId !== runId || this.closed)
      throw new Error('Workspace terminal start was cancelled.')
    await this.connect(runId, sessionId, token)
    return this.info
  }

  private async connect(runId: number, sessionId: string, token: string): Promise<void> {
    const connection = this.options.connection()
    const url = new URL(
      endpoint(
        connection.url,
        `api/v1/terminals/${encodeURIComponent(this.options.serverId)}/api/terminals/${encodeURIComponent(sessionId)}`
      )
    )
    url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:'
    const headers = await accessHeaders(connectionSession(connection), url.href, connection)
    if (this.stopRequested || this.state.runId !== runId || this.closed)
      throw new Error('Workspace terminal start was cancelled.')
    const { promise, resolve, reject } = Promise.withResolvers<void>()
    const socket = new WebSocket(url, {
      ...connectionTLS(connection),
      headers,
      maxPayload: MAX_PAYLOAD,
      handshakeTimeout: REQUEST_TIMEOUT,
      followRedirects: false
    })
    this.socket = socket
    const decoder = new StringDecoder('utf8')
    let settled = false
    const fail = (message: string): void => {
      if (settled) return
      settled = true
      reject(new Error(message))
    }
    socket.on('error', (error) => fail(error.message || 'Workspace terminal connection failed.'))
    socket.on('open', () => {
      socket.send(
        JSON.stringify({
          type: 'auth',
          token,
          chat_id: this.options.sessionId,
          process_info: true
        })
      )
      if (!settled) {
        settled = true
        resolve()
      }
      if (this.state.runId === runId)
        this.update({ status: 'started', reachable: true, url: url.href })
    })
    socket.on('message', (data, binary) => {
      if (this.socket !== socket) return
      if (binary) {
        this.append(decoder.write(Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer)))
        return
      }
      try {
        const control = JSON.parse(data.toString()) as { type?: unknown; error?: unknown }
        if (control.type === 'error' && typeof control.error === 'string')
          this.append(`\r\n[${control.error}]\r\n`)
      } catch {
        /* Ignore malformed control frames. */
      }
    })
    socket.on('close', (code, reason) => {
      if (this.socket === socket) this.socket = undefined
      if (this.stopRequested || this.state.runId !== runId) return
      const detail = reason.length ? ' ' + reason.toString() : ''
      const message = code === 1000 ? null : `Workspace terminal disconnected (${code})${detail}.`
      this.append(decoder.end())
      this.append(`\r\n[Workspace terminal ${code === 1000 ? 'closed' : 'disconnected'}]\r\n`)
      this.update({
        status: code === 1000 ? 'stopped' : 'failed',
        reachable: false,
        error: message
      })
      fail(message ?? 'Workspace terminal closed.')
    })
    await promise
  }

  write(runId: number, data: unknown): void {
    if (
      runId !== this.state.runId ||
      typeof data !== 'string' ||
      data.length > 65536 ||
      this.socket?.readyState !== WebSocket.OPEN
    )
      return
    try {
      this.socket.send(Buffer.from(data, 'utf8'))
    } catch {
      /* A dropped socket is reported by its close handler. */
    }
  }

  resize(runId: number, cols: number, rows: number): void {
    if (
      runId !== this.state.runId ||
      !Number.isInteger(cols) ||
      !Number.isInteger(rows) ||
      cols < 1 ||
      rows < 1 ||
      cols > 1000 ||
      rows > 1000 ||
      this.socket?.readyState !== WebSocket.OPEN
    )
      return
    try {
      this.socket.send(JSON.stringify({ type: 'resize', cols, rows }))
    } catch {
      /* A dropped socket is reported by its close handler. */
    }
  }

  stop(): Promise<void> {
    if (this.stopping) return this.stopping
    this.stopRequested = true
    const pending = this.pending
    const stopping = Promise.resolve()
      .then(async () => {
        this.update({ status: 'stopping', reachable: false })
        try {
          await pending?.catch(() => {})
          await this.destroy()
          this.update({
            status: 'stopped',
            pid: null,
            url: null,
            reachable: false,
            error: null
          })
        } catch (error) {
          this.update({
            status: 'failed',
            reachable: false,
            error: error instanceof Error ? error.message : String(error)
          })
          throw error
        }
      })
      .finally(() => {
        if (this.stopping === stopping) this.stopping = undefined
      })
    this.stopping = stopping
    return stopping
  }

  shutdown(): Promise<void> {
    this.closed = true
    return this.stop().catch((error) => {
      // A failed close stays retryable from the cached service.
      this.closed = false
      throw error
    })
  }

  // Drop the socket and ask Open Terminal to retire the session. A failed request
  // (after the one refresh `request` allows) keeps the session id so a retry can delete it.
  private async destroy(): Promise<void> {
    const socket = this.socket
    this.socket = undefined
    if (socket) {
      socket.removeAllListeners('close')
      socket.on('error', () => {})
      try {
        socket.close(1000, 'Session closed')
      } catch {
        socket.terminate()
      }
    }
    const sessionId = this.session
    if (!sessionId) return
    const { response } = await request(
      this.options.connection,
      this.options.access,
      `api/v1/terminals/${encodeURIComponent(this.options.serverId)}/api/terminals/${encodeURIComponent(sessionId)}`,
      { method: 'DELETE', headers: { 'X-Session-Id': this.options.sessionId } }
    )
    // The session may already be gone; anything else must reach the caller.
    if (!response.ok && response.status !== 404)
      throw statusError(response.status, 'close the workspace terminal')
    if (this.session === sessionId) this.session = undefined
  }
}
